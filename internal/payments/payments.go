package payments

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
)

const (
	sqlStateForeignKeyViolation     = "23503"
	sqlStateUniqueViolation         = "23505"
	uqPaymentEventsOneAppliedPerOrd = "uq_payment_events_one_applied_per_order"
	maxWebhookBodyBytes             = 64 * 1024
	maxWebhookEventIDLen            = 255
	maxWebhookEventTypeLen          = 64
	postCommitPublishTimeout        = 2 * time.Second
)

type duplicatePaymentEventError struct{}

func (duplicatePaymentEventError) Error() string {
	return "duplicate payment event"
}

type Deps struct {
	Pool          *pgxpool.Pool
	WebhookSecret string
	Publisher     domain.EventPublisher
	RiderLocator  domain.RiderLocator
	Logger        *slog.Logger
	Now           func() time.Time
}

type Handler struct {
	deps Deps
}

func NewHandler(deps Deps) *Handler {
	if deps.Now == nil {
		deps.Now = time.Now
	}
	return &Handler{deps: deps}
}

// WebhookInput binds only RawBody and X-Signature so HMAC verification runs before JSON parsing.
type WebhookInput struct {
	Signature string `header:"X-Signature"`
	RawBody   []byte
}

type WebhookOutput struct {
	Body struct {
		Received  bool `json:"received"`
		Duplicate bool `json:"duplicate"`
	}
}

type webhookEvent struct {
	ID      string
	Type    string
	OrderID uuid.UUID
	Amount  int64
}

type webhookTxResult struct {
	duplicate bool
	hasEvent  bool
	event     domain.TrackEvent
}

func (h *Handler) Register(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID:  "payment-webhook",
		Method:       http.MethodPost,
		Path:         "/api/payments/webhook",
		Summary:      "Receive signed payment provider webhook events",
		Tags:         []string{"Payments"},
		MaxBodyBytes: maxWebhookBodyBytes,
	}, h.handleWebhook)
	if pathItem := api.OpenAPI().Paths["/api/payments/webhook"]; pathItem != nil && pathItem.Post != nil {
		pathItem.Post.RequestBody = webhookRequestBody()
	}
}

func (h *Handler) handleWebhook(ctx context.Context, input *WebhookInput) (*WebhookOutput, error) {
	if len(input.RawBody) > maxWebhookBodyBytes {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger,
			domain.NewAppError(http.StatusRequestEntityTooLarge, domain.ErrCodePayloadTooLarge, "webhook payload exceeds 64 KB limit"))
	}
	if err := verifySignature(h.deps.WebhookSecret, input.Signature, input.RawBody, h.deps.Now()); err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}

	ev, err := parseWebhookPayload(input.RawBody)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}

	res, err := h.processWebhookTx(ctx, ev)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}

	if res.hasEvent && h.deps.Publisher != nil {
		pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitPublishTimeout)
		defer cancel()
		if pubErr := h.deps.Publisher.PublishTrackEvent(pubCtx, res.event); pubErr != nil && h.deps.Logger != nil {
			h.deps.Logger.WarnContext(pubCtx, "publish payment state event failed",
				slog.String("order_id", ev.OrderID.String()),
				slog.String("error", pubErr.Error()),
			)
		}
	}

	out := &WebhookOutput{}
	out.Body.Received = true
	out.Body.Duplicate = res.duplicate
	return out, nil
}

func parseWebhookPayload(raw []byte) (webhookEvent, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	var body struct {
		ID   string `json:"id"`
		Type string `json:"type"`
		Data struct {
			OrderID string `json:"order_id"`
			Amount  any    `json:"amount"`
		} `json:"data"`
	}
	if err := dec.Decode(&body); err != nil {
		return webhookEvent{}, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeBadRequest, "invalid webhook JSON payload")
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return webhookEvent{}, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeBadRequest, "invalid trailing JSON in webhook payload")
	}

	evID := strings.TrimSpace(body.ID)
	evType := strings.TrimSpace(body.Type)
	if evID == "" || evType == "" {
		return webhookEvent{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "webhook id and type are required")
	}
	if len(evID) > maxWebhookEventIDLen || len(evType) > maxWebhookEventTypeLen {
		return webhookEvent{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "webhook id or type exceeds maximum length")
	}

	orderID, err := uuid.Parse(strings.TrimSpace(body.Data.OrderID))
	if err != nil {
		return webhookEvent{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "invalid data.order_id")
	}

	amountScaled, err := domain.ParseScaledAmount(body.Data.Amount)
	if err != nil {
		return webhookEvent{}, err
	}
	if amountScaled <= 0 {
		return webhookEvent{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "webhook amount must be positive")
	}

	return webhookEvent{
		ID:      evID,
		Type:    evType,
		OrderID: orderID,
		Amount:  amountScaled,
	}, nil
}

func (h *Handler) processWebhookTx(ctx context.Context, ev webhookEvent) (webhookTxResult, error) {
	var res webhookTxResult
	err := db.WithTxRetry(ctx, h.deps.Pool, func(txCtx context.Context, tx pgx.Tx) error {
		res = webhookTxResult{}

		var insertedID string
		insertErr := tx.QueryRow(txCtx, `
			INSERT INTO payment_events (event_id, order_id, event_type, amount_scaled)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (event_id) DO NOTHING
			RETURNING event_id
		`, ev.ID, ev.OrderID, ev.Type, ev.Amount).Scan(&insertedID)
		if insertErr != nil {
			dupRes, clsErr := classifyPaymentInsertError(insertErr)
			if clsErr == nil && dupRes.duplicate {
				return duplicatePaymentEventError{}
			}
			return clsErr
		}

		ord, lockErr := lockOrderForPayment(txCtx, tx, ev.OrderID)
		if lockErr != nil {
			return lockErr
		}
		if ev.Amount != ord.totalScaled {
			return domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "webhook amount does not match order total")
		}

		trackEv, hasEvent, dispErr := h.dispatchPaymentEvent(txCtx, tx, ev, ord)
		if dispErr != nil {
			return dispErr
		}
		res = webhookTxResult{duplicate: false, hasEvent: hasEvent, event: trackEv}
		return nil
	})
	if errors.Is(err, duplicatePaymentEventError{}) {
		return webhookTxResult{duplicate: true}, nil
	}
	if err != nil {
		return webhookTxResult{}, err
	}
	return res, nil
}

type lockedOrderPayment struct {
	orderStatus domain.OrderStatus
	payStatus   domain.PaymentStatus
	totalScaled int64
	eventSeq    int
	riderID     *uuid.UUID
	dropoff     domain.Coords
	restCoords  domain.Coords
	avgPrep     int
	createdAt   time.Time
}

func lockOrderForPayment(ctx context.Context, tx pgx.Tx, orderID uuid.UUID) (lockedOrderPayment, error) {
	var (
		ord               lockedOrderPayment
		statusStr, payStr string
	)
	err := tx.QueryRow(ctx, `
		SELECT o.status, o.payment_status, o.total_scaled, o.event_seq, o.rider_id,
		       o.dropoff_lat, o.dropoff_lng, o.created_at, r.lat, r.lng, r.avg_prep_seconds
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
		FOR NO KEY UPDATE OF o
	`, orderID).Scan(
		&statusStr, &payStr, &ord.totalScaled, &ord.eventSeq, &ord.riderID,
		&ord.dropoff.Lat, &ord.dropoff.Lng, &ord.createdAt, &ord.restCoords.Lat, &ord.restCoords.Lng, &ord.avgPrep,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return lockedOrderPayment{}, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "order not found")
	}
	if err != nil {
		return lockedOrderPayment{}, fmt.Errorf("lock order for payment: %w", err)
	}
	ord.orderStatus = domain.OrderStatus(statusStr)
	ord.payStatus = domain.PaymentStatus(payStr)
	return ord, nil
}

func (h *Handler) dispatchPaymentEvent(ctx context.Context, tx pgx.Tx, ev webhookEvent, ord lockedOrderPayment) (domain.TrackEvent, bool, error) {
	if ord.orderStatus == domain.OrderStatusDelivered || ord.orderStatus == domain.OrderStatusCancelled {
		return domain.TrackEvent{}, false, nil
	}
	switch ev.Type {
	case "payment.succeeded":
		if ord.payStatus == domain.PaymentStatusPaid {
			return domain.TrackEvent{}, false, nil
		}
		var newSeq int
		if err := tx.QueryRow(ctx, `
			UPDATE orders
			SET payment_status = 'PAID', paid_at = clock_timestamp(), updated_at = clock_timestamp(), event_seq = event_seq + 1
			WHERE id = $1 AND status = $2
			RETURNING event_seq
		`, ev.OrderID, string(ord.orderStatus)).Scan(&newSeq); err != nil {
			return domain.TrackEvent{}, false, fmt.Errorf("mark order paid: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO order_events (order_id, order_seq, event_type, metadata)
			VALUES ($1, $2, 'PAYMENT_SUCCEEDED', jsonb_build_object('event_id', $3::text))
		`, ev.OrderID, newSeq, ev.ID); err != nil {
			return domain.TrackEvent{}, false, fmt.Errorf("insert payment succeeded event: %w", err)
		}
		return h.makeTrackEvent(ev.OrderID, newSeq, "PAYMENT_SUCCEEDED", ord), true, nil
	case "payment.failed":
		if ord.payStatus != domain.PaymentStatusPending {
			return domain.TrackEvent{}, false, nil
		}
		var newSeq int
		if err := tx.QueryRow(ctx, `
			UPDATE orders
			SET payment_status = 'FAILED', updated_at = clock_timestamp(), event_seq = event_seq + 1
			WHERE id = $1 AND status = $2
			RETURNING event_seq
		`, ev.OrderID, string(ord.orderStatus)).Scan(&newSeq); err != nil {
			return domain.TrackEvent{}, false, fmt.Errorf("mark order payment failed: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO order_events (order_id, order_seq, event_type, metadata)
			VALUES ($1, $2, 'PAYMENT_FAILED', jsonb_build_object('event_id', $3::text))
		`, ev.OrderID, newSeq, ev.ID); err != nil {
			return domain.TrackEvent{}, false, fmt.Errorf("insert payment failed event: %w", err)
		}
		return h.makeTrackEvent(ev.OrderID, newSeq, "PAYMENT_FAILED", ord), true, nil
	default:
		return domain.TrackEvent{}, false, nil
	}
}

func (h *Handler) makeTrackEvent(orderID uuid.UUID, seq int, eventType string, ord lockedOrderPayment) domain.TrackEvent {
	now := h.deps.Now().UTC()
	remaining := max(ord.avgPrep-int(now.Sub(ord.createdAt).Seconds()), 0)
	eta := domain.CalculateETA(domain.ETAInput{
		Status:               ord.orderStatus,
		HasRider:             ord.riderID != nil,
		RemainingPrepSeconds: remaining,
		Restaurant:           ord.restCoords,
		Dropoff:              ord.dropoff,
	})
	return domain.TrackEvent{
		Kind:       domain.TrackEventKindStateEvent,
		OrderSeq:   seq,
		OrderID:    orderID,
		Status:     ord.orderStatus,
		ETASeconds: eta,
		EventType:  eventType,
		OccurredAt: now,
	}
}

func classifyPaymentInsertError(err error) (webhookTxResult, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return webhookTxResult{duplicate: true}, nil
	}
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		return webhookTxResult{}, fmt.Errorf("insert payment event: %w", err)
	}
	if pgErr.Code == sqlStateForeignKeyViolation {
		return webhookTxResult{}, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "order not found")
	}
	if pgErr.Code == sqlStateUniqueViolation && pgErr.ConstraintName == uqPaymentEventsOneAppliedPerOrd {
		return webhookTxResult{duplicate: true}, nil
	}
	return webhookTxResult{}, fmt.Errorf("insert payment event: %w", err)
}

func webhookRequestBody() *huma.RequestBody {
	return &huma.RequestBody{
		Required: true,
		Content: map[string]*huma.MediaType{
			"application/json": {
				Schema: &huma.Schema{
					Type: huma.TypeObject,
					Properties: map[string]*huma.Schema{
						"id":   {Type: huma.TypeString},
						"type": {Type: huma.TypeString},
						"data": {
							Type: huma.TypeObject,
							Properties: map[string]*huma.Schema{
								"order_id": {Type: huma.TypeString, Format: "uuid"},
								"amount":   {Type: huma.TypeNumber},
							},
							Required: []string{"order_id", "amount"},
						},
					},
					Required: []string{"id", "type", "data"},
				},
			},
		},
	}
}
