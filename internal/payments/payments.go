package payments

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
)

const (
	sqlStateForeignKeyViolation     = "23503"
	sqlStateUniqueViolation         = "23505"
	uqPaymentEventsOneAppliedPerOrd = "uq_payment_events_one_applied_per_order"
	maxWebhookEventIDLen            = 255
	maxWebhookEventTypeLen          = 64
	postCommitPublishTimeout        = 2 * time.Second
)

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

func (h *Handler) Register(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "payment-webhook",
		Method:      http.MethodPost,
		Path:        "/api/payments/webhook",
		Summary:     "Receive signed payment provider webhook events",
		Tags:        []string{"Payments"},
	}, h.handleWebhook)
}

func (h *Handler) handleWebhook(ctx context.Context, input *WebhookInput) (*WebhookOutput, error) {
	if err := verifySignature(h.deps.WebhookSecret, input.Signature, input.RawBody, h.deps.Now()); err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}

	ev, err := parseWebhookPayload(input.RawBody)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}

	_ = ev
	out := &WebhookOutput{}
	out.Body.Received = true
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
