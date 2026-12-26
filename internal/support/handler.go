package support

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/config"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
)

type Handler struct {
	pool      *pgxpool.Pool
	authSvc   *auth.Service
	locator   domain.RiderLocator
	providers []ChatClient
	breaker   *CircuitBreaker
	metrics   *telemetry.Metrics
	logger    *slog.Logger
	uuidRe    *regexp.Regexp
}

func NewHandler(
	pool *pgxpool.Pool,
	authSvc *auth.Service,
	locator domain.RiderLocator,
	providers []ChatClient,
	metrics *telemetry.Metrics,
	logger *slog.Logger,
) *Handler {
	return &Handler{
		pool:      pool,
		authSvc:   authSvc,
		locator:   locator,
		providers: providers,
		breaker:   NewCircuitBreaker(defaultCircuitOpenDuration),
		metrics:   metrics,
		logger:    logger,
		uuidRe:    regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`),
	}
}

func BuildProviders(ctx context.Context, cfg config.Config, logger *slog.Logger) []ChatClient {
	clients := make([]ChatClient, 0, len(cfg.LLMChain))
	for _, entry := range cfg.LLMChain {
		if entry == ProviderDeterministic {
			return clients
		}
		if c := buildSingleProvider(ctx, entry, cfg, logger); c != nil {
			clients = append(clients, c)
		}
	}
	return clients
}

func buildSingleProvider(ctx context.Context, entry string, cfg config.Config, logger *slog.Logger) ChatClient {
	switch entry {
	case ProviderBedrock:
		bc, err := NewBedrockClient(ctx, cfg.AWSRegion, cfg.BedrockModelID, logger)
		if err != nil {
			if logger != nil {
				logger.WarnContext(ctx, "bedrock client init failed, skipping", slog.String("error", err.Error()))
			}
			return nil
		}
		return bc
	case ProviderGroq:
		return newOpenAIIfKeyed(ProviderGroq, cfg.GroqAPIKey, logger)
	default:
		return nil
	}
}

func newOpenAIIfKeyed(provider, apiKey string, logger *slog.Logger) ChatClient {
	if apiKey == "" {
		return nil
	}
	return NewOpenAIClient(OpenAIConfig{Provider: provider, APIKey: apiKey}, logger)
}

type askSupportInput struct {
	Authorization string `header:"Authorization"`
	RawBody       []byte
}

type askSupportOutput struct {
	Body struct {
		OrderID     string   `json:"order_id"`
		Status      string   `json:"status"`
		DelayReason string   `json:"delay_reason"`
		ETASeconds  int      `json:"eta_seconds"`
		Answer      string   `json:"answer"`
		Provider    string   `json:"provider"`
		Evidence    []string `json:"evidence"`
	}
}

func (h *Handler) Register(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID:  "support-ask",
		Method:       http.MethodPost,
		Path:         "/api/support/ask",
		Summary:      "Grounded order support query",
		Tags:         []string{"Support"},
		MaxBodyBytes: maxSupportBodyBytes,
	}, h.handleAsk)
	if pathItem := api.OpenAPI().Paths["/api/support/ask"]; pathItem != nil && pathItem.Post != nil {
		pathItem.Post.RequestBody = askSupportRequestBody()
	}
}

func (h *Handler) handleAsk(ctx context.Context, in *askSupportInput) (*askSupportOutput, error) {
	claims, err := h.authenticate(in.Authorization)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}

	rawOrderID, question, err := parseAskBody(in.RawBody)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}

	orderID, err := h.resolveOrderID(ctx, claims, rawOrderID, question)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}

	snap, owner, err := h.loadAuthoritativeSnapshot(ctx, orderID)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}

	if !isAuthorizedForOrder(claims, owner) {
		return nil, httpapi.ToHumaError(ctx, h.logger,
			domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "not authorized to access this order"))
	}

	answer, provider := h.generateGroundedAnswer(ctx, question, snap)

	out := &askSupportOutput{}
	out.Body.OrderID = snap.OrderID.String()
	out.Body.Status = string(snap.Status)
	out.Body.DelayReason = string(snap.DelayReason)
	out.Body.ETASeconds = snap.ETASeconds
	out.Body.Answer = answer
	out.Body.Provider = provider
	out.Body.Evidence = BuildEvidence(snap)
	return out, nil
}

func (h *Handler) authenticate(authHeader string) (auth.Claims, error) {
	token := ""
	const prefix = "Bearer "
	if len(authHeader) > len(prefix) && strings.EqualFold(authHeader[:len(prefix)], prefix) {
		token = strings.TrimSpace(authHeader[len(prefix):])
	}
	claims, err := h.authSvc.VerifyToken(token)
	if err != nil {
		return auth.Claims{}, err
	}
	if err := auth.RequireRole(claims, domain.RoleCustomer, domain.RoleRestaurant, domain.RoleRider, domain.RoleAdmin); err != nil {
		return auth.Claims{}, err
	}
	return claims, nil
}

const maxSupportQuestionBytes = 1024

func parseAskBody(raw []byte) (string, string, error) {
	var body struct {
		OrderID  string `json:"order_id"`
		Question string `json:"question"`
		Message  string `json:"message"`
		Query    string `json:"query"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&body); err != nil {
		return "", "", domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "invalid JSON request body")
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return "", "", domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "invalid trailing JSON in request body")
	}
	question := strings.TrimSpace(body.Question)
	if question == "" {
		question = strings.TrimSpace(body.Message)
	}
	if question == "" {
		question = strings.TrimSpace(body.Query)
	}
	if question == "" {
		return "", "", domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "question is required")
	}
	if len(question) > maxSupportQuestionBytes {
		return "", "", domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "question exceeds maximum length of 1024 bytes")
	}
	return strings.TrimSpace(body.OrderID), question, nil
}

func (h *Handler) resolveOrderID(ctx context.Context, claims auth.Claims, rawOrderID, question string) (uuid.UUID, error) {
	if rawOrderID != "" {
		id, err := uuid.Parse(rawOrderID)
		if err != nil {
			return uuid.Nil, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "invalid order_id")
		}
		return id, nil
	}

	if match := h.uuidRe.FindString(question); match != "" {
		if id, err := uuid.Parse(match); err == nil {
			return id, nil
		}
	}

	if claims.Role == domain.RoleCustomer {
		var recentID uuid.UUID
		err := h.pool.QueryRow(ctx, `
			SELECT id
			FROM orders
			WHERE customer_id = $1
			ORDER BY (status IN ('DELIVERED', 'CANCELLED')) ASC, created_at DESC
			LIMIT 1
		`, claims.ActorID).Scan(&recentID)
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "no recent order found for customer")
		}
		if err != nil {
			return uuid.Nil, fmt.Errorf("query customer recent order: %w", err)
		}
		return recentID, nil
	}

	return uuid.Nil, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "order_id is required")
}

type orderOwners struct {
	customerID   uuid.UUID
	restaurantID uuid.UUID
	riderID      *uuid.UUID
}

func isAuthorizedForOrder(claims auth.Claims, owners orderOwners) bool {
	switch claims.Role {
	case domain.RoleAdmin:
		return true
	case domain.RoleCustomer:
		return claims.ActorID == owners.customerID
	case domain.RoleRestaurant:
		return claims.ActorID == owners.restaurantID
	case domain.RoleRider:
		return owners.riderID != nil && claims.ActorID == *owners.riderID
	default:
		return false
	}
}

type orderSnapshotRow struct {
	owners             orderOwners
	status             domain.OrderStatus
	payStatus          domain.PaymentStatus
	restCoords         domain.Coords
	dropCoords         domain.Coords
	avgPrep            int
	createdAt          time.Time
	paidAt             *time.Time
	readyAt            *time.Time
	assignedAt         *time.Time
	pickedUpAt         *time.Time
	promisedDeliveryAt *time.Time
	offerCount         int
	expiredOffers      int
	pendingOffers      int
}

func (h *Handler) queryOrderSnapshotRow(ctx context.Context, q db.QueryRower, orderID uuid.UUID) (orderSnapshotRow, error) {
	var (
		row          orderSnapshotRow
		statusStr    string
		payStatusStr string
	)
	err := q.QueryRow(ctx, `
		SELECT o.customer_id, o.restaurant_id, o.rider_id, o.status, o.payment_status,
		       r.lat, r.lng, r.avg_prep_seconds,
		       o.dropoff_lat, o.dropoff_lng,
		       o.created_at, o.paid_at, o.ready_at, o.assigned_at, o.picked_up_at, o.promised_delivery_at,
		       (SELECT COUNT(*) FROM dispatch_offers d WHERE d.order_id = o.id),
		       (SELECT COUNT(*) FROM dispatch_offers d WHERE d.order_id = o.id AND d.status = 'EXPIRED'),
		       (SELECT COUNT(*) FROM dispatch_offers d WHERE d.order_id = o.id AND d.status = 'PENDING')
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
	`, orderID).Scan(
		&row.owners.customerID, &row.owners.restaurantID, &row.owners.riderID, &statusStr, &payStatusStr,
		&row.restCoords.Lat, &row.restCoords.Lng, &row.avgPrep,
		&row.dropCoords.Lat, &row.dropCoords.Lng,
		&row.createdAt, &row.paidAt, &row.readyAt, &row.assignedAt, &row.pickedUpAt, &row.promisedDeliveryAt,
		&row.offerCount, &row.expiredOffers, &row.pendingOffers,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return orderSnapshotRow{}, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "order not found")
	}
	if err != nil {
		return orderSnapshotRow{}, fmt.Errorf("load order snapshot: %w", err)
	}
	row.status = domain.OrderStatus(statusStr)
	row.payStatus = domain.PaymentStatus(payStatusStr)
	return row, nil
}

func (h *Handler) loadOrderAndRouteTx(ctx context.Context, orderID uuid.UUID) (orderSnapshotRow, []domain.RouteStop, error) {
	tx, err := h.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return orderSnapshotRow{}, nil, fmt.Errorf("begin support read tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}()

	row, err := h.queryOrderSnapshotRow(ctx, tx, orderID)
	if err != nil {
		return orderSnapshotRow{}, nil, err
	}

	var stops []domain.RouteStop
	if row.owners.riderID != nil && (row.status == domain.OrderStatusReady || row.status == domain.OrderStatusPickedUp) {
		stops, _ = db.LoadRiderRouteStops(ctx, tx, *row.owners.riderID)
	}
	if err := tx.Commit(ctx); err != nil {
		return orderSnapshotRow{}, nil, fmt.Errorf("commit support read tx: %w", err)
	}
	return row, stops, nil
}

func (h *Handler) loadAuthoritativeSnapshot(ctx context.Context, orderID uuid.UUID) (OrderSnapshot, orderOwners, error) {
	row, stops, err := h.loadOrderAndRouteTx(ctx, orderID)
	if err != nil {
		return OrderSnapshot{}, orderOwners{}, err
	}
	activeTracking := row.status == domain.OrderStatusReady || row.status == domain.OrderStatusPickedUp

	var riderLoc *domain.Coords
	if row.owners.riderID != nil && activeTracking && h.locator != nil {
		if loc, locErr := h.locator.GetRiderLocation(ctx, *row.owners.riderID); locErr == nil {
			riderLoc = loc
		}
	}
	riderLocStale := row.owners.riderID != nil && activeTracking && riderLoc == nil

	now := time.Now().UTC()
	remPrep := computeRemainingPrep(row.status, row.avgPrep, row.paidAt, row.createdAt, now)
	etaSec := domain.CalculateBatchedETA(domain.ETAInput{
		Status:               row.status,
		HasRider:             row.owners.riderID != nil,
		RemainingPrepSeconds: remPrep,
		Restaurant:           row.restCoords,
		Dropoff:              row.dropCoords,
		Rider:                riderLoc,
	}, stops, orderID)

	lastMileSec := domain.TravelSeconds(domain.HaversineKM(row.restCoords, row.dropCoords))
	delayReason := ClassifyDelayReason(DelayInput{
		Status:                 row.status,
		PaymentStatus:          row.payStatus,
		HasRider:               row.owners.riderID != nil,
		OfferCount:             row.offerCount,
		ExpiredOfferCount:      row.expiredOffers,
		PendingOfferCount:      row.pendingOffers,
		AvgPrepSeconds:         row.avgPrep,
		ExpectedTransitSeconds: lastMileSec,
		CreatedAt:              row.createdAt,
		PaidAt:                 row.paidAt,
		ReadyAt:                row.readyAt,
		AssignedAt:             row.assignedAt,
		PickedUpAt:             row.pickedUpAt,
		PromisedDeliveryAt:     row.promisedDeliveryAt,
		Now:                    now,
	})

	return OrderSnapshot{
		OrderID:            orderID,
		Status:             row.status,
		PaymentStatus:      row.payStatus,
		DelayReason:        delayReason,
		ETASeconds:         etaSec,
		HasRider:           row.owners.riderID != nil,
		OfferCount:         row.offerCount,
		ExpiredOfferCount:  row.expiredOffers,
		PendingOfferCount:  row.pendingOffers,
		AvgPrepSeconds:     row.avgPrep,
		RiderLocation:      riderLoc,
		RiderLocationStale: riderLocStale,
	}, row.owners, nil
}

func computeRemainingPrep(status domain.OrderStatus, avgPrep int, _ *time.Time, createdAt, now time.Time) int {
	return domain.RemainingPrepSeconds(status, avgPrep, createdAt, now)
}

const (
	llmChainTimeout     = 12 * time.Second
	maxSupportBodyBytes = 64 << 10
)

func (h *Handler) generateGroundedAnswer(ctx context.Context, question string, snap OrderSnapshot) (string, string) {
	chainCtx, cancel := context.WithTimeout(ctx, llmChainTimeout)
	defer cancel()

	bundle := NewToolBundle(snap)
	attemptedLLM := false

	for _, client := range h.providers {
		if client == nil || chainCtx.Err() != nil {
			if chainCtx.Err() != nil {
				break
			}
			continue
		}
		attemptedLLM = true
		if answer, name, ok := h.tryProvider(ctx, chainCtx, client, question, bundle, snap); ok {
			return answer, name
		}
	}

	if attemptedLLM && h.metrics != nil {
		h.metrics.SupportFallbackCount.Add(1)
	}
	return RenderDeterministicAnswer(snap), ProviderDeterministic
}

func (h *Handler) tryProvider(
	parentCtx context.Context,
	chainCtx context.Context,
	client ChatClient,
	question string,
	bundle *ToolBundle,
	snap OrderSnapshot,
) (string, string, bool) {
	name := client.Name()
	if !h.breaker.Allow(name) {
		return "", "", false
	}
	res, err := client.Ask(chainCtx, question, bundle)
	if err != nil {
		if !IsRateLimitError(err) {
			h.breaker.Trip(name)
		}
		if h.logger != nil {
			h.logger.WarnContext(parentCtx, "support provider failed, failing over",
				slog.String("provider", name),
				slog.String("error", truncateErrorText(err.Error(), maxProviderErrorBytes)),
			)
		}
		return "", "", false
	}
	if err := VerifyAnswer(res.Answer, snap, res.ReportedStatus, res.ReportedDelayReason); err != nil {
		if h.logger != nil {
			h.logger.WarnContext(parentCtx, "support answer failed contradiction check, failing over",
				slog.String("provider", name),
				slog.String("error", truncateErrorText(err.Error(), maxProviderErrorBytes)),
			)
		}
		return "", "", false
	}
	h.breaker.RecordSuccess(name)
	return res.Answer, name, true
}

func askSupportRequestBody() *huma.RequestBody {
	return &huma.RequestBody{
		Required: true,
		Content: map[string]*huma.MediaType{
			"application/json": {
				Schema: &huma.Schema{
					Type: huma.TypeObject,
					Properties: map[string]*huma.Schema{
						"order_id": {Type: huma.TypeString, Format: "uuid"},
						"question": {Type: huma.TypeString},
					},
					Required: []string{"question"},
				},
			},
		},
	}
}
