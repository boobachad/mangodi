package orders

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
)

const (
	idempotencyTxTimeout = 5 * time.Second
	maxOrderBodyBytes    = 1 << 20
)

type Deps struct {
	Pool         *pgxpool.Pool
	RiverClient  *river.Client[pgx.Tx]
	Auth         *auth.Service
	Publisher    domain.EventPublisher
	RiderLocator domain.RiderLocator
	Logger       *slog.Logger
}

type Handler struct {
	deps Deps
}

func NewHandler(deps Deps) *Handler {
	return &Handler{deps: deps}
}

type CreateOrderInput struct {
	Authorization  string `header:"Authorization"`
	IdempotencyKey string `header:"Idempotency-Key"`
	RawBody        []byte
}

type OrderSummary struct {
	ID            uuid.UUID            `json:"id"`
	Status        domain.OrderStatus   `json:"status"`
	Total         json.Number          `json:"total"`
	PaymentStatus domain.PaymentStatus `json:"payment_status"`
	RestaurantID  uuid.UUID            `json:"restaurant_id"`
	CustomerID    uuid.UUID            `json:"customer_id"`
	CreatedAt     time.Time            `json:"created_at"`
}

type CreateOrderOutput struct {
	Status int
	Body   OrderSummary
}

func (h *Handler) Register(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID:   "create-order",
		Method:        http.MethodPost,
		Path:          "/api/orders",
		DefaultStatus: http.StatusCreated,
		Summary:       "Create a new order with idempotency",
		Tags:          []string{"Orders"},
		MaxBodyBytes:  maxOrderBodyBytes,
	}, h.handleCreateOrder)
}

func (h *Handler) authenticate(ctx context.Context, authHeader string) (auth.Claims, error) {
	if claims, ok := auth.ClaimsFromContext(ctx); ok {
		return claims, nil
	}
	const prefix = "Bearer "
	token := ""
	if len(authHeader) > len(prefix) && strings.EqualFold(authHeader[:len(prefix)], prefix) {
		token = strings.TrimSpace(authHeader[len(prefix):])
	}
	return h.deps.Auth.VerifyToken(token)
}

func (h *Handler) handleCreateOrder(ctx context.Context, input *CreateOrderInput) (*CreateOrderOutput, error) {
	claims, err := h.authenticate(ctx, input.Authorization)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}
	if err := auth.RequireRole(claims, domain.RoleCustomer, domain.RoleAdmin); err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}
	if err := validateIdempotencyKey(input.IdempotencyKey); err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}

	req, err := parseCreateOrderBody(input.RawBody)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}

	customerID := claims.ActorID
	if claims.Role == domain.RoleAdmin && req.CustomerID != nil {
		customerID = *req.CustomerID
	}

	reqHash, err := computeRequestHash(customerID, req)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}

	statusCode, summary, err := h.createOrderIdempotentTx(ctx, claims.ActorID, customerID, strings.TrimSpace(input.IdempotencyKey), reqHash, req)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}
	return &CreateOrderOutput{
		Status: statusCode,
		Body:   summary,
	}, nil
}

func (h *Handler) createOrderIdempotentTx(
	ctx context.Context,
	actorID, customerID uuid.UUID,
	idemKey, reqHash string,
	req parsedOrderRequest,
) (int, OrderSummary, error) {
	txCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), idempotencyTxTimeout)
	defer cancel()

	var (
		statusCode int
		summary    OrderSummary
	)
	err := db.WithTxRetry(txCtx, h.deps.Pool, func(retryCtx context.Context, tx pgx.Tx) error {
		statusCode = 0
		summary = OrderSummary{}

		if _, execErr := tx.Exec(retryCtx, `SET LOCAL lock_timeout = '3s'`); execErr != nil {
			return fmt.Errorf("set lock_timeout: %w", execErr)
		}
		if _, execErr := tx.Exec(retryCtx, `SELECT pg_advisory_xact_lock(hashtextextended($1 || ':' || $2, 0))`, actorID.String(), idemKey); execErr != nil {
			return fmt.Errorf("acquire advisory lock: %w", execErr)
		}

		found, replayStatus, replaySummary, lookupErr := lookupIdempotency(retryCtx, tx, actorID, idemKey, reqHash)
		if lookupErr != nil {
			return lookupErr
		}
		if found {
			statusCode = replayStatus
			summary = replaySummary
			return nil
		}

		createdSummary, insertErr := insertNewOrder(retryCtx, tx, actorID, customerID, idemKey, reqHash, req)
		if insertErr != nil {
			return insertErr
		}
		statusCode = http.StatusCreated
		summary = createdSummary
		return nil
	})
	if err != nil {
		return 0, OrderSummary{}, err
	}
	return statusCode, summary, nil
}

func lookupIdempotency(
	ctx context.Context,
	tx pgx.Tx,
	actorID uuid.UUID,
	idemKey, reqHash string,
) (bool, int, OrderSummary, error) {
	var storedHash string
	var statusCode int
	var respBytes []byte
	err := tx.QueryRow(ctx, `
		SELECT request_hash, status_code, response_body
		FROM idempotency_keys
		WHERE actor_id = $1 AND key = $2
	`, actorID, idemKey).Scan(&storedHash, &statusCode, &respBytes)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, 0, OrderSummary{}, nil
	}
	if err != nil {
		return false, 0, OrderSummary{}, fmt.Errorf("query idempotency key: %w", err)
	}
	if storedHash != reqHash {
		return false, 0, OrderSummary{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeIdempotencyMismatch, "idempotency key reused with different payload")
	}

	var summary OrderSummary
	dec := json.NewDecoder(bytes.NewReader(respBytes))
	dec.UseNumber()
	if err := dec.Decode(&summary); err != nil {
		return false, 0, OrderSummary{}, fmt.Errorf("decode cached idempotency response: %w", err)
	}
	return true, statusCode, summary, nil
}

func insertNewOrder(
	ctx context.Context,
	tx pgx.Tx,
	actorID, customerID uuid.UUID,
	idemKey, reqHash string,
	req parsedOrderRequest,
) (OrderSummary, error) {
	var restCoords domain.Coords
	err := tx.QueryRow(ctx, `SELECT lat, lng FROM restaurants WHERE id = $1`, req.RestaurantID).Scan(&restCoords.Lat, &restCoords.Lng)
	if errors.Is(err, pgx.ErrNoRows) {
		return OrderSummary{}, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "restaurant not found")
	}
	if err != nil {
		return OrderSummary{}, fmt.Errorf("query restaurant: %w", err)
	}

	dropoff := defaultDropoffCoords(restCoords)
	if req.Dropoff != nil {
		dropoff = *req.Dropoff
	}

	itemsJSON, err := json.Marshal(req.Items)
	if err != nil {
		return OrderSummary{}, fmt.Errorf("marshal items: %w", err)
	}

	orderID := uuid.New()
	var createdAt time.Time
	err = tx.QueryRow(ctx, `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq)
		VALUES ($1, $2, $3, 'PLACED', 'PENDING', $4, $5, $6, $7, 1)
		RETURNING created_at
	`, orderID, customerID, req.RestaurantID, req.TotalScaled, itemsJSON, dropoff.Lat, dropoff.Lng).Scan(&createdAt)
	if err != nil {
		return OrderSummary{}, fmt.Errorf("insert order: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO order_events (order_id, order_seq, event_type, actor_id, metadata)
		VALUES ($1, 1, 'ORDER_PLACED', $2, '{}'::jsonb)
	`, orderID, actorID); err != nil {
		return OrderSummary{}, fmt.Errorf("insert order_placed event: %w", err)
	}

	summary := OrderSummary{
		ID:            orderID,
		Status:        domain.OrderStatusPlaced,
		Total:         domain.FormatScaledAmount(req.TotalScaled),
		PaymentStatus: domain.PaymentStatusPending,
		RestaurantID:  req.RestaurantID,
		CustomerID:    customerID,
		CreatedAt:     createdAt,
	}

	respJSON, err := json.Marshal(summary)
	if err != nil {
		return OrderSummary{}, fmt.Errorf("marshal order summary: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO idempotency_keys (actor_id, key, request_hash, status_code, response_body)
		VALUES ($1, $2, $3, $4, $5)
	`, actorID, idemKey, reqHash, http.StatusCreated, respJSON); err != nil {
		return OrderSummary{}, fmt.Errorf("insert idempotency key: %w", err)
	}
	return summary, nil
}
