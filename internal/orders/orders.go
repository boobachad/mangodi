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
	if pathItem := api.OpenAPI().Paths["/api/orders"]; pathItem != nil && pathItem.Post != nil {
		pathItem.Post.RequestBody = createOrderRequestBody()
	}

	huma.Register(api, huma.Operation{
		OperationID: "get-order",
		Method:      http.MethodGet,
		Path:        "/api/orders/{id}",
		Summary:     "Get order details",
		Tags:        []string{"Orders"},
	}, h.handleGetOrder)

	huma.Register(api, huma.Operation{
		OperationID: "update-order-status",
		Method:      http.MethodPost,
		Path:        "/api/orders/{id}/status",
		Summary:     "Transition order lifecycle status",
		Tags:        []string{"Orders"},
	}, h.handleUpdateStatus)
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
	verifyCustomerRole := false
	if claims.Role == domain.RoleAdmin && req.CustomerID != nil {
		customerID = *req.CustomerID
		verifyCustomerRole = true
	}

	reqHash, err := computeRequestHash(customerID, req)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}

	statusCode, summary, err := h.createOrderIdempotentTx(ctx, claims.ActorID, customerID, verifyCustomerRole, strings.TrimSpace(input.IdempotencyKey), reqHash, req)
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
	verifyCustomerRole bool,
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

		createdSummary, insertErr := insertNewOrder(retryCtx, tx, actorID, customerID, verifyCustomerRole, idemKey, reqHash, req)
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
	verifyCustomerRole bool,
	idemKey, reqHash string,
	req parsedOrderRequest,
) (OrderSummary, error) {
	if verifyCustomerRole {
		if err := ensureCustomerRole(ctx, tx, customerID); err != nil {
			return OrderSummary{}, err
		}
	}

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

type GetOrderInput struct {
	Authorization string `header:"Authorization"`
	ID            string `path:"id"`
}

type OrderDetail struct {
	ID            uuid.UUID            `json:"id"`
	Status        domain.OrderStatus   `json:"status"`
	Total         json.Number          `json:"total"`
	PaymentStatus domain.PaymentStatus `json:"payment_status"`
	RestaurantID  uuid.UUID            `json:"restaurant_id"`
	CustomerID    uuid.UUID            `json:"customer_id"`
	RiderID       *uuid.UUID           `json:"rider_id"`
	ETASeconds    int                  `json:"eta_seconds"`
	CreatedAt     time.Time            `json:"created_at"`
	PaidAt        *time.Time           `json:"paid_at,omitempty"`
	ReadyAt       *time.Time           `json:"ready_at,omitempty"`
	AssignedAt    *time.Time           `json:"assigned_at,omitempty"`
	PickedUpAt    *time.Time           `json:"picked_up_at,omitempty"`
	DeliveredAt   *time.Time           `json:"delivered_at,omitempty"`
	UpdatedAt     time.Time            `json:"updated_at"`
}

type OrderDetailOutput struct {
	Body OrderDetail
}

func (h *Handler) handleGetOrder(ctx context.Context, input *GetOrderInput) (*OrderDetailOutput, error) {
	claims, err := h.authenticate(ctx, input.Authorization)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}
	orderID, err := uuid.Parse(input.ID)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeBadRequest, "invalid order id"))
	}

	row, err := h.loadOrderWithRestaurant(ctx, orderID)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}
	if !canViewOrder(claims, row.CustomerID, row.RestaurantID, row.RiderID) {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "forbidden"))
	}

	detail := h.buildOrderDetail(ctx, row)
	return &OrderDetailOutput{Body: detail}, nil
}

type orderWithRestaurant struct {
	ID             uuid.UUID
	CustomerID     uuid.UUID
	RestaurantID   uuid.UUID
	RiderID        *uuid.UUID
	Status         domain.OrderStatus
	PaymentStatus  domain.PaymentStatus
	TotalScaled    int64
	Dropoff        domain.Coords
	RestCoords     domain.Coords
	AvgPrepSeconds int
	EventSeq       int
	PaidAt         *time.Time
	ReadyAt        *time.Time
	AssignedAt     *time.Time
	PickedUpAt     *time.Time
	DeliveredAt    *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

func (h *Handler) loadOrderWithRestaurant(ctx context.Context, orderID uuid.UUID) (orderWithRestaurant, error) {
	var row orderWithRestaurant
	var statusStr, payStr string
	err := h.deps.Pool.QueryRow(ctx, `
		SELECT o.id, o.customer_id, o.restaurant_id, o.rider_id, o.status, o.payment_status,
		       o.total_scaled, o.dropoff_lat, o.dropoff_lng, o.event_seq,
		       o.paid_at, o.ready_at, o.assigned_at, o.picked_up_at, o.delivered_at,
		       o.created_at, o.updated_at, r.lat, r.lng, r.avg_prep_seconds
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
	`, orderID).Scan(
		&row.ID, &row.CustomerID, &row.RestaurantID, &row.RiderID, &statusStr, &payStr,
		&row.TotalScaled, &row.Dropoff.Lat, &row.Dropoff.Lng, &row.EventSeq,
		&row.PaidAt, &row.ReadyAt, &row.AssignedAt, &row.PickedUpAt, &row.DeliveredAt,
		&row.CreatedAt, &row.UpdatedAt, &row.RestCoords.Lat, &row.RestCoords.Lng, &row.AvgPrepSeconds,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return orderWithRestaurant{}, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "order not found")
	}
	if err != nil {
		return orderWithRestaurant{}, fmt.Errorf("load order: %w", err)
	}
	row.Status = domain.OrderStatus(statusStr)
	row.PaymentStatus = domain.PaymentStatus(payStr)
	return row, nil
}

func (h *Handler) buildOrderDetail(ctx context.Context, row orderWithRestaurant) OrderDetail {
	return h.buildOrderDetailWithLoc(ctx, row, h.fetchRiderLocation(ctx, row.Status, row.RiderID))
}

func (h *Handler) buildOrderDetailWithLoc(ctx context.Context, row orderWithRestaurant, riderLoc *domain.Coords) OrderDetail {
	var stops []domain.RouteStop
	if row.RiderID != nil && (row.Status == domain.OrderStatusReady || row.Status == domain.OrderStatusPickedUp) {
		var stopsErr error
		stops, stopsErr = db.LoadRiderRouteStops(ctx, h.deps.Pool, *row.RiderID)
		if stopsErr != nil && h.deps.Logger != nil {
			h.deps.Logger.WarnContext(ctx, "failed to load rider route stops",
				slog.String("order_id", row.ID.String()),
				slog.String("rider_id", row.RiderID.String()),
				slog.String("error", stopsErr.Error()),
			)
		}
	}
	eta := domain.CalculateBatchedETA(domain.ETAInput{
		Status:               row.Status,
		HasRider:             row.RiderID != nil,
		RemainingPrepSeconds: remainingPrep(row),
		Restaurant:           row.RestCoords,
		Dropoff:              row.Dropoff,
		Rider:                riderLoc,
	}, stops, row.ID)
	return OrderDetail{
		ID:            row.ID,
		Status:        row.Status,
		Total:         domain.FormatScaledAmount(row.TotalScaled),
		PaymentStatus: row.PaymentStatus,
		RestaurantID:  row.RestaurantID,
		CustomerID:    row.CustomerID,
		RiderID:       row.RiderID,
		ETASeconds:    eta,
		CreatedAt:     row.CreatedAt,
		PaidAt:        row.PaidAt,
		ReadyAt:       row.ReadyAt,
		AssignedAt:    row.AssignedAt,
		PickedUpAt:    row.PickedUpAt,
		DeliveredAt:   row.DeliveredAt,
		UpdatedAt:     row.UpdatedAt,
	}
}

func (h *Handler) fetchRiderLocation(ctx context.Context, status domain.OrderStatus, riderID *uuid.UUID) *domain.Coords {
	if (status != domain.OrderStatusReady && status != domain.OrderStatusPickedUp) || riderID == nil || h.deps.RiderLocator == nil {
		return nil
	}
	loc, err := h.deps.RiderLocator.GetRiderLocation(ctx, *riderID)
	if err != nil {
		return nil
	}
	return loc
}

func remainingPrep(row orderWithRestaurant) int {
	return domain.RemainingPrepSeconds(row.Status, row.AvgPrepSeconds, row.CreatedAt, time.Now())
}

func canViewOrder(claims auth.Claims, customerID, restaurantID uuid.UUID, riderID *uuid.UUID) bool {
	switch claims.Role {
	case domain.RoleAdmin:
		return true
	case domain.RoleCustomer:
		return claims.ActorID == customerID
	case domain.RoleRestaurant:
		return claims.ActorID == restaurantID
	case domain.RoleRider:
		return riderID != nil && claims.ActorID == *riderID
	default:
		return false
	}
}

func ensureCustomerRole(ctx context.Context, tx pgx.Tx, customerID uuid.UUID) error {
	var role string
	err := tx.QueryRow(ctx, `SELECT role FROM users WHERE id = $1`, customerID).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && role != string(domain.RoleCustomer)) {
		return domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "customer_id must belong to a customer")
	}
	if err != nil {
		return fmt.Errorf("query customer role: %w", err)
	}
	return nil
}

func createOrderRequestBody() *huma.RequestBody {
	return &huma.RequestBody{
		Required: true,
		Content: map[string]*huma.MediaType{
			"application/json": {
				Schema: &huma.Schema{
					Type: huma.TypeObject,
					Properties: map[string]*huma.Schema{
						"restaurant_id": {Type: huma.TypeString, Format: "uuid"},
						"items":         {Type: huma.TypeArray, Items: &huma.Schema{Type: huma.TypeObject}},
						"total":         {Type: huma.TypeNumber},
						"dropoff": {
							Type: huma.TypeObject,
							Properties: map[string]*huma.Schema{
								"lat": {Type: huma.TypeNumber},
								"lng": {Type: huma.TypeNumber},
							},
						},
					},
					Required: []string{"restaurant_id"},
				},
			},
		},
	}
}
