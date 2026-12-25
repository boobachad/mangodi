package dispatch

import (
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
	"github.com/redis/go-redis/v9"
	"github.com/riverqueue/river"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
)

const postCommitPublishTimeout = 2 * time.Second

type Handler struct {
	pool        *pgxpool.Pool
	rdb         *redis.Client
	authSvc     *auth.Service
	locator     domain.RiderLocator
	pub         domain.EventPublisher
	metrics     *telemetry.Metrics
	logger      *slog.Logger
	riverClient *river.Client[pgx.Tx]
}

func NewHandler(
	pool *pgxpool.Pool,
	rdb *redis.Client,
	authSvc *auth.Service,
	locator domain.RiderLocator,
	pub domain.EventPublisher,
	metrics *telemetry.Metrics,
	logger *slog.Logger,
) *Handler {
	return &Handler{
		pool:    pool,
		rdb:     rdb,
		authSvc: authSvc,
		locator: locator,
		pub:     pub,
		metrics: metrics,
		logger:  logger,
	}
}

func (h *Handler) SetRiverClient(c *river.Client[pgx.Tx]) {
	h.riverClient = c
}

type RiderOffer struct {
	OfferID string `json:"offer_id"`
	OrderID string `json:"order_id"`
}

type listOffersInput struct {
	RiderID       string `path:"id"`
	Authorization string `header:"Authorization"`
}

type listOffersOutput struct {
	Body struct {
		Offers []RiderOffer `json:"offers"`
	}
}

type acceptOfferInput struct {
	RiderID       string `path:"id"`
	OfferID       string `path:"offerId"`
	Authorization string `header:"Authorization"`
}

type acceptOfferOutput struct {
	Body struct {
		OfferID string `json:"offer_id"`
		OrderID string `json:"order_id"`
		RiderID string `json:"rider_id"`
		Status  string `json:"status"`
	}
}

func (h *Handler) Register(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "list-rider-offers",
		Method:      http.MethodGet,
		Path:        "/api/riders/{id}/offers",
		Summary:     "List active pending dispatch offers for a rider",
		Tags:        []string{"Dispatch"},
	}, h.listOffers)

	huma.Register(api, huma.Operation{
		OperationID: "accept-rider-offer",
		Method:      http.MethodPost,
		Path:        "/api/riders/{id}/offers/{offerId}/accept",
		Summary:     "Atomically accept a pending dispatch offer",
		Tags:        []string{"Dispatch"},
	}, h.acceptOffer)
}

func (h *Handler) listOffers(ctx context.Context, in *listOffersInput) (*listOffersOutput, error) {
	claims, riderID, err := h.authorizeRider(in.Authorization, in.RiderID)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}
	_ = claims

	rows, err := h.pool.Query(ctx, `
		SELECT id, order_id
		FROM dispatch_offers
		WHERE rider_id = $1 AND status = 'PENDING' AND expires_at > clock_timestamp()
		ORDER BY created_at ASC
	`, riderID)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, fmt.Errorf("query rider offers: %w", err))
	}
	defer rows.Close()

	offers := make([]RiderOffer, 0)
	for rows.Next() {
		var offerID, orderID uuid.UUID
		if scanErr := rows.Scan(&offerID, &orderID); scanErr != nil {
			return nil, httpapi.ToHumaError(ctx, h.logger, fmt.Errorf("scan rider offer: %w", scanErr))
		}
		offers = append(offers, RiderOffer{
			OfferID: offerID.String(),
			OrderID: orderID.String(),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, fmt.Errorf("iterate rider offers: %w", err))
	}

	out := &listOffersOutput{}
	out.Body.Offers = offers
	return out, nil
}

type acceptResult struct {
	orderID      uuid.UUID
	pickup       domain.Coords
	dropoff      domain.Coords
	eventSeq     int
	readyAt      *time.Time
	batchExpired bool
	batched      bool
}

func (h *Handler) acceptOffer(ctx context.Context, in *acceptOfferInput) (*acceptOfferOutput, error) {
	claims, riderID, err := h.authorizeRider(in.Authorization, in.RiderID)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}

	offerID, err := uuid.Parse(in.OfferID)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger,
			domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "invalid offer id"))
	}

	var riderLoc *domain.Coords
	if h.locator != nil {
		online, locErr := h.locator.IsRiderOnline(ctx, riderID)
		if locErr != nil {
			return nil, httpapi.ToHumaError(ctx, h.logger, locErr)
		}
		if !online {
			return nil, httpapi.ToHumaError(ctx, h.logger, h.expireOfferOnOfflineAccept(ctx, riderID, offerID))
		}
		if loc, err := h.locator.GetRiderLocation(ctx, riderID); err == nil {
			riderLoc = loc
		}
	}

	var res acceptResult
	err = db.WithTxRetry(ctx, h.pool, func(txCtx context.Context, tx pgx.Tx) error {
		var txErr error
		res, txErr = h.acceptOfferTx(txCtx, tx, claims.ActorID, riderID, offerID, riderLoc)
		return txErr
	})
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}
	if res.batchExpired {
		cdCtx, cdCancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitPublishTimeout)
		setRiderCooldown(cdCtx, h.rdb, riderID, h.logger)
		cdCancel()
		if h.metrics != nil {
			h.metrics.OffersExpired.Add(1)
			h.metrics.Accept409Expired.Add(1)
		}
		return nil, httpapi.ToHumaError(ctx, h.logger,
			domain.NewAppError(http.StatusConflict, domain.ErrCodeOfferExpired, "batched offer is no longer eligible; offer expired"))
	}

	h.publishRiderAssigned(ctx, res, riderID)

	out := &acceptOfferOutput{}
	out.Body.OfferID = offerID.String()
	out.Body.OrderID = res.orderID.String()
	out.Body.RiderID = riderID.String()
	out.Body.Status = string(domain.OfferStatusAccepted)
	return out, nil
}

func (h *Handler) expireOfferOnOfflineAccept(ctx context.Context, riderID, offerID uuid.UUID) error {
	var expired bool
	err := db.WithTxRetry(ctx, h.pool, func(txCtx context.Context, tx pgx.Tx) error {
		var txErr error
		expired, txErr = h.expireOfferOnOfflineTx(txCtx, tx, riderID, offerID)
		return txErr
	})
	if err != nil {
		return err
	}
	if expired {
		cdCtx, cdCancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitPublishTimeout)
		setRiderCooldown(cdCtx, h.rdb, riderID, h.logger)
		cdCancel()
	}
	if h.metrics != nil {
		if expired {
			h.metrics.OffersExpired.Add(1)
		}
		h.metrics.Accept409Expired.Add(1)
	}
	return domain.NewAppError(http.StatusConflict, domain.ErrCodeOfferExpired, "rider is offline; dispatch offer expired")
}

func (h *Handler) expireOfferOnOfflineTx(ctx context.Context, tx pgx.Tx, riderID, offerID uuid.UUID) (bool, error) {
	var orderID uuid.UUID
	err := tx.QueryRow(ctx, "SELECT order_id FROM dispatch_offers WHERE id = $1", offerID).Scan(&orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "dispatch offer not found")
	}
	if err != nil {
		return false, fmt.Errorf("lookup offline offer order_id: %w", err)
	}

	// Strict global lock order: orders -> riders -> dispatch_offers using FOR NO KEY UPDATE.
	var (
		orderStatus string
		assignedTo  *uuid.UUID
	)
	if err := tx.QueryRow(ctx, `
		SELECT status, rider_id
		FROM orders
		WHERE id = $1
		FOR NO KEY UPDATE
	`, orderID).Scan(&orderStatus, &assignedTo); err != nil {
		return false, fmt.Errorf("lock order for offline accept: %w", err)
	}

	var lockedRider uuid.UUID
	err = tx.QueryRow(ctx, `
		SELECT id
		FROM riders
		WHERE id = $1
		FOR NO KEY UPDATE
	`, riderID).Scan(&lockedRider)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "rider not found")
	}
	if err != nil {
		return false, fmt.Errorf("lock rider for offline accept: %w", err)
	}

	var (
		offerRiderID uuid.UUID
		offerStatus  string
		attempt      int
	)
	if err := tx.QueryRow(ctx, `
		SELECT rider_id, status, attempt
		FROM dispatch_offers
		WHERE id = $1
		FOR NO KEY UPDATE
	`, offerID).Scan(&offerRiderID, &offerStatus, &attempt); err != nil {
		return false, fmt.Errorf("lock dispatch_offer for offline accept: %w", err)
	}

	if offerRiderID != riderID {
		return false, domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "offer does not belong to rider")
	}
	if offerStatus != string(domain.OfferStatusPending) {
		return false, nil
	}

	if err := expireOfferInTx(ctx, tx, h.riverClient, orderID, offerID, riderID, orderStatus, assignedTo, attempt); err != nil {
		return false, err
	}
	return true, nil
}

type lockedAcceptData struct {
	orderID      uuid.UUID
	orderStatus  string
	assignedTo   *uuid.UUID
	restaurantID uuid.UUID
	pickup       domain.Coords
	dropoff      domain.Coords
	readyAt      *time.Time
	activeOrders int
	capacity     int
	offerRiderID uuid.UUID
	offerStatus  string
	attempt      int
	expiresAt    time.Time
	dbNow        time.Time
}

func (h *Handler) lockAcceptRows(ctx context.Context, tx pgx.Tx, riderID, offerID uuid.UUID) (lockedAcceptData, error) {
	var d lockedAcceptData
	err := tx.QueryRow(ctx, "SELECT order_id FROM dispatch_offers WHERE id = $1", offerID).Scan(&d.orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return d, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "dispatch offer not found")
	}
	if err != nil {
		return d, fmt.Errorf("lookup offer order_id: %w", err)
	}

	// Strict global lock order: orders -> riders -> dispatch_offers using FOR NO KEY UPDATE.
	err = tx.QueryRow(ctx, `
		SELECT o.status, o.rider_id, o.restaurant_id, o.dropoff_lat, o.dropoff_lng, o.ready_at, r.lat, r.lng
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
		FOR NO KEY UPDATE OF o
	`, d.orderID).Scan(&d.orderStatus, &d.assignedTo, &d.restaurantID, &d.dropoff.Lat, &d.dropoff.Lng, &d.readyAt, &d.pickup.Lat, &d.pickup.Lng)
	if err != nil {
		return d, fmt.Errorf("lock order: %w", err)
	}

	err = tx.QueryRow(ctx, `
		SELECT active_orders, capacity
		FROM riders
		WHERE id = $1
		FOR NO KEY UPDATE
	`, riderID).Scan(&d.activeOrders, &d.capacity)
	if errors.Is(err, pgx.ErrNoRows) {
		return d, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "rider not found")
	}
	if err != nil {
		return d, fmt.Errorf("lock rider: %w", err)
	}

	err = tx.QueryRow(ctx, `
		SELECT rider_id, status, attempt, expires_at, clock_timestamp() AS db_now
		FROM dispatch_offers
		WHERE id = $1
		FOR NO KEY UPDATE
	`, offerID).Scan(&d.offerRiderID, &d.offerStatus, &d.attempt, &d.expiresAt, &d.dbNow)
	if err != nil {
		return d, fmt.Errorf("lock dispatch_offer: %w", err)
	}
	return d, nil
}

func (h *Handler) acceptOfferTx(
	ctx context.Context,
	tx pgx.Tx,
	actorID uuid.UUID,
	riderID uuid.UUID,
	offerID uuid.UUID,
	riderLoc *domain.Coords,
) (acceptResult, error) {
	d, err := h.lockAcceptRows(ctx, tx, riderID, offerID)
	if err != nil {
		return acceptResult{}, err
	}

	if err := h.validateAcceptState(riderID, d.offerRiderID, d.offerStatus, d.expiresAt, d.dbNow, d.orderStatus, d.assignedTo, d.activeOrders, d.capacity); err != nil {
		return acceptResult{}, err
	}

	batchStops, expired, err := h.prepareBatchStopsOnAccept(ctx, tx, riderID, offerID, riderLoc, d)
	if err != nil {
		return acceptResult{}, err
	}
	if expired {
		return acceptResult{batchExpired: true}, nil
	}

	nextSeq, err := applyAcceptMutations(ctx, tx, actorID, riderID, d.orderID, offerID)
	if err != nil {
		return acceptResult{}, err
	}
	if err := persistAcceptRoute(ctx, tx, riderID, d.activeOrders, batchStops); err != nil {
		return acceptResult{}, err
	}

	return acceptResult{
		orderID:  d.orderID,
		pickup:   d.pickup,
		dropoff:  d.dropoff,
		eventSeq: nextSeq,
		readyAt:  d.readyAt,
		batched:  len(batchStops) > 0,
	}, nil
}

func (h *Handler) prepareBatchStopsOnAccept(
	ctx context.Context,
	tx pgx.Tx,
	riderID uuid.UUID,
	offerID uuid.UUID,
	riderLoc *domain.Coords,
	d lockedAcceptData,
) ([]domain.RouteStop, bool, error) {
	if d.activeOrders != 1 {
		return nil, false, nil
	}
	plan, ok, err := revalidateBatchInTx(ctx, tx, riderID, riderLoc, d.orderID, d.pickup, d.dropoff)
	if err != nil {
		return nil, false, err
	}
	if ok {
		return plan.Stops, false, nil
	}
	if expErr := expireOfferInTx(ctx, tx, h.riverClient, d.orderID, offerID, riderID, d.orderStatus, d.assignedTo, d.attempt); expErr != nil {
		return nil, false, expErr
	}
	return nil, true, nil
}

func revalidateBatchInTx(
	ctx context.Context,
	tx pgx.Tx,
	riderID uuid.UUID,
	riderLoc *domain.Coords,
	orderID uuid.UUID,
	pickup, dropoff domain.Coords,
) (domain.BatchRoutePlan, bool, error) {
	rows, err := tx.Query(ctx, `
		SELECT o.id, o.status, r.lat, r.lng, o.dropoff_lat, o.dropoff_lng
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.rider_id = $1 AND o.status IN ('READY', 'PICKED_UP')
	`, riderID)
	if err != nil {
		return domain.BatchRoutePlan{}, false, fmt.Errorf("query rider active orders for batch revalidation: %w", err)
	}
	defer rows.Close()

	type existingOrder struct {
		id      uuid.UUID
		status  string
		pickup  domain.Coords
		dropoff domain.Coords
	}
	var existing []existingOrder
	for rows.Next() {
		var o existingOrder
		if scanErr := rows.Scan(&o.id, &o.status, &o.pickup.Lat, &o.pickup.Lng, &o.dropoff.Lat, &o.dropoff.Lng); scanErr != nil {
			return domain.BatchRoutePlan{}, false, fmt.Errorf("scan rider active order: %w", scanErr)
		}
		existing = append(existing, o)
	}
	if err := rows.Err(); err != nil {
		return domain.BatchRoutePlan{}, false, fmt.Errorf("iterate rider active orders: %w", err)
	}

	if len(existing) != 1 || existing[0].status != string(domain.OrderStatusReady) {
		return domain.BatchRoutePlan{}, false, nil
	}
	o1 := existing[0]
	plan, ok := domain.PlanTwoOrderBatch(riderLoc, o1.id, o1.pickup, o1.dropoff, orderID, pickup, dropoff)
	return plan, ok, nil
}

func persistAcceptRoute(ctx context.Context, tx pgx.Tx, riderID uuid.UUID, priorActiveOrders int, stops []domain.RouteStop) error {
	if priorActiveOrders == 1 && len(stops) > 0 {
		return db.SaveRiderRouteStops(ctx, tx, riderID, stops)
	}
	return db.DeleteRiderRoute(ctx, tx, riderID)
}

func applyAcceptMutations(ctx context.Context, tx pgx.Tx, actorID, riderID, orderID, offerID uuid.UUID) (int, error) {
	ct, err := tx.Exec(ctx, `
		UPDATE dispatch_offers
		SET status = 'ACCEPTED', responded_at = clock_timestamp()
		WHERE id = $1 AND status = 'PENDING'
	`, offerID)
	if err != nil {
		return 0, fmt.Errorf("accept dispatch offer: %w", err)
	}
	if ct.RowsAffected() != 1 {
		return 0, domain.NewAppError(http.StatusConflict, domain.ErrCodeOfferExpired, "dispatch offer is no longer pending")
	}

	var nextSeq int
	if err := tx.QueryRow(ctx, `
		UPDATE orders
		SET rider_id = $1, assigned_at = clock_timestamp(), updated_at = clock_timestamp(), event_seq = event_seq + 1
		WHERE id = $2 AND status = 'READY' AND rider_id IS NULL
		RETURNING event_seq
	`, riderID, orderID).Scan(&nextSeq); err != nil {
		return 0, fmt.Errorf("assign rider to order: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE riders
		SET active_orders = active_orders + 1
		WHERE id = $1
	`, riderID); err != nil {
		return 0, fmt.Errorf("increment rider active_orders: %w", err)
	}

	meta, err := json.Marshal(map[string]string{
		"offer_id": offerID.String(),
		"rider_id": riderID.String(),
	})
	if err != nil {
		return 0, fmt.Errorf("marshal RIDER_ASSIGNED metadata: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO order_events (order_id, order_seq, event_type, actor_id, metadata)
		VALUES ($1, $2, 'RIDER_ASSIGNED', $3, $4)
	`, orderID, nextSeq, actorID, meta); err != nil {
		return 0, fmt.Errorf("insert RIDER_ASSIGNED event: %w", err)
	}
	return nextSeq, nil
}

func (h *Handler) validateAcceptState(
	riderID uuid.UUID,
	offerRiderID uuid.UUID,
	offerStatus string,
	expiresAt time.Time,
	dbNow time.Time,
	orderStatus string,
	assignedTo *uuid.UUID,
	activeOrders int,
	capacity int,
) error {
	if offerRiderID != riderID {
		return domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "offer does not belong to rider")
	}
	if offerStatus != string(domain.OfferStatusPending) || !expiresAt.After(dbNow) {
		if h.metrics != nil {
			h.metrics.Accept409Expired.Add(1)
		}
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeOfferExpired, "dispatch offer has expired or is no longer pending")
	}
	if orderStatus != string(domain.OrderStatusReady) || assignedTo != nil {
		if h.metrics != nil {
			h.metrics.Accept409Assigned.Add(1)
		}
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeOrderAlreadyAssigned, "order is already assigned or no longer ready")
	}
	if activeOrders >= capacity {
		if h.metrics != nil {
			h.metrics.Accept409Capacity.Add(1)
		}
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeRiderAtCapacity, "rider has reached maximum active order capacity")
	}
	return nil
}

func (h *Handler) publishRiderAssigned(ctx context.Context, res acceptResult, riderID uuid.UUID) {
	if h.pub == nil {
		return
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitPublishTimeout)
	defer cancel()

	var riderLoc *domain.Coords
	if h.locator != nil {
		if loc, err := h.locator.GetRiderLocation(pubCtx, riderID); err == nil {
			riderLoc = loc
		}
	}

	stops, stopsErr := db.LoadRiderRouteStops(pubCtx, h.pool, riderID)
	if stopsErr != nil && h.logger != nil {
		h.logger.WarnContext(pubCtx, "failed to load rider route stops",
			slog.String("order_id", res.orderID.String()),
			slog.String("rider_id", riderID.String()),
			slog.String("error", stopsErr.Error()),
		)
	}
	etaSec := domain.CalculateBatchedETA(domain.ETAInput{
		Status:               domain.OrderStatusReady,
		HasRider:             true,
		Restaurant:           res.pickup,
		Dropoff:              res.dropoff,
		Rider:                riderLoc,
		RemainingPrepSeconds: 0,
	}, stops, res.orderID)

	ev := domain.TrackEvent{
		Kind:          domain.TrackEventKindStateEvent,
		OrderSeq:      res.eventSeq,
		OrderID:       res.orderID,
		Status:        domain.OrderStatusReady,
		RiderLocation: riderLoc,
		ETASeconds:    etaSec,
		EventType:     "RIDER_ASSIGNED",
		OccurredAt:    time.Now().UTC(),
	}
	if err := h.pub.PublishTrackEvent(pubCtx, ev); err != nil && h.logger != nil {
		h.logger.WarnContext(pubCtx, "failed to publish RIDER_ASSIGNED event", slog.String("error", err.Error()))
	}
	if res.batched {
		h.publishPairedOrderBatchedETA(pubCtx, riderID, res.orderID, riderLoc, stops)
	}
}

func (h *Handler) publishPairedOrderBatchedETA(
	ctx context.Context,
	riderID uuid.UUID,
	acceptedOrderID uuid.UUID,
	riderLoc *domain.Coords,
	stops []domain.RouteStop,
) {
	var (
		pairedOrderID    uuid.UUID
		pairedStatus     string
		dropLat, dropLng float64
		restLat, restLng float64
	)
	err := h.pool.QueryRow(ctx, `
		SELECT o.id, o.status, o.dropoff_lat, o.dropoff_lng, r.lat, r.lng
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.rider_id = $1 AND o.id <> $2 AND o.status IN ('READY', 'PICKED_UP')
		LIMIT 1
	`, riderID, acceptedOrderID).Scan(&pairedOrderID, &pairedStatus, &dropLat, &dropLng, &restLat, &restLng)
	if err != nil {
		return
	}

	status := domain.OrderStatus(pairedStatus)
	etaSec := domain.CalculateBatchedETA(domain.ETAInput{
		Status:               status,
		HasRider:             true,
		Restaurant:           domain.Coords{Lat: restLat, Lng: restLng},
		Dropoff:              domain.Coords{Lat: dropLat, Lng: dropLng},
		Rider:                riderLoc,
		RemainingPrepSeconds: 0,
	}, stops, pairedOrderID)

	ev := domain.TrackEvent{
		Kind:          domain.TrackEventKindLocationTick,
		OrderSeq:      0,
		OrderID:       pairedOrderID,
		Status:        status,
		RiderLocation: riderLoc,
		ETASeconds:    etaSec,
		EventType:     "LOCATION_TICK",
		OccurredAt:    time.Now().UTC(),
	}
	if pubErr := h.pub.PublishTrackEvent(ctx, ev); pubErr != nil && h.logger != nil {
		h.logger.WarnContext(ctx, "failed to publish paired order batched ETA", slog.String("error", pubErr.Error()))
	}
}

func (h *Handler) authorizeRider(authHeader, rawRiderID string) (auth.Claims, uuid.UUID, error) {
	token := ""
	const prefix = "Bearer "
	if len(authHeader) > len(prefix) && strings.EqualFold(authHeader[:len(prefix)], prefix) {
		token = strings.TrimSpace(authHeader[len(prefix):])
	}
	claims, err := h.authSvc.VerifyToken(token)
	if err != nil {
		return auth.Claims{}, uuid.Nil, err
	}
	if err := auth.RequireRole(claims, domain.RoleRider, domain.RoleAdmin); err != nil {
		return auth.Claims{}, uuid.Nil, err
	}
	riderID, err := uuid.Parse(rawRiderID)
	if err != nil {
		return auth.Claims{}, uuid.Nil, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "invalid rider id")
	}
	if claims.Role == domain.RoleRider && claims.ActorID != riderID {
		return auth.Claims{}, uuid.Nil, domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "cannot access another rider's offers")
	}
	return claims, riderID, nil
}
