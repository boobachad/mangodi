package orders

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/jobs"
)

type UpdateStatusInput struct {
	Authorization string `header:"Authorization"`
	ID            string `path:"id"`
	Body          struct {
		Status string `json:"status"`
	}
}

func (h *Handler) handleUpdateStatus(ctx context.Context, input *UpdateStatusInput) (*OrderDetailOutput, error) {
	claims, err := h.authenticate(ctx, input.Authorization)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}

	orderID, err := uuid.Parse(input.ID)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeBadRequest, "invalid order id"))
	}

	target := domain.OrderStatus(strings.ToUpper(strings.TrimSpace(input.Body.Status)))
	if !target.Valid() {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "invalid target status"))
	}

	pickupRiderLoc := h.prefetchPickupRiderLocation(ctx, claims, orderID, target)

	var updated orderWithRestaurant
	var eventType string
	err = db.WithTxRetry(ctx, h.deps.Pool, func(txCtx context.Context, tx pgx.Tx) error {
		var txErr error
		updated, eventType, txErr = h.applyStatusTransitionTx(txCtx, tx, claims, orderID, target, pickupRiderLoc)
		return txErr
	})
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}

	riderLoc := pickupRiderLoc
	if riderLoc == nil {
		riderLoc = h.fetchRiderLocation(ctx, updated.Status, updated.RiderID)
	}
	detail := h.buildOrderDetailWithLoc(ctx, updated, riderLoc)
	h.publishStateEventWithLoc(ctx, updated, detail.ETASeconds, eventType, riderLoc)
	return &OrderDetailOutput{Body: detail}, nil
}

func (h *Handler) prefetchPickupRiderLocation(
	ctx context.Context,
	claims auth.Claims,
	orderID uuid.UUID,
	target domain.OrderStatus,
) *domain.Coords {
	if target != domain.OrderStatusPickedUp || h.deps.RiderLocator == nil {
		return nil
	}
	if claims.Role == domain.RoleRider {
		return h.fetchRiderLocation(ctx, target, &claims.ActorID)
	}
	var riderID *uuid.UUID
	if err := h.deps.Pool.QueryRow(ctx, `SELECT rider_id FROM orders WHERE id = $1`, orderID).Scan(&riderID); err != nil || riderID == nil {
		return nil
	}
	return h.fetchRiderLocation(ctx, target, riderID)
}

func (h *Handler) applyStatusTransitionTx(
	ctx context.Context,
	tx pgx.Tx,
	claims auth.Claims,
	orderID uuid.UUID,
	target domain.OrderStatus,
	pickupRiderLoc *domain.Coords,
) (orderWithRestaurant, string, error) {
	row, err := lockOrderForUpdate(ctx, tx, orderID)
	if err != nil {
		return orderWithRestaurant{}, "", err
	}

	if err := validateTransitionAndRole(claims, row, target); err != nil {
		return orderWithRestaurant{}, "", err
	}

	eventType, err := h.executeTransitionEffects(ctx, tx, &row, claims.ActorID, target, pickupRiderLoc)
	if err != nil {
		return orderWithRestaurant{}, "", err
	}

	return row, eventType, nil
}

func lockOrderForUpdate(ctx context.Context, tx pgx.Tx, orderID uuid.UUID) (orderWithRestaurant, error) {
	var row orderWithRestaurant
	var statusStr, payStr string
	err := tx.QueryRow(ctx, `
		SELECT o.id, o.customer_id, o.restaurant_id, o.rider_id, o.status, o.payment_status,
		       o.total_scaled, o.dropoff_lat, o.dropoff_lng, o.event_seq,
		       o.paid_at, o.ready_at, o.assigned_at, o.picked_up_at, o.delivered_at,
		       o.created_at, o.updated_at, r.lat, r.lng, r.avg_prep_seconds
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
		FOR NO KEY UPDATE OF o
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
		return orderWithRestaurant{}, fmt.Errorf("lock order: %w", err)
	}
	row.Status = domain.OrderStatus(statusStr)
	row.PaymentStatus = domain.PaymentStatus(payStr)
	return row, nil
}

func validateTransitionAndRole(claims auth.Claims, row orderWithRestaurant, target domain.OrderStatus) error {
	switch target {
	case domain.OrderStatusAccepted:
		return validateAcceptTransition(claims, row)
	case domain.OrderStatusReady:
		return validateReadyTransition(claims, row)
	case domain.OrderStatusPickedUp:
		return validatePickupTransition(claims, row)
	case domain.OrderStatusDelivered:
		return validateDeliverTransition(claims, row)
	case domain.OrderStatusCancelled:
		return validateCancelTransition(claims, row)
	case domain.OrderStatusPlaced:
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeInvalidStateTransition, "cannot transition back to PLACED")
	default:
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeInvalidStateTransition, "invalid status transition")
	}
}

func validateAcceptTransition(claims auth.Claims, row orderWithRestaurant) error {
	if !isOwningRestaurantOrAdmin(claims, row.RestaurantID) {
		return domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "only owning restaurant or admin can accept order")
	}
	if row.Status != domain.OrderStatusPlaced {
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeInvalidStateTransition, "order must be PLACED to transition to ACCEPTED")
	}
	if row.PaymentStatus != domain.PaymentStatusPaid {
		return domain.NewAppError(http.StatusConflict, domain.ErrCodePaymentRequired, "order payment must be PAID before acceptance")
	}
	return nil
}

func validateReadyTransition(claims auth.Claims, row orderWithRestaurant) error {
	if !isOwningRestaurantOrAdmin(claims, row.RestaurantID) {
		return domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "only owning restaurant or admin can mark order READY")
	}
	if row.Status != domain.OrderStatusAccepted {
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeInvalidStateTransition, "order must be ACCEPTED to transition to READY")
	}
	return nil
}

func validatePickupTransition(claims auth.Claims, row orderWithRestaurant) error {
	if claims.Role != domain.RoleRider && claims.Role != domain.RoleAdmin {
		return domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "only assigned rider or admin can mark order PICKED_UP")
	}
	// Check rider ownership before status to avoid leaking state across tenants,
	// while preserving the Assigned-Rider Guard (409) on unassigned READY orders.
	if claims.Role == domain.RoleRider {
		if row.RiderID != nil && claims.ActorID != *row.RiderID {
			return domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "rider is not assigned to this order")
		}
		if row.RiderID == nil && row.Status != domain.OrderStatusReady {
			return domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "rider is not assigned to this order")
		}
	}
	if row.Status != domain.OrderStatusReady {
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeInvalidStateTransition, "order must be READY to transition to PICKED_UP")
	}
	// Enforce assigned-rider guard for all roles, including admin.
	if row.RiderID == nil {
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeInvalidStateTransition, "cannot mark unassigned order as PICKED_UP")
	}
	return nil
}

func validateDeliverTransition(claims auth.Claims, row orderWithRestaurant) error {
	if claims.Role != domain.RoleRider && claims.Role != domain.RoleAdmin {
		return domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "only assigned rider or admin can mark order DELIVERED")
	}
	if claims.Role == domain.RoleRider && (row.RiderID == nil || claims.ActorID != *row.RiderID) {
		return domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "rider is not assigned to this order")
	}
	if row.Status != domain.OrderStatusPickedUp {
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeInvalidStateTransition, "order must be PICKED_UP to transition to DELIVERED")
	}
	if row.RiderID == nil {
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeInvalidStateTransition, "cannot deliver unassigned order")
	}
	return nil
}

func validateCancelTransition(claims auth.Claims, row orderWithRestaurant) error {
	canEverCancel := claims.Role == domain.RoleAdmin ||
		(claims.Role == domain.RoleCustomer && claims.ActorID == row.CustomerID) ||
		(claims.Role == domain.RoleRestaurant && claims.ActorID == row.RestaurantID)
	if !canEverCancel {
		return domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "not allowed to cancel this order")
	}
	switch row.Status {
	case domain.OrderStatusPlaced, domain.OrderStatusAccepted:
		return nil
	case domain.OrderStatusReady:
		if isOwningRestaurantOrAdmin(claims, row.RestaurantID) {
			return nil
		}
		return domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "only owning restaurant or admin can cancel a READY order")
	case domain.OrderStatusPickedUp, domain.OrderStatusDelivered, domain.OrderStatusCancelled:
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeInvalidStateTransition, "order cannot be cancelled in current status")
	default:
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeInvalidStateTransition, "order cannot be cancelled")
	}
}

func isOwningRestaurantOrAdmin(claims auth.Claims, restaurantID uuid.UUID) bool {
	if claims.Role == domain.RoleAdmin {
		return true
	}
	return claims.Role == domain.RoleRestaurant && claims.ActorID == restaurantID
}

func (h *Handler) executeTransitionEffects(
	ctx context.Context,
	tx pgx.Tx,
	row *orderWithRestaurant,
	actorID uuid.UUID,
	target domain.OrderStatus,
	pickupRiderLoc *domain.Coords,
) (string, error) {
	promisedETASec, err := h.applyRiderAndOfferSideEffects(ctx, tx, row, target, pickupRiderLoc)
	if err != nil {
		return "", err
	}

	if err := updateOrderStatusRow(ctx, tx, row, target, promisedETASec); err != nil {
		return "", err
	}

	eventType := statusEventType(target)
	metadata := "{}"
	if target == domain.OrderStatusCancelled && row.PaymentStatus == domain.PaymentStatusRefundRequired {
		metadata = `{"refund_required":true}`
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO order_events (order_id, order_seq, event_type, actor_id, metadata)
		VALUES ($1, $2, $3, $4, $5::jsonb)
	`, row.ID, row.EventSeq, eventType, actorID, metadata); err != nil {
		return "", fmt.Errorf("insert order event %s: %w", eventType, err)
	}

	if err := h.enqueueTransitionJobs(ctx, tx, row, target); err != nil {
		return "", err
	}
	return eventType, nil
}

func (h *Handler) enqueueTransitionJobs(ctx context.Context, tx pgx.Tx, row *orderWithRestaurant, target domain.OrderStatus) error {
	if h.deps.RiverClient == nil {
		return nil
	}
	if target == domain.OrderStatusReady {
		if _, err := h.deps.RiverClient.InsertTx(ctx, tx, jobs.DispatchOrderArgs{
			OrderID: row.ID,
			Attempt: 1,
		}, nil); err != nil {
			return fmt.Errorf("enqueue dispatch job: %w", err)
		}
	}
	if (target == domain.OrderStatusDelivered || target == domain.OrderStatusCancelled) && row.RiderID != nil {
		if _, err := h.deps.RiverClient.InsertTx(ctx, tx, jobs.DispatchFreedSlotArgs{
			RiderID:        *row.RiderID,
			TriggerOrderID: row.ID,
		}, nil); err != nil {
			return fmt.Errorf("enqueue freed-slot dispatch job: %w", err)
		}
	}
	return nil
}

func (h *Handler) applyPickupSideEffect(ctx context.Context, tx pgx.Tx, row *orderWithRestaurant, riderLoc *domain.Coords) (int, error) {
	if _, err := tx.Exec(ctx, `SELECT id FROM riders WHERE id = $1 FOR NO KEY UPDATE`, *row.RiderID); err != nil {
		return 0, fmt.Errorf("lock rider on pickup: %w", err)
	}
	stops, err := db.AdvanceRiderRouteOnPickup(ctx, tx, *row.RiderID, row.ID)
	if err != nil {
		return 0, err
	}
	return domain.CalculateBatchedETA(domain.ETAInput{
		Status:     domain.OrderStatusPickedUp,
		HasRider:   true,
		Restaurant: row.RestCoords,
		Dropoff:    row.Dropoff,
		Rider:      riderLoc,
	}, stops, row.ID), nil
}

func (h *Handler) applyRiderAndOfferSideEffects(ctx context.Context, tx pgx.Tx, row *orderWithRestaurant, target domain.OrderStatus, pickupRiderLoc *domain.Coords) (int, error) {
	var promisedETASec int
	if target == domain.OrderStatusPickedUp && row.RiderID != nil {
		var err error
		promisedETASec, err = h.applyPickupSideEffect(ctx, tx, row, pickupRiderLoc)
		if err != nil {
			return 0, err
		}
	}

	// Strict global lock order: orders (already locked) -> riders -> dispatch_offers.
	if (target == domain.OrderStatusDelivered || target == domain.OrderStatusCancelled) && row.RiderID != nil {
		if err := releaseRiderOnOrderClose(ctx, tx, *row.RiderID, row.ID); err != nil {
			return 0, err
		}
	}

	// Expire pending offers on cancel even when rider_id is null.
	if target == domain.OrderStatusCancelled {
		if _, err := tx.Exec(ctx, `
			UPDATE dispatch_offers
			SET status = 'EXPIRED', responded_at = clock_timestamp()
			WHERE order_id = $1 AND status = 'PENDING'
		`, row.ID); err != nil {
			return 0, fmt.Errorf("expire pending offers on cancel: %w", err)
		}
	}
	return promisedETASec, nil
}

func updateOrderStatusRow(ctx context.Context, tx pgx.Tx, row *orderWithRestaurant, target domain.OrderStatus, promisedETASec int) error {
	expectedStatus := string(row.Status)
	nextPayStatus := row.PaymentStatus
	if target == domain.OrderStatusCancelled && row.PaymentStatus == domain.PaymentStatusPaid {
		nextPayStatus = domain.PaymentStatusRefundRequired
	}

	var query string
	switch target {
	case domain.OrderStatusReady:
		query = `UPDATE orders SET status = $2, ready_at = clock_timestamp(), updated_at = clock_timestamp(), event_seq = event_seq + 1
		         WHERE id = $1 AND status = $3 RETURNING event_seq, ready_at, picked_up_at, delivered_at, updated_at`
	case domain.OrderStatusPickedUp:
		query = `UPDATE orders SET status = $2, picked_up_at = clock_timestamp(),
		         promised_delivery_at = COALESCE(promised_delivery_at, clock_timestamp() + ($4 * INTERVAL '1 second')),
		         updated_at = clock_timestamp(), event_seq = event_seq + 1
		         WHERE id = $1 AND status = $3 RETURNING event_seq, ready_at, picked_up_at, delivered_at, updated_at`
	case domain.OrderStatusDelivered:
		query = `UPDATE orders SET status = $2, delivered_at = clock_timestamp(), updated_at = clock_timestamp(), event_seq = event_seq + 1
		         WHERE id = $1 AND status = $3 RETURNING event_seq, ready_at, picked_up_at, delivered_at, updated_at`
	case domain.OrderStatusCancelled:
		query = `UPDATE orders SET status = $2, payment_status = $4, updated_at = clock_timestamp(), event_seq = event_seq + 1
		         WHERE id = $1 AND status = $3 RETURNING event_seq, ready_at, picked_up_at, delivered_at, updated_at`
	case domain.OrderStatusAccepted, domain.OrderStatusPlaced:
		query = `UPDATE orders SET status = $2, updated_at = clock_timestamp(), event_seq = event_seq + 1
		         WHERE id = $1 AND status = $3 RETURNING event_seq, ready_at, picked_up_at, delivered_at, updated_at`
	}

	args := []any{row.ID, string(target), expectedStatus}
	switch target {
	case domain.OrderStatusPickedUp:
		args = append(args, promisedETASec)
	case domain.OrderStatusCancelled:
		args = append(args, string(nextPayStatus))
	case domain.OrderStatusPlaced, domain.OrderStatusAccepted, domain.OrderStatusReady, domain.OrderStatusDelivered:
	}

	if err := tx.QueryRow(ctx, query, args...).Scan(
		&row.EventSeq, &row.ReadyAt, &row.PickedUpAt, &row.DeliveredAt, &row.UpdatedAt,
	); err != nil {
		return fmt.Errorf("update order status: %w", err)
	}
	row.Status = target
	row.PaymentStatus = nextPayStatus
	return nil
}

func statusEventType(target domain.OrderStatus) string {
	switch target {
	case domain.OrderStatusAccepted:
		return "ORDER_ACCEPTED"
	case domain.OrderStatusReady:
		return "ORDER_READY"
	case domain.OrderStatusPickedUp:
		return "ORDER_PICKED_UP"
	case domain.OrderStatusDelivered:
		return "ORDER_DELIVERED"
	case domain.OrderStatusCancelled:
		return "ORDER_CANCELLED"
	case domain.OrderStatusPlaced:
		return "ORDER_PLACED"
	default:
		return "ORDER_UPDATED"
	}
}

const postCommitPublishTimeout = 2 * time.Second

func (h *Handler) publishStateEvent(ctx context.Context, row orderWithRestaurant, eta int, eventType string) {
	h.publishStateEventWithLoc(ctx, row, eta, eventType, h.fetchRiderLocation(ctx, row.Status, row.RiderID))
}

func (h *Handler) publishStateEventWithLoc(ctx context.Context, row orderWithRestaurant, eta int, eventType string, riderLoc *domain.Coords) {
	if h.deps.Publisher == nil {
		return
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitPublishTimeout)
	defer cancel()

	var trackLoc *domain.Coords
	if row.Status == domain.OrderStatusReady || row.Status == domain.OrderStatusPickedUp {
		trackLoc = riderLoc
	}
	ev := domain.TrackEvent{
		Kind:          domain.TrackEventKindStateEvent,
		OrderSeq:      row.EventSeq,
		OrderID:       row.ID,
		Status:        row.Status,
		RiderLocation: trackLoc,
		ETASeconds:    eta,
		EventType:     eventType,
		OccurredAt:    time.Now().UTC(),
	}
	if err := h.deps.Publisher.PublishTrackEvent(pubCtx, ev); err != nil && h.deps.Logger != nil {
		h.deps.Logger.WarnContext(pubCtx, "publish order state event failed",
			slog.String("order_id", row.ID.String()),
			slog.String("error", err.Error()),
		)
	}
}

func releaseRiderOnOrderClose(ctx context.Context, tx pgx.Tx, riderID, orderID uuid.UUID) error {
	if _, err := tx.Exec(ctx, `SELECT id FROM riders WHERE id = $1 FOR NO KEY UPDATE`, riderID); err != nil {
		return fmt.Errorf("lock rider: %w", err)
	}
	ct, err := tx.Exec(ctx, `UPDATE riders SET active_orders = active_orders - 1 WHERE id = $1 AND active_orders > 0`, riderID)
	if err != nil {
		return fmt.Errorf("decrement rider active_orders: %w", err)
	}
	if ct.RowsAffected() != 1 {
		return fmt.Errorf("decrement rider active_orders: expected 1 row updated for rider %s, got %d", riderID.String(), ct.RowsAffected())
	}
	return db.CollapseRiderRouteOnClose(ctx, tx, riderID, orderID)
}
