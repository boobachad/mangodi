package orders

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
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

	var updated orderWithRestaurant
	err = db.WithTxRetry(ctx, h.deps.Pool, func(txCtx context.Context, tx pgx.Tx) error {
		var txErr error
		updated, _, txErr = h.applyStatusTransitionTx(txCtx, tx, claims, orderID, target)
		return txErr
	})
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.deps.Logger, err)
	}

	riderLoc := h.fetchRiderLocation(ctx, updated.Status, updated.RiderID)
	detail := h.buildOrderDetailWithLoc(updated, riderLoc)
	return &OrderDetailOutput{Body: detail}, nil
}

func (h *Handler) applyStatusTransitionTx(
	ctx context.Context,
	tx pgx.Tx,
	claims auth.Claims,
	orderID uuid.UUID,
	target domain.OrderStatus,
) (orderWithRestaurant, string, error) {
	row, err := lockOrderForUpdate(ctx, tx, orderID)
	if err != nil {
		return orderWithRestaurant{}, "", err
	}

	if err := validateTransitionAndRole(claims, row, target); err != nil {
		return orderWithRestaurant{}, "", err
	}

	if err := updateOrderStatusRow(ctx, tx, &row, target, remainingPrep(row)); err != nil {
		return orderWithRestaurant{}, "", err
	}

	return row, "", nil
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
	case domain.OrderStatusCancelled:
		return validateCancelTransition(claims, row)
	case domain.OrderStatusPickedUp, domain.OrderStatusDelivered:
		return domain.NewAppError(http.StatusConflict, domain.ErrCodeInvalidStateTransition, "unsupported transition")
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

func validateCancelTransition(claims auth.Claims, row orderWithRestaurant) error {
	switch row.Status {
	case domain.OrderStatusPlaced, domain.OrderStatusAccepted:
		if claims.Role == domain.RoleAdmin ||
			(claims.Role == domain.RoleCustomer && claims.ActorID == row.CustomerID) ||
			(claims.Role == domain.RoleRestaurant && claims.ActorID == row.RestaurantID) {
			return nil
		}
		return domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "not allowed to cancel this order")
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
