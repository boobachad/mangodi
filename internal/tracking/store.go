package tracking

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
)

type OrderSnapshot struct {
	ID             uuid.UUID
	CustomerID     uuid.UUID
	RestaurantID   uuid.UUID
	RiderID        *uuid.UUID
	Status         domain.OrderStatus
	EventSeq       int
	Dropoff        domain.Coords
	RestCoords     domain.Coords
	AvgPrepSeconds int
	CreatedAt      time.Time
	RouteStops     []domain.RouteStop
}

type StoredEvent struct {
	OrderSeq  int
	EventType string
	CreatedAt time.Time
}

type OrderStore interface {
	LoadOrderSnapshot(ctx context.Context, orderID uuid.UUID) (OrderSnapshot, error)
	EventExists(ctx context.Context, orderID uuid.UUID, seq int) (bool, error)
	ListMissedEvents(ctx context.Context, orderID uuid.UUID, afterSeq int) ([]StoredEvent, error)
}

func NewPGOrderStore(pool *pgxpool.Pool) OrderStore {
	return &pgOrderStore{pool: pool}
}

type pgOrderStore struct {
	pool *pgxpool.Pool
}

func (s *pgOrderStore) LoadOrderSnapshot(ctx context.Context, orderID uuid.UUID) (OrderSnapshot, error) {
	var snap OrderSnapshot
	var statusStr string
	err := s.pool.QueryRow(ctx, `
		SELECT o.id, o.customer_id, o.restaurant_id, o.rider_id, o.status, o.event_seq,
		       o.dropoff_lat, o.dropoff_lng, o.created_at, r.lat, r.lng, r.avg_prep_seconds
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
	`, orderID).Scan(
		&snap.ID, &snap.CustomerID, &snap.RestaurantID, &snap.RiderID, &statusStr, &snap.EventSeq,
		&snap.Dropoff.Lat, &snap.Dropoff.Lng, &snap.CreatedAt,
		&snap.RestCoords.Lat, &snap.RestCoords.Lng, &snap.AvgPrepSeconds,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return OrderSnapshot{}, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "order not found")
	}
	if err != nil {
		return OrderSnapshot{}, fmt.Errorf("load order snapshot: %w", err)
	}
	snap.Status = domain.OrderStatus(statusStr)
	if snap.RiderID != nil && isActiveTrackingStatus(snap.Status) {
		snap.RouteStops, _ = db.LoadRiderRouteStops(ctx, s.pool, *snap.RiderID)
	}
	return snap, nil
}

func (s *pgOrderStore) EventExists(ctx context.Context, orderID uuid.UUID, seq int) (bool, error) {
	var exists bool
	if err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM order_events WHERE order_id = $1 AND order_seq = $2
		)
	`, orderID, seq).Scan(&exists); err != nil {
		return false, fmt.Errorf("check order event exists: %w", err)
	}
	return exists, nil
}

func (s *pgOrderStore) ListMissedEvents(ctx context.Context, orderID uuid.UUID, afterSeq int) ([]StoredEvent, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT order_seq, event_type, created_at
		FROM order_events
		WHERE order_id = $1 AND order_seq > $2
		ORDER BY order_seq ASC
	`, orderID, afterSeq)
	if err != nil {
		return nil, fmt.Errorf("list missed order events: %w", err)
	}
	defer rows.Close()

	events := make([]StoredEvent, 0)
	for rows.Next() {
		var ev StoredEvent
		if scanErr := rows.Scan(&ev.OrderSeq, &ev.EventType, &ev.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan missed order event: %w", scanErr)
		}
		events = append(events, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate missed order events: %w", err)
	}
	return events, nil
}
