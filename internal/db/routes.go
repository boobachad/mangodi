package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/boobachad/mangodi/internal/domain"
)

type QueryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func LoadRiderRouteStops(ctx context.Context, q QueryRower, riderID uuid.UUID) ([]domain.RouteStop, error) {
	if q == nil {
		return nil, nil
	}
	var raw []byte
	err := q.QueryRow(ctx, `SELECT stops FROM rider_routes WHERE rider_id = $1`, riderID).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load rider_routes: %w", err)
	}
	var stops []domain.RouteStop
	if err := json.Unmarshal(raw, &stops); err != nil {
		return nil, fmt.Errorf("unmarshal rider_routes stops: %w", err)
	}
	return stops, nil
}

func SaveRiderRouteStops(ctx context.Context, tx pgx.Tx, riderID uuid.UUID, stops []domain.RouteStop) error {
	if len(stops) == 0 {
		return DeleteRiderRoute(ctx, tx, riderID)
	}
	raw, err := json.Marshal(stops)
	if err != nil {
		return fmt.Errorf("marshal rider_routes stops: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO rider_routes (rider_id, stops, updated_at)
		VALUES ($1, $2, clock_timestamp())
		ON CONFLICT (rider_id) DO UPDATE
		SET stops = EXCLUDED.stops, updated_at = clock_timestamp()
	`, riderID, raw); err != nil {
		return fmt.Errorf("upsert rider_routes: %w", err)
	}
	return nil
}

func DeleteRiderRoute(ctx context.Context, tx pgx.Tx, riderID uuid.UUID) error {
	if _, err := tx.Exec(ctx, `DELETE FROM rider_routes WHERE rider_id = $1`, riderID); err != nil {
		return fmt.Errorf("delete rider_routes: %w", err)
	}
	return nil
}

func AdvanceRiderRouteOnPickup(ctx context.Context, tx pgx.Tx, riderID, orderID uuid.UUID) ([]domain.RouteStop, error) {
	stops, err := LoadRiderRouteStops(ctx, tx, riderID)
	if err != nil || len(stops) == 0 {
		return nil, err
	}
	remaining := make([]domain.RouteStop, 0, len(stops))
	for _, s := range stops {
		if s.OrderID == orderID && s.Type == domain.RouteStopTypePickup {
			continue
		}
		remaining = append(remaining, s)
	}
	if err := SaveRiderRouteStops(ctx, tx, riderID, remaining); err != nil {
		return nil, err
	}
	return remaining, nil
}

func CollapseRiderRouteOnClose(ctx context.Context, tx pgx.Tx, riderID, orderID uuid.UUID) error {
	stops, err := LoadRiderRouteStops(ctx, tx, riderID)
	if err != nil || len(stops) == 0 {
		return err
	}
	remaining := make([]domain.RouteStop, 0, len(stops))
	distinctOrders := make(map[uuid.UUID]struct{})
	for _, s := range stops {
		if s.OrderID == orderID {
			continue
		}
		remaining = append(remaining, s)
		distinctOrders[s.OrderID] = struct{}{}
	}
	if len(distinctOrders) <= 1 {
		return DeleteRiderRoute(ctx, tx, riderID)
	}
	return SaveRiderRouteStops(ctx, tx, riderID, remaining)
}
