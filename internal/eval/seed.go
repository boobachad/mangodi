package eval

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/boobachad/mangodi/internal/domain"
)

func (h *Handler) persistActorsTx(
	ctx context.Context,
	near domain.Coords,
	capacity, numRestaurants, numRiders, numCustomers int,
	out *SeedActorsOutput,
	riderCoords *[]seededRiderCoord,
) error {
	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin eval seed tx: %w", err)
	}
	defer func() {
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()
		_ = tx.Rollback(rbCtx)
	}()

	batch := &pgx.Batch{}
	if err := h.queueRestaurants(batch, near, numRestaurants, &out.Body.Restaurants); err != nil {
		return err
	}
	if err := h.queueRiders(batch, near, capacity, numRiders, &out.Body.Riders, riderCoords); err != nil {
		return err
	}
	if err := h.queueCustomers(batch, numCustomers, &out.Body.Customers); err != nil {
		return err
	}
	if err := execSeedBatch(ctx, tx, batch); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit eval seed tx: %w", err)
	}
	return nil
}

func execSeedBatch(ctx context.Context, tx pgx.Tx, batch *pgx.Batch) error {
	if batch.Len() == 0 {
		return nil
	}
	br := tx.SendBatch(ctx, batch)
	for i := range batch.Len() {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return fmt.Errorf("eval seed batch item %d: %w", i, err)
		}
	}
	if err := br.Close(); err != nil {
		return fmt.Errorf("close eval seed batch: %w", err)
	}
	return nil
}

func (h *Handler) queueRestaurants(
	batch *pgx.Batch,
	near domain.Coords,
	count int,
	dest *[]SeededActor,
) error {
	for i := range count {
		id := uuid.New()
		// restaurants[0] MUST be at exact near (0 jitter) for deterministic nearest-rider tests.
		coords := near
		if i > 0 {
			coords = near
		}
		batch.Queue(`INSERT INTO users (id, role, name) VALUES ($1, $2, $3)`,
			id, string(domain.RoleRestaurant), fmt.Sprintf("eval-restaurant-%d", i))
		batch.Queue(`INSERT INTO restaurants (id, lat, lng) VALUES ($1, $2, $3)`,
			id, coords.Lat, coords.Lng)
		tok, err := h.auth.IssueToken(id, domain.RoleRestaurant, seedTokenTTL)
		if err != nil {
			return fmt.Errorf("issue restaurant token: %w", err)
		}
		*dest = append(*dest, SeededActor{ID: id, Token: tok})
	}
	return nil
}

func (h *Handler) queueRiders(
	batch *pgx.Batch,
	near domain.Coords,
	capacity, count int,
	dest *[]SeededRider,
	coordsOut *[]seededRiderCoord,
) error {
	for i := range count {
		id := uuid.New()
		coords := near
		batch.Queue(`INSERT INTO users (id, role, name) VALUES ($1, $2, $3)`,
			id, string(domain.RoleRider), fmt.Sprintf("eval-rider-%d", i))
		batch.Queue(`INSERT INTO riders (id, capacity, active_orders) VALUES ($1, $2, 0)`,
			id, capacity)
		tok, err := h.auth.IssueToken(id, domain.RoleRider, seedTokenTTL)
		if err != nil {
			return fmt.Errorf("issue rider token: %w", err)
		}
		*dest = append(*dest, SeededRider{ID: id, Token: tok, Capacity: capacity})
		*coordsOut = append(*coordsOut, seededRiderCoord{id: id, lat: coords.Lat, lng: coords.Lng})
	}
	return nil
}

func (h *Handler) queueCustomers(
	batch *pgx.Batch,
	count int,
	dest *[]SeededActor,
) error {
	for i := range count {
		id := uuid.New()
		batch.Queue(`INSERT INTO users (id, role, name) VALUES ($1, $2, $3)`,
			id, string(domain.RoleCustomer), fmt.Sprintf("eval-customer-%d", i))
		tok, err := h.auth.IssueToken(id, domain.RoleCustomer, seedTokenTTL)
		if err != nil {
			return fmt.Errorf("issue customer token: %w", err)
		}
		*dest = append(*dest, SeededActor{ID: id, Token: tok})
	}
	return nil
}
