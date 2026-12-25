package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/jobs"
	"github.com/boobachad/mangodi/internal/telemetry"
)

const (
	defaultOfferTTL       = 30 * time.Second
	timeoutScheduleMargin = 250 * time.Millisecond
)

type DispatchOrderWorker struct {
	river.WorkerDefaults[jobs.DispatchOrderArgs]

	pool        *pgxpool.Pool
	rdb         *redis.Client
	locator     domain.RiderLocator
	metrics     *telemetry.Metrics
	logger      *slog.Logger
	offerTTL    time.Duration
	riverClient *river.Client[pgx.Tx]
}

func (w *DispatchOrderWorker) SetRiverClient(c *river.Client[pgx.Tx]) {
	w.riverClient = c
}

func NewDispatchOrderWorker(
	pool *pgxpool.Pool,
	rdb *redis.Client,
	locator domain.RiderLocator,
	metrics *telemetry.Metrics,
	logger *slog.Logger,
) *DispatchOrderWorker {
	return &DispatchOrderWorker{
		pool:     pool,
		rdb:      rdb,
		locator:  locator,
		metrics:  metrics,
		logger:   logger,
		offerTTL: defaultOfferTTL,
	}
}

func (w *DispatchOrderWorker) Work(ctx context.Context, job *river.Job[jobs.DispatchOrderArgs]) error {
	riverClient := resolveRiverClient(ctx, w.riverClient)

	ord, ready, err := w.loadOrderForDispatch(ctx, job.Args.OrderID)
	if err != nil {
		return err
	}
	if !ready {
		return completeJobOnly(ctx, w.pool, job)
	}

	candidates, err := findRankedCandidates(ctx, w.pool, w.rdb, w.locator, ord)
	if err != nil {
		return err
	}

	created, err := w.createOfferTx(ctx, riverClient, job, candidates)
	if err != nil {
		return err
	}
	if created && w.metrics != nil {
		w.metrics.OffersCreated.Add(1)
	}
	return nil
}

func (w *DispatchOrderWorker) loadOrderForDispatch(ctx context.Context, orderID uuid.UUID) (orderContext, bool, error) {
	var (
		ord        orderContext
		status     string
		riderID    *uuid.UUID
		readyAtPtr *time.Time
	)
	err := w.pool.QueryRow(ctx, `
		SELECT o.id, o.status, o.rider_id, r.lat, r.lng, o.dropoff_lat, o.dropoff_lng, o.ready_at, o.created_at
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
	`, orderID).Scan(
		&ord.orderID, &status, &riderID,
		&ord.pickup.Lat, &ord.pickup.Lng,
		&ord.dropoff.Lat, &ord.dropoff.Lng,
		&readyAtPtr, &ord.createdAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return orderContext{}, false, nil
	}
	if err != nil {
		return orderContext{}, false, fmt.Errorf("load order for dispatch: %w", err)
	}
	if status != string(domain.OrderStatusReady) || riderID != nil {
		return orderContext{}, false, nil
	}
	if readyAtPtr != nil {
		ord.readyAt = *readyAtPtr
	} else {
		ord.readyAt = ord.createdAt
	}
	return ord, true, nil
}

func (w *DispatchOrderWorker) createOfferTx(
	ctx context.Context,
	riverClient *river.Client[pgx.Tx],
	job *river.Job[jobs.DispatchOrderArgs],
	candidates []rankedCandidate,
) (bool, error) {
	_ = riverClient
	_ = candidates
	return false, completeJobOnly(ctx, w.pool, job)
}

func completeJobOnly[T river.JobArgs](ctx context.Context, pool *pgxpool.Pool, job *river.Job[T]) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin job completion tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	return completeAndCommit(ctx, tx, job)
}

func completeAndCommit[T river.JobArgs](ctx context.Context, tx pgx.Tx, job *river.Job[T]) error {
	if _, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job); err != nil {
		return fmt.Errorf("complete river job in tx: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit river job tx: %w", err)
	}
	return nil
}

func resolveRiverClient(ctx context.Context, fallback *river.Client[pgx.Tx]) *river.Client[pgx.Tx] {
	if c, err := river.ClientFromContextSafely[pgx.Tx](ctx); err == nil && c != nil {
		return c
	}
	return fallback
}
