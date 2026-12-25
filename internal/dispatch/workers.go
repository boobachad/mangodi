package dispatch

import (
	"context"
	"encoding/json"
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

	"github.com/boobachad/mangodi/internal/db"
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

	if err := w.dispatchHigherPriorityOrders(ctx, riverClient, job.Args.OrderID); err != nil && w.logger != nil {
		w.logger.WarnContext(ctx, "surge priority pre-dispatch failed", slog.String("error", err.Error()))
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
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin dispatch tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	eligible, err := lockOrderAndCheckDispatchable(ctx, tx, job.Args.OrderID)
	if err != nil {
		return false, err
	}
	if !eligible {
		return false, completeAndCommit(ctx, tx, job)
	}

	offerID, chosen, expiresAt, inserted, err := w.insertFirstAvailableOffer(ctx, tx, job.Args, candidates)
	if err != nil {
		return false, err
	}

	if !inserted {
		if _, err := riverClient.InsertTx(ctx, tx, jobs.DispatchOrderArgs{
			OrderID: job.Args.OrderID,
			Attempt: job.Args.Attempt + 1,
		}, &river.InsertOpts{
			ScheduledAt: time.Now().Add(RetryBackoff(job.Args.Attempt)),
		}); err != nil {
			return false, fmt.Errorf("enqueue dispatch retry: %w", err)
		}
		return false, completeAndCommit(ctx, tx, job)
	}

	if err := recordOfferCreatedEvent(ctx, tx, job.Args.OrderID, offerID, chosen); err != nil {
		return false, err
	}
	if _, err := riverClient.InsertTx(ctx, tx, jobs.OfferTimeoutArgs{
		OfferID: offerID,
		OrderID: job.Args.OrderID,
		Attempt: job.Args.Attempt,
	}, &river.InsertOpts{
		ScheduledAt: expiresAt.Add(timeoutScheduleMargin),
	}); err != nil {
		return false, fmt.Errorf("enqueue offer timeout: %w", err)
	}

	if err := completeAndCommit(ctx, tx, job); err != nil {
		return false, err
	}
	return true, nil
}

func lockOrderAndCheckDispatchable(ctx context.Context, tx pgx.Tx, orderID uuid.UUID) (bool, error) {
	var (
		status  string
		riderID *uuid.UUID
		seq     int
	)
	err := tx.QueryRow(ctx, `
		SELECT status, rider_id, event_seq
		FROM orders
		WHERE id = $1
		FOR NO KEY UPDATE
	`, orderID).Scan(&status, &riderID, &seq)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("lock order for dispatch: %w", err)
	}
	if status != string(domain.OrderStatusReady) || riderID != nil {
		return false, nil
	}

	var hasPending bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING')
	`, orderID).Scan(&hasPending); err != nil {
		return false, fmt.Errorf("check existing pending offer: %w", err)
	}
	return !hasPending, nil
}

func (w *DispatchOrderWorker) insertFirstAvailableOffer(
	ctx context.Context,
	tx pgx.Tx,
	args jobs.DispatchOrderArgs,
	candidates []rankedCandidate,
) (uuid.UUID, rankedCandidate, time.Time, bool, error) {
	ttlMS := w.offerTTL.Milliseconds()
	for _, cand := range candidates {
		candidateOfferID := uuid.New()
		var (
			insertedID uuid.UUID
			expiresAt  time.Time
		)
		err := tx.QueryRow(ctx, `
			INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
			SELECT $1, $2, $3, $4, 'PENDING', $5, clock_timestamp() + ($6 * INTERVAL '1 millisecond')
			WHERE EXISTS (SELECT 1 FROM riders WHERE id = $3 AND active_orders < capacity)
			ON CONFLICT (rider_id) WHERE status = 'PENDING' DO NOTHING
			RETURNING id, expires_at
		`, candidateOfferID, args.OrderID, cand.riderID, args.Attempt, cand.isBatched, ttlMS).Scan(&insertedID, &expiresAt)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return uuid.Nil, rankedCandidate{}, time.Time{}, false, fmt.Errorf("insert dispatch offer: %w", err)
		}
		return insertedID, cand, expiresAt, true, nil
	}
	return uuid.Nil, rankedCandidate{}, time.Time{}, false, nil
}

func recordOfferCreatedEvent(ctx context.Context, tx pgx.Tx, orderID, offerID uuid.UUID, cand rankedCandidate) error {
	var nextSeq int
	if err := tx.QueryRow(ctx, `
		UPDATE orders
		SET event_seq = event_seq + 1, updated_at = clock_timestamp()
		WHERE id = $1
		RETURNING event_seq
	`, orderID).Scan(&nextSeq); err != nil {
		return fmt.Errorf("increment event_seq for OFFER_CREATED: %w", err)
	}
	meta, err := json.Marshal(map[string]any{
		"offer_id":   offerID.String(),
		"rider_id":   cand.riderID.String(),
		"is_batched": cand.isBatched,
	})
	if err != nil {
		return fmt.Errorf("marshal OFFER_CREATED metadata: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO order_events (order_id, order_seq, event_type, actor_id, metadata)
		VALUES ($1, $2, 'OFFER_CREATED', NULL, $3)
	`, orderID, nextSeq, meta); err != nil {
		return fmt.Errorf("insert OFFER_CREATED event: %w", err)
	}
	return nil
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

const maxPriorityDispatchAttempts = 5

func (w *DispatchOrderWorker) dispatchHigherPriorityOrders(
	ctx context.Context,
	riverClient *river.Client[pgx.Tx],
	targetOrderID uuid.UUID,
) error {
	waiting, err := loadWaitingReadyOrders(ctx, w.pool)
	if err != nil || len(waiting) <= 1 {
		return err
	}
	ranked := prioritizeOrders(ctx, w.pool, w.locator, waiting, time.Now().UTC())
	attempts := 0
	for _, item := range ranked {
		if item.ord.orderID == targetOrderID || attempts >= maxPriorityDispatchAttempts {
			break
		}
		attempts++
		created, err := w.tryDispatchPriorityOrder(ctx, riverClient, item.ord)
		if err != nil {
			return err
		}
		if created && w.metrics != nil {
			w.metrics.OffersCreated.Add(1)
		}
	}
	return nil
}

func (w *DispatchOrderWorker) tryDispatchPriorityOrder(
	ctx context.Context,
	riverClient *river.Client[pgx.Tx],
	ord orderContext,
) (bool, error) {
	candidates, err := findRankedCandidates(ctx, w.pool, w.rdb, w.locator, ord)
	if err != nil || len(candidates) == 0 {
		return false, err
	}

	var created bool
	err = db.WithTxRetry(ctx, w.pool, func(txCtx context.Context, tx pgx.Tx) error {
		created = false
		eligible, txErr := lockOrderAndCheckDispatchable(txCtx, tx, ord.orderID)
		if txErr != nil || !eligible {
			return txErr
		}

		var maxAttempt int
		if txErr := tx.QueryRow(txCtx, `
			SELECT COALESCE(MAX(attempt), 0) FROM dispatch_offers WHERE order_id = $1
		`, ord.orderID).Scan(&maxAttempt); txErr != nil {
			return fmt.Errorf("query priority order attempt: %w", txErr)
		}
		args := jobs.DispatchOrderArgs{OrderID: ord.orderID, Attempt: maxAttempt + 1}

		offerID, chosen, expiresAt, inserted, txErr := w.insertFirstAvailableOffer(txCtx, tx, args, candidates)
		if txErr != nil || !inserted {
			return txErr
		}
		if txErr := recordOfferCreatedEvent(txCtx, tx, ord.orderID, offerID, chosen); txErr != nil {
			return txErr
		}
		if _, txErr := riverClient.InsertTx(txCtx, tx, jobs.OfferTimeoutArgs{
			OfferID: offerID,
			OrderID: ord.orderID,
			Attempt: args.Attempt,
		}, &river.InsertOpts{
			ScheduledAt: expiresAt.Add(timeoutScheduleMargin),
		}); txErr != nil {
			return fmt.Errorf("enqueue priority offer timeout: %w", txErr)
		}
		created = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return created, nil
}

type DispatchFreedSlotWorker struct {
	river.WorkerDefaults[jobs.DispatchFreedSlotArgs]

	dispatchW *DispatchOrderWorker
}

func NewDispatchFreedSlotWorker(
	pool *pgxpool.Pool,
	rdb *redis.Client,
	locator domain.RiderLocator,
	metrics *telemetry.Metrics,
	logger *slog.Logger,
) *DispatchFreedSlotWorker {
	return &DispatchFreedSlotWorker{
		dispatchW: NewDispatchOrderWorker(pool, rdb, locator, metrics, logger),
	}
}

func (w *DispatchFreedSlotWorker) SetRiverClient(c *river.Client[pgx.Tx]) {
	w.dispatchW.SetRiverClient(c)
}

func (w *DispatchFreedSlotWorker) Work(ctx context.Context, job *river.Job[jobs.DispatchFreedSlotArgs]) error {
	riverClient := resolveRiverClient(ctx, w.dispatchW.riverClient)

	waiting, err := loadWaitingReadyOrders(ctx, w.dispatchW.pool)
	if err != nil {
		return err
	}
	ranked := prioritizeOrders(ctx, w.dispatchW.pool, w.dispatchW.locator, waiting, time.Now().UTC())
	attempts := 0
	for _, item := range ranked {
		if attempts >= maxPriorityDispatchAttempts {
			break
		}
		attempts++
		created, dispErr := w.dispatchW.tryDispatchPriorityOrder(ctx, riverClient, item.ord)
		if dispErr != nil {
			if w.dispatchW.logger != nil {
				w.dispatchW.logger.WarnContext(ctx, "freed-slot dispatch failed",
					slog.String("order_id", item.ord.orderID.String()),
					slog.String("error", dispErr.Error()),
				)
			}
			continue
		}
		if created {
			if w.dispatchW.metrics != nil {
				w.dispatchW.metrics.OffersCreated.Add(1)
			}
			break
		}
	}
	return completeJobOnly(ctx, w.dispatchW.pool, job)
}
