package db

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/boobachad/mangodi/internal/jobs"
)

const (
	cleanupBatchSize  = 500
	cleanupSoftBudget = 12 * time.Second
)

type CleanupOldDataWorker struct {
	river.WorkerDefaults[jobs.CleanupOldDataArgs]

	pool   *pgxpool.Pool
	logger *slog.Logger
}

func NewCleanupOldDataWorker(pool *pgxpool.Pool, logger *slog.Logger) *CleanupOldDataWorker {
	return &CleanupOldDataWorker{
		pool:   pool,
		logger: logger,
	}
}

func (w *CleanupOldDataWorker) Work(ctx context.Context, job *river.Job[jobs.CleanupOldDataArgs]) error {
	deadline := time.Now().Add(cleanupSoftBudget)

	totalKeys, err := w.pruneIdempotencyKeysBatched(ctx, deadline)
	if err != nil {
		return err
	}

	totalOrders, err := w.pruneClosedOrdersBatched(ctx, deadline)
	if err != nil {
		return err
	}

	if err := w.completeJob(ctx, job); err != nil {
		return err
	}

	if w.logger != nil {
		w.logger.InfoContext(
			ctx,
			"cleanup_old_data completed",
			slog.Int64("pruned_idempotency_keys", totalKeys),
			slog.Int64("pruned_closed_orders", totalOrders),
		)
	}
	return nil
}

func (w *CleanupOldDataWorker) pruneIdempotencyKeysBatched(ctx context.Context, deadline time.Time) (int64, error) {
	var total int64
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		var pruned int64
		err := w.runTx(ctx, func(txCtx context.Context, tx pgx.Tx) error {
			tag, execErr := tx.Exec(txCtx, `
				DELETE FROM idempotency_keys
				WHERE ctid IN (
					SELECT ctid FROM idempotency_keys
					WHERE created_at < clock_timestamp() - INTERVAL '7 days'
					LIMIT $1
				)
			`, cleanupBatchSize)
			if execErr != nil {
				return fmt.Errorf("prune old idempotency_keys: %w", execErr)
			}
			pruned = tag.RowsAffected()
			return nil
		})
		if err != nil {
			return total, err
		}
		total += pruned
		if pruned < cleanupBatchSize {
			return total, nil
		}
	}
	return total, nil
}

func (w *CleanupOldDataWorker) pruneClosedOrdersBatched(ctx context.Context, deadline time.Time) (int64, error) {
	var total int64
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		var pruned int64
		err := w.runTx(ctx, func(txCtx context.Context, tx pgx.Tx) error {
			n, pruneErr := pruneStaleClosedOrdersBatch(txCtx, tx)
			if pruneErr != nil {
				return pruneErr
			}
			pruned = n
			return nil
		})
		if err != nil {
			return total, err
		}
		total += pruned
		if pruned < cleanupBatchSize {
			return total, nil
		}
	}
	return total, nil
}

func (w *CleanupOldDataWorker) completeJob(ctx context.Context, job *river.Job[jobs.CleanupOldDataArgs]) error {
	return w.runTx(ctx, func(txCtx context.Context, tx pgx.Tx) error {
		if _, err := river.JobCompleteTx[*riverpgxv5.Driver](txCtx, tx, job); err != nil {
			return fmt.Errorf("complete cleanup job: %w", err)
		}
		return nil
	})
}

func (w *CleanupOldDataWorker) runTx(ctx context.Context, fn func(context.Context, pgx.Tx) error) error {
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin cleanup tx: %w", err)
	}
	defer func() {
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()
		_ = tx.Rollback(rbCtx)
	}()

	if err := fn(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit cleanup tx: %w", err)
	}
	return nil
}

func pruneStaleClosedOrdersBatch(ctx context.Context, tx pgx.Tx) (int64, error) {
	// Lock candidate orders first in ascending ID order (FOR NO KEY UPDATE SKIP LOCKED)
	// before deleting child rows to preserve global lock order (orders -> child tables).
	staleOrderIDs, err := fetchStaleClosedOrderIDs(ctx, tx, cleanupBatchSize)
	if err != nil || len(staleOrderIDs) == 0 {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM order_events WHERE order_id = ANY($1::uuid[])`, staleOrderIDs); err != nil {
		return 0, fmt.Errorf("prune old order_events: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM payment_events WHERE order_id = ANY($1::uuid[])`, staleOrderIDs); err != nil {
		return 0, fmt.Errorf("prune old payment_events: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM dispatch_offers WHERE order_id = ANY($1::uuid[])`, staleOrderIDs); err != nil {
		return 0, fmt.Errorf("prune old dispatch_offers: %w", err)
	}
	ordersTag, err := tx.Exec(ctx, `
		DELETE FROM orders
		WHERE id = ANY($1::uuid[])
		  AND status IN ('DELIVERED', 'CANCELLED')
		  AND updated_at < clock_timestamp() - INTERVAL '7 days'
	`, staleOrderIDs)
	if err != nil {
		return 0, fmt.Errorf("prune old closed orders: %w", err)
	}
	return ordersTag.RowsAffected(), nil
}

func fetchStaleClosedOrderIDs(ctx context.Context, tx pgx.Tx, limit int) ([]uuid.UUID, error) {
	rows, err := tx.Query(ctx, `
		SELECT id FROM orders
		WHERE status IN ('DELIVERED', 'CANCELLED')
		  AND updated_at < clock_timestamp() - INTERVAL '7 days'
		ORDER BY id ASC
		LIMIT $1
		FOR NO KEY UPDATE SKIP LOCKED
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("query stale closed orders: %w", err)
	}
	defer rows.Close()

	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan stale closed order id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate stale closed orders: %w", err)
	}
	return ids, nil
}
