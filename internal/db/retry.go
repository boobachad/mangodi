package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	sqlStateDeadlockDetected = "40P01"
	sqlStateLockNotAvailable = "55P03"
	maxTxRetryAttempts       = 3
	fixedRetryBackoff        = 25 * time.Millisecond
)

func IsRetryableLockError(err error) bool {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return pgErr.Code == sqlStateDeadlockDetected ||
			pgErr.Code == sqlStateLockNotAvailable
	}
	return false
}

// WithTxRetry executes fn in a transaction and retries up to 3 attempts on transient lock errors.
func WithTxRetry(ctx context.Context, pool *pgxpool.Pool, fn func(context.Context, pgx.Tx) error) error {
	var lastErr error
	for attempt := range maxTxRetryAttempts {
		err := runSingleTx(ctx, pool, fn)
		if err == nil {
			return nil
		}
		lastErr = err
		if !IsRetryableLockError(err) || attempt == maxTxRetryAttempts-1 || ctx.Err() != nil {
			return err
		}
		if waitErr := waitBackoff(ctx, fixedRetryBackoff); waitErr != nil {
			return err
		}
	}
	return lastErr
}

func runSingleTx(ctx context.Context, pool *pgxpool.Pool, fn func(context.Context, pgx.Tx) error) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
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
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

func waitBackoff(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
