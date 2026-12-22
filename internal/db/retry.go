package db

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	sqlStateDeadlockDetected     = "40P01"
	sqlStateLockNotAvailable     = "55P03"
	sqlStateSerializationFailure = "40001"
	maxTxRetryAttempts           = 3
	baseRetryBackoff             = 15 * time.Millisecond
	maxRetryBackoff              = 250 * time.Millisecond
)

func IsRetryableLockError(err error) bool {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return pgErr.Code == sqlStateDeadlockDetected ||
			pgErr.Code == sqlStateLockNotAvailable ||
			pgErr.Code == sqlStateSerializationFailure
	}
	return false
}

// WithTxRetry executes fn in a transaction and retries up to 3 attempts
// on SQLSTATE 40P01, 55P03, or 40001 with capped jittered backoff.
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
		if waitErr := waitBackoff(ctx, retryBackoff(attempt)); waitErr != nil {
			return err
		}
	}
	return lastErr
}

func retryBackoff(attempt int) time.Duration {
	capped := min(baseRetryBackoff<<attempt, maxRetryBackoff)
	half := capped / 2
	n, err := rand.Int(rand.Reader, big.NewInt(int64(half)+1))
	if err != nil {
		return capped
	}
	return half + time.Duration(n.Int64())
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
