package db_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/testutil"
)

func TestIsRetryableLockError(t *testing.T) {
	t.Parallel()

	assert.True(t, db.IsRetryableLockError(&pgconn.PgError{Code: "40P01"}))
	assert.True(t, db.IsRetryableLockError(&pgconn.PgError{Code: "55P03"}))
	assert.True(t, db.IsRetryableLockError(fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: "40P01"})))
	assert.False(t, db.IsRetryableLockError(&pgconn.PgError{Code: "23503"}))
	assert.False(t, db.IsRetryableLockError(errors.New("plain error")))
}

func TestWithTxRetryCommitAndRetry(t *testing.T) {
	ctx := t.Context()
	dbURL := testutil.DBURL()
	testutil.AcquireDBLock(t, dbURL)

	pools, err := db.NewPools(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pools.Close)
	require.NoError(t, db.Migrate(ctx, pools, db.FindMigrationsDir()))

	userID := uuid.New()
	t.Cleanup(func() {
		_, _ = pools.API.Exec(context.WithoutCancel(ctx), `DELETE FROM users WHERE id = $1`, userID)
	})
	attempts := 0
	err = db.WithTxRetry(ctx, pools.API, func(txCtx context.Context, tx pgx.Tx) error {
		attempts++
		if attempts == 1 {
			return &pgconn.PgError{Code: "40P01"}
		}
		_, execErr := tx.Exec(txCtx, `INSERT INTO users (id, role, name) VALUES ($1, 'customer', 'retry-test')`, userID)
		return execErr
	})
	require.NoError(t, err)
	assert.Equal(t, 2, attempts)

	var name string
	err = pools.API.QueryRow(ctx, `SELECT name FROM users WHERE id = $1`, userID).Scan(&name)
	require.NoError(t, err)
	assert.Equal(t, "retry-test", name)

	// Non-retryable error must not retry and must roll back.
	nonRetryID := uuid.New()
	attempts = 0
	err = db.WithTxRetry(ctx, pools.API, func(txCtx context.Context, tx pgx.Tx) error {
		attempts++
		_, execErr := tx.Exec(txCtx, `INSERT INTO users (id, role, name) VALUES ($1, 'customer', 'rollback-test')`, nonRetryID)
		require.NoError(t, execErr)
		return errors.New("abort tx")
	})
	require.Error(t, err)
	assert.Equal(t, 1, attempts)

	var count int
	err = pools.API.QueryRow(ctx, `SELECT count(*) FROM users WHERE id = $1`, nonRetryID).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, 0, count)
}

func TestNewPoolsFailsFastOnCanceledContext(t *testing.T) {
	t.Parallel()

	cancelledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := db.NewPools(cancelledCtx, testutil.DBURL())
	require.Error(t, err)
	require.ErrorIs(t, err, context.Canceled)
}
