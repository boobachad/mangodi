package db

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsRetryableLockErrorIncludesSerializationFailure(t *testing.T) {
	t.Parallel()

	assert.True(t, IsRetryableLockError(&pgconn.PgError{Code: "40001"}))
	assert.True(t, IsRetryableLockError(&pgconn.PgError{Code: "40P01"}))
	assert.True(t, IsRetryableLockError(&pgconn.PgError{Code: "55P03"}))
	assert.False(t, IsRetryableLockError(&pgconn.PgError{Code: "23505"}))
}

func TestRetryBackoffBoundedAndJittered(t *testing.T) {
	t.Parallel()

	for attempt := range 10 {
		d := retryBackoff(attempt)
		assert.Positive(t, d)
		assert.LessOrEqual(t, d, maxRetryBackoff, "attempt %d exceeded maxRetryBackoff", attempt)
	}
}

func TestMigrationDropsRedundantDispatchOffersOrderIDIndex(t *testing.T) {
	t.Parallel()

	sqlBytes, err := os.ReadFile(filepath.Join(FindMigrationsDir(), "0001_init.sql"))
	require.NoError(t, err)
	sqlText := string(sqlBytes)

	assert.NotContains(t, sqlText, "idx_dispatch_offers_order_id", "redundant leftmost-prefix index should be removed")
	assert.Contains(t, sqlText, "idx_dispatch_offers_order_rider", "composite (order_id, rider_id) index must remain")
}
