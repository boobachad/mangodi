package testutil_test

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/testutil"
)

func TestAcquireDBLockReleasesOnCleanup(t *testing.T) {
	dbURL := testutil.DBURL()

	t.Run("acquire_and_release", func(t *testing.T) {
		conn := testutil.AcquireDBLock(t, dbURL)
		require.NotNil(t, conn)
	})

	// Immediately after the subtest completes, t.Cleanup must have closed the
	// lock connection so pg_try_advisory_lock succeeds on a fresh connection.
	checkConn, err := pgx.Connect(t.Context(), dbURL)
	require.NoError(t, err)
	defer func() {
		_ = checkConn.Close(t.Context())
	}()

	var acquired bool
	err = checkConn.QueryRow(t.Context(), `SELECT pg_try_advisory_lock($1)`, testutil.DBLockKey).Scan(&acquired)
	require.NoError(t, err)
	assert.True(t, acquired, "advisory lock must be released by t.Cleanup when subtest exits")
}
