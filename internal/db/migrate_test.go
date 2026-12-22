package db_test

import (
	"context"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/testutil"
)

func TestMigrate_ConcurrentColdStartSerialized(t *testing.T) {
	ctx := t.Context()
	baseURL := testutil.DBURL()

	tempDBName := "tomato_migrate_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	adminConn, err := pgx.Connect(ctx, baseURL)
	require.NoError(t, err)
	defer func() {
		cleanupCtx := context.WithoutCancel(ctx)
		_, _ = adminConn.Exec(cleanupCtx, "DROP DATABASE IF EXISTS "+pgx.Identifier{tempDBName}.Sanitize()+" WITH (FORCE)")
		_ = adminConn.Close(cleanupCtx)
	}()

	_, err = adminConn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{tempDBName}.Sanitize())
	require.NoError(t, err)

	tempURL := replaceDBName(t, baseURL, tempDBName)
	migrationsDir := db.FindMigrationsDir()

	const workers = 8
	poolsList := make([]*db.Pools, workers)
	for i := range workers {
		p, openErr := db.NewPools(ctx, tempURL)
		require.NoError(t, openErr)
		poolsList[i] = p
		defer p.Close()
	}

	start := make(chan struct{})
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(p *db.Pools) {
			defer wg.Done()
			<-start
			if migErr := db.Migrate(ctx, p, migrationsDir); migErr != nil {
				errCh <- migErr
			}
		}(poolsList[i])
	}
	close(start)
	wg.Wait()
	close(errCh)

	var errs []error
	for migErr := range errCh {
		errs = append(errs, migErr)
	}
	assert.Empty(t, errs, "concurrent cold-start Migrate calls must not fail")

	var tableCount int
	err = poolsList[0].API.QueryRow(ctx, `
		SELECT count(*) FROM information_schema.tables
		WHERE table_schema = 'public' AND table_name IN ('orders', 'river_job')
	`).Scan(&tableCount)
	require.NoError(t, err)
	assert.Equal(t, 2, tableCount)
}

func replaceDBName(t *testing.T, rawURL, newDB string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	require.NoError(t, err)
	u.Path = "/" + newDB
	return u.String()
}

func TestMigrateRestoresStatementTimeout(t *testing.T) {
	ctx := t.Context()
	dbURL := testutil.DBURL()
	testutil.AcquireDBLock(t, dbURL)

	pools, err := db.NewPools(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pools.Close)

	// Use a 1-connection pool for API so SHOW statement_timeout inspects the exact connection db.Migrate used.
	cfg, err := pgxpool.ParseConfig(dbURL)
	require.NoError(t, err)
	cfg.MaxConns = 1
	oneConnPool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(oneConnPool.Close)

	var beforeTimeout string
	require.NoError(t, oneConnPool.QueryRow(ctx, `SHOW statement_timeout`).Scan(&beforeTimeout))

	testPools := &db.Pools{API: oneConnPool, River: pools.River}
	require.NoError(t, db.Migrate(ctx, testPools, db.FindMigrationsDir()))

	var afterTimeout string
	require.NoError(t, oneConnPool.QueryRow(ctx, `SHOW statement_timeout`).Scan(&afterTimeout))
	assert.NotEqual(t, "1min", afterTimeout, "migration 60s statement_timeout must not leak into pooled conn")
	assert.NotEqual(t, "60s", afterTimeout, "migration 60s statement_timeout must not leak into pooled conn")
	assert.Equal(t, beforeTimeout, afterTimeout)
}
