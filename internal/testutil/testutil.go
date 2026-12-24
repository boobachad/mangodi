package testutil

import (
	"context"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/db"
)

const (
	DefaultTestRedisURL       = "redis://127.0.0.1:6379/0"
	DBLockKey           int64 = 88421001
)

func DBURL() string {
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword("tomato", "tomato_dev_password"),
		Host:     "127.0.0.1:5432",
		Path:     "/tomato",
		RawQuery: "sslmode=disable",
	}
	return u.String()
}

func RedisURL() string {
	if v := os.Getenv("REDIS_URL"); v != "" {
		return v
	}
	return DefaultTestRedisURL
}

// AcquireDBLock holds the shared session advisory lock and registers t.Cleanup
// immediately so the lock releases last in LIFO teardown order.
func AcquireDBLock(t *testing.T, dbURL string) *pgx.Conn {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	conn, err := pgx.Connect(ctx, dbURL)
	require.NoError(t, err)

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, DBLockKey); err != nil {
		_ = conn.Close(ctx)
		require.NoError(t, err)
	}

	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		_ = conn.Close(closeCtx)
	})
	return conn
}

func ResetDB(t *testing.T, ctx context.Context, pools *db.Pools) {
	t.Helper()
	_, err := pools.API.Exec(ctx, `
		TRUNCATE dispatch_offers, order_events, payment_events, idempotency_keys, orders, riders, restaurants, users RESTART IDENTITY CASCADE;
	`)
	require.NoError(t, err)

	var hasRiver bool
	err = pools.API.QueryRow(ctx, `SELECT to_regclass('public.river_job') IS NOT NULL`).Scan(&hasRiver)
	require.NoError(t, err)
	if hasRiver {
		_, err = pools.API.Exec(ctx, `TRUNCATE river_job RESTART IDENTITY CASCADE`)
		require.NoError(t, err)
	}
}

func ResetRedis(t *testing.T, ctx context.Context, rdb *redis.Client) {
	t.Helper()
	require.NoError(t, rdb.FlushDB(ctx).Err())
}
