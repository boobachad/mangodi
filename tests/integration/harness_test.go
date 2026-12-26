package integration_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/eval"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
)

const (
	testJWTSecret = "integration-test-jwt-secret-0123456789"
)

type stackOpts struct {
	originVerifySecret string
	rateLimitAPIRPM    int
	startRiver         bool
}

type integrationStack struct {
	pools       *db.Pools
	redis       *redis.Client
	lockConn    *pgx.Conn
	authSvc     *auth.Service
	metrics     *telemetry.Metrics
	httpSrv     *httptest.Server
	client      *http.Client
	shutdownCtx context.Context
	cancelApp   context.CancelFunc
	closed      bool
}

func startStack(t *testing.T, opts stackOpts) *integrationStack {
	t.Helper()

	dbURL := testutil.DBURL()
	redisURL := testutil.RedisURL()
	if opts.rateLimitAPIRPM <= 0 {
		opts.rateLimitAPIRPM = 600
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	lockConn := testutil.AcquireDBLock(t, dbURL)

	s := &integrationStack{lockConn: lockConn}
	t.Cleanup(func() { s.close(t) })

	pools, err := db.NewPools(ctx, dbURL)
	require.NoError(t, err)
	s.pools = pools
	require.NoError(t, db.Migrate(ctx, pools, db.FindMigrationsDir()))

	redisClient, err := db.NewRedisClient(redisURL)
	require.NoError(t, err)
	s.redis = redisClient
	require.NoError(t, redisClient.Ping(ctx).Err())

	resetRealState(t, ctx, pools, redisClient)

	authSvc, err := auth.NewService(testJWTSecret)
	require.NoError(t, err)

	logger := telemetry.NewLogger(&bytes.Buffer{})
	metrics := telemetry.NewMetrics()
	shutdownCtx, cancelApp := context.WithCancel(context.Background())
	s.shutdownCtx = shutdownCtx
	s.cancelApp = cancelApp

	srv := httpapi.NewServer(httpapi.Deps{
		Logger:             logger,
		Auth:               authSvc,
		Metrics:            metrics,
		OriginVerifySecret: opts.originVerifySecret,
		HealthCheck: func(hctx context.Context) error {
			if err := pools.Ping(hctx); err != nil {
				return err
			}
			return redisClient.Ping(hctx).Err()
		},
	})

	eval.NewHandler(pools.API, redisClient, authSvc, metrics, logger).Register(srv.API)

	httpSrv := httptest.NewUnstartedServer(srv.Router)
	httpSrv.Config.WriteTimeout = 0
	httpSrv.Start()

	s.authSvc = authSvc
	s.metrics = metrics
	s.httpSrv = httpSrv
	s.client = &http.Client{Timeout: 15 * time.Second}
	return s
}

func (s *integrationStack) close(t *testing.T) {
	t.Helper()
	if s.closed {
		return
	}
	s.closed = true

	// Cancel shutdownCtx first to unblock SSE/PubSub, then close HTTP, stop River, and release storage.
	if s.cancelApp != nil {
		s.cancelApp()
	}
	if s.client != nil {
		s.client.CloseIdleConnections()
	}
	if s.httpSrv != nil {
		s.httpSrv.Close()
	}
	if s.redis != nil {
		_ = s.redis.Close()
	}
	if s.pools != nil {
		s.pools.Close()
	}
	if s.lockConn != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.lockConn.Close(closeCtx)
	}
}

func (s *integrationStack) closeAndAssertNoLeaks(t *testing.T) {
	t.Helper()
	s.close(t)
	require.Equal(t, int64(0), s.metrics.ActiveSSEStreams.Load(), "active_sse_streams must be 0 after drain")
	require.Eventually(t, func() bool {
		return pprof.Lookup("goroutineleak").Count() == 0
	}, 2*time.Second, 25*time.Millisecond, "Go 1.27 goroutineleak profile must report 0 leaked goroutines")
	goleak.VerifyNone(t)
}

func resetRealState(t *testing.T, ctx context.Context, pools *db.Pools, redisClient *redis.Client) {
	t.Helper()
	_, err := pools.API.Exec(ctx, `
		TRUNCATE TABLE dispatch_offers, order_events, payment_events, idempotency_keys, orders, riders, restaurants, users
		RESTART IDENTITY CASCADE;
		DO $$
		BEGIN
			IF to_regclass('public.river_job') IS NOT NULL THEN
				TRUNCATE TABLE river_job RESTART IDENTITY CASCADE;
			END IF;
		END $$;
	`)
	require.NoError(t, err)
	require.NoError(t, redisClient.FlushDB(ctx).Err())
}
