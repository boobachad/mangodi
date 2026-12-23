package ratelimit_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"strconv"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/ratelimit"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
)

type testEnv struct {
	lockConn *pgx.Conn
	redis    *redis.Client
	authSvc  *auth.Service
}

func setupTestEnv(t *testing.T) *testEnv {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	lockConn := testutil.AcquireDBLock(t, testutil.DBURL())

	rdb, err := db.NewRedisClient(testutil.RedisURL())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rdb.Close() })
	require.NoError(t, rdb.Ping(ctx).Err())
	require.NoError(t, rdb.FlushDB(ctx).Err())

	authSvc, err := auth.NewService("ratelimit-test-secret-0123456789abcdef")
	require.NoError(t, err)

	return &testEnv{
		lockConn: lockConn,
		redis:    rdb,
		authSvc:  authSvc,
	}
}

func assertNoGoroutineLeaks(t *testing.T) {
	t.Helper()
	if prof := pprof.Lookup("goroutineleak"); prof != nil {
		require.Equal(t, 0, prof.Count(), "expected zero leaked goroutines in runtime goroutineleak profile")
	}
}

func TestRateLimiter_HumaMiddleware_PerActorIsolationHeadersAndExemptions(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	logger := telemetry.NewLogger(io.Discard)
	srv := httpapi.NewServer(httpapi.Deps{
		Logger: logger,
		Auth:   env.authSvc,
	})

	limiter := ratelimit.NewLimiter(env.redis, ratelimit.Config{APIRPM: 2}, logger)
	srv.API.UseMiddleware(limiter.HumaMiddleware(srv.API, env.authSvc))

	type okOut struct {
		Body struct {
			OK bool `json:"ok"`
		}
	}
	huma.Register(srv.API, huma.Operation{
		OperationID: "test-ping",
		Method:      http.MethodGet,
		Path:        "/api/ping",
	}, func(_ context.Context, _ *struct{}) (*okOut, error) {
		out := &okOut{}
		out.Body.OK = true
		return out, nil
	})

	actorA := uuid.New()
	actorB := uuid.New()
	tokenA, err := env.authSvc.IssueToken(actorA, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)
	tokenB, err := env.authSvc.IssueToken(actorB, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	doReq := func(method, path, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), method, path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		srv.Router.ServeHTTP(rec, req)
		return rec
	}

	require.Equal(t, http.StatusOK, doReq(http.MethodGet, "/api/ping", tokenA).Code)
	rec2 := doReq(http.MethodGet, "/api/ping", tokenA)
	require.Equal(t, http.StatusOK, rec2.Code)
	require.Equal(t, "2", rec2.Header().Get("X-RateLimit-Limit"))
	require.Equal(t, "0", rec2.Header().Get("X-RateLimit-Remaining"))

	rec3 := doReq(http.MethodGet, "/api/ping", tokenA)
	require.Equal(t, http.StatusTooManyRequests, rec3.Code)
	retryAfter, convErr := strconv.Atoi(rec3.Header().Get("Retry-After"))
	require.NoError(t, convErr)
	require.GreaterOrEqual(t, retryAfter, 1)
	require.Equal(t, "2", rec3.Header().Get("X-RateLimit-Limit"))
	require.Equal(t, "0", rec3.Header().Get("X-RateLimit-Remaining"))
	require.NotEmpty(t, rec3.Header().Get("X-RateLimit-Reset"))

	var errBody struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(rec3.Body.Bytes(), &errBody))
	require.Equal(t, string(domain.ErrCodeRateLimited), errBody.Error.Code)

	require.Equal(t, http.StatusOK, doReq(http.MethodGet, "/api/ping", tokenB).Code)

	for range 5 {
		require.Equal(t, http.StatusOK, doReq(http.MethodGet, "/healthz", tokenA).Code)
	}
}
