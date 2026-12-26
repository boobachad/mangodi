package ratelimit_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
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
	metrics  *telemetry.Metrics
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
		metrics:  telemetry.NewMetrics(),
	}
}

func assertNoGoroutineLeaks(t *testing.T) {
	t.Helper()
	if prof := pprof.Lookup("goroutineleak"); prof != nil {
		require.Equal(t, 0, prof.Count(), "expected zero leaked goroutines in runtime goroutineleak profile")
	}
}

func TestRateLimiter_SameMillisecondBurstAndPositiveTTL(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	logger := telemetry.NewLogger(io.Discard)
	limiter := ratelimit.NewLimiter(env.redis, ratelimit.Config{APIRPM: 5, LocationRPM: 60, SupportRPM: 30}, logger)

	actorID := uuid.New()
	const workers = 20
	start := make(chan struct{})
	errCh := make(chan error, workers)
	var allowed atomic.Int64
	var rejected atomic.Int64
	var badRetry atomic.Int64
	var wg sync.WaitGroup

	for range workers {
		wg.Go(func() {
			<-start
			res, err := limiter.Allow(t.Context(), actorID.String(), ratelimit.GroupAPI, 5)
			if err != nil {
				errCh <- err
				return
			}
			if res.Allowed {
				allowed.Add(1)
				return
			}
			rejected.Add(1)
			if res.RetryAfterSeconds < 1 {
				badRetry.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		require.NoError(t, err)
	}
	require.Equal(t, int64(5), allowed.Load(), "same-ms burst must allow exactly limit requests")
	require.Equal(t, int64(15), rejected.Load(), "remaining requests in burst must be rejected")
	require.Equal(t, int64(0), badRetry.Load(), "rejected requests must include RetryAfterSeconds >= 1")

	// Verify ZADD ran BEFORE EXPIRE so TTL > 0 (never -1).
	key := ratelimit.Key(actorID.String(), ratelimit.GroupAPI)
	ttl, err := env.redis.TTL(t.Context(), key).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, time.Duration(0), "rate-limit ZSET key must have positive TTL (never -1)")
}

func TestRateLimiter_HumaMiddleware_PerActorIsolationHeadersAndExemptions(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	logger := telemetry.NewLogger(io.Discard)
	srv := httpapi.NewServer(httpapi.Deps{
		Logger:  logger,
		Auth:    env.authSvc,
		Metrics: env.metrics,
	})

	limiter := ratelimit.NewLimiter(env.redis, ratelimit.Config{
		APIRPM:      2,
		LocationRPM: 3,
		SupportRPM:  1,
	}, logger)
	srv.API.UseMiddleware(limiter.HumaMiddleware(srv.API, env.authSvc))

	type okOut struct {
		Body struct {
			OK bool `json:"ok"`
		}
	}
	registerOK := func(id, method, path string) {
		huma.Register(srv.API, huma.Operation{
			OperationID: id,
			Method:      method,
			Path:        path,
		}, func(_ context.Context, _ *struct{}) (*okOut, error) {
			out := &okOut{}
			out.Body.OK = true
			return out, nil
		})
	}
	registerOK("test-orders", http.MethodGet, "/api/orders")
	registerOK("test-location", http.MethodPost, "/api/riders/{id}/location")
	registerOK("test-support", http.MethodPost, "/api/support/ask")
	registerOK("test-eval-actors", http.MethodPost, "/api/eval/actors")
	registerOK("test-webhook", http.MethodPost, "/api/payments/webhook")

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

	require.Equal(t, http.StatusOK, doReq(http.MethodGet, "/api/orders", tokenA).Code)
	rec2 := doReq(http.MethodGet, "/api/orders", tokenA)
	require.Equal(t, http.StatusOK, rec2.Code)
	require.Equal(t, "2", rec2.Header().Get("X-RateLimit-Limit"))
	require.Equal(t, "0", rec2.Header().Get("X-RateLimit-Remaining"))

	rec3 := doReq(http.MethodGet, "/api/orders", tokenA)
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

	require.Equal(t, http.StatusOK, doReq(http.MethodGet, "/api/orders", tokenB).Code)

	require.Equal(t, http.StatusOK, doReq(http.MethodPost, "/api/support/ask", tokenA).Code)
	require.Equal(t, http.StatusTooManyRequests, doReq(http.MethodPost, "/api/support/ask", tokenA).Code)

	locPath := "/api/riders/" + actorA.String() + "/location"
	require.Equal(t, http.StatusOK, doReq(http.MethodPost, locPath, tokenA).Code)
	require.Equal(t, http.StatusOK, doReq(http.MethodPost, locPath, tokenA).Code)
	require.Equal(t, http.StatusOK, doReq(http.MethodPost, locPath, tokenA).Code)
	require.Equal(t, http.StatusTooManyRequests, doReq(http.MethodPost, locPath, tokenA).Code)

	for range 5 {
		require.Equal(t, http.StatusOK, doReq(http.MethodPost, "/api/eval/actors", tokenA).Code)
		require.Equal(t, http.StatusOK, doReq(http.MethodPost, "/api/payments/webhook", tokenA).Code)
		require.Equal(t, http.StatusOK, doReq(http.MethodGet, "/healthz", tokenA).Code)
	}
}

func TestRateLimiter_FailOpenOnRedisError(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	badRedis := redis.NewClient(&redis.Options{
		Addr:        "127.0.0.1:1",
		DialTimeout: 50 * time.Millisecond,
		ReadTimeout: 50 * time.Millisecond,
		MaxRetries:  0,
	})
	defer func() { _ = badRedis.Close() }()

	logger := telemetry.NewLogger(io.Discard)
	authSvc, err := auth.NewService("ratelimit-failopen-secret-0123456789")
	require.NoError(t, err)

	srv := httpapi.NewServer(httpapi.Deps{
		Logger:  logger,
		Auth:    authSvc,
		Metrics: telemetry.NewMetrics(),
	})
	limiter := ratelimit.NewLimiter(badRedis, ratelimit.Config{APIRPM: 1}, logger)
	srv.API.UseMiddleware(limiter.HumaMiddleware(srv.API, authSvc))

	type okOut struct {
		Body struct {
			OK bool `json:"ok"`
		}
	}
	huma.Register(srv.API, huma.Operation{
		OperationID: "failopen-test",
		Method:      http.MethodGet,
		Path:        "/api/orders",
	}, func(_ context.Context, _ *struct{}) (*okOut, error) {
		out := &okOut{}
		out.Body.OK = true
		return out, nil
	})

	token, err := authSvc.IssueToken(uuid.New(), domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/orders", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	srv.Router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, "limiter must fail open when Redis is unreachable")
}

func TestRateLimiter_SlidingWindowRecoversWithoutSleep(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupTestEnv(t)

	limiter := ratelimit.NewLimiter(env.redis, ratelimit.Config{APIRPM: 2}, telemetry.NewLogger(io.Discard))
	actorID := uuid.New().String()

	res1, err := limiter.Allow(t.Context(), actorID, ratelimit.GroupAPI, 2)
	require.NoError(t, err)
	assert.True(t, res1.Allowed)
	assert.Equal(t, 1, res1.Remaining)

	res2, err := limiter.Allow(t.Context(), actorID, ratelimit.GroupAPI, 2)
	require.NoError(t, err)
	assert.True(t, res2.Allowed)
	assert.Equal(t, 0, res2.Remaining)

	res3, err := limiter.Allow(t.Context(), actorID, ratelimit.GroupAPI, 2)
	require.NoError(t, err)
	assert.False(t, res3.Allowed)
	assert.GreaterOrEqual(t, res3.RetryAfterSeconds, 1)

	// Backdate ZSET scores past the 60s window using Redis server time to avoid sleeping.
	key := fmt.Sprintf("rl:%s:%s", actorID, ratelimit.GroupAPI)
	srvNow, err := env.redis.Time(t.Context()).Result()
	require.NoError(t, err)
	members, err := env.redis.ZRange(t.Context(), key, 0, -1).Result()
	require.NoError(t, err)
	require.Len(t, members, 2)
	expiredScore := float64(srvNow.UnixMilli() - 61_000)
	for _, m := range members {
		require.NoError(t, env.redis.ZAdd(t.Context(), key, redis.Z{Score: expiredScore, Member: m}).Err())
	}

	res4, err := limiter.Allow(t.Context(), actorID, ratelimit.GroupAPI, 2)
	require.NoError(t, err)
	assert.True(t, res4.Allowed)
	assert.Equal(t, 1, res4.Remaining)
}
