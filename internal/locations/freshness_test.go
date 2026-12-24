package locations_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/locations"
	"github.com/boobachad/mangodi/internal/telemetry"
)

func TestGetRiderLocation_RejectsStaleRiderBeforePrune(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupLocationsTestEnv(t)

	ctx := t.Context()
	staleScore := float64(time.Now().Unix() - 120)
	pipe := env.redis.Pipeline()
	pipe.GeoAdd(ctx, domain.RedisKeyRidersGeo, &redis.GeoLocation{
		Name:      env.riderID.String(),
		Longitude: 77.5946,
		Latitude:  12.9716,
	})
	pipe.ZAdd(ctx, domain.RedisKeyRidersSeen, redis.Z{
		Score:  staleScore,
		Member: env.riderID.String(),
	})
	_, err := pipe.Exec(ctx)
	require.NoError(t, err)

	loc, err := env.svc.GetRiderLocation(ctx, env.riderID)
	require.ErrorIs(t, err, domain.ErrCodeNotFound)
	assert.Nil(t, loc)
	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestIngestLocation_RedisOutageReturns503ServiceUnavailable(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupLocationsTestEnv(t)

	deadRedis := redis.NewClient(&redis.Options{
		Addr:         "127.0.0.1:1",
		DialTimeout:  50 * time.Millisecond,
		ReadTimeout:  50 * time.Millisecond,
		WriteTimeout: 50 * time.Millisecond,
		MaxRetries:   0,
	})
	require.NoError(t, deadRedis.Close())

	authSvc, err := auth.NewService("test-locations-jwt-secret-32-bytes!!")
	require.NoError(t, err)
	logger := telemetry.NewLogger(&bytes.Buffer{})
	srv := httpapi.NewServer(httpapi.Deps{
		Logger:  logger,
		Auth:    authSvc,
		Metrics: telemetry.NewMetrics(),
	})

	deadSvc := locations.NewService(env.pools.API, deadRedis, env.pub, logger)
	locations.NewHandler(deadSvc, authSvc, logger).Register(srv.API)

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
		"/api/riders/"+env.riderID.String()+"/location",
		bytes.NewBufferString(`{"lat":12.9750,"lng":77.5980}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+env.riderTok)
	srv.Router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), `"SERVICE_UNAVAILABLE"`)
	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
