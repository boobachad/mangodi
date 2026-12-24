package locations_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"sync"
	"testing"
	"time"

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
	"github.com/boobachad/mangodi/internal/locations"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
)

type spyPublisher struct {
	mu     sync.Mutex
	events []domain.TrackEvent
}

func (s *spyPublisher) PublishTrackEvent(_ context.Context, ev domain.TrackEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
	return nil
}

func (s *spyPublisher) snapshot() []domain.TrackEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]domain.TrackEvent, len(s.events))
	copy(cp, s.events)
	return cp
}

type locTestEnv struct {
	pools    *db.Pools
	lockConn *pgx.Conn
	redis    *redis.Client
	srv      *httpapi.Server
	svc      *locations.Service
	pub      *spyPublisher
	riderID  uuid.UUID
	riderTok string
	orderID  uuid.UUID
}

func setupLocationsTestEnv(t *testing.T) *locTestEnv {
	t.Helper()

	dbURL := testutil.DBURL()
	redisURL := testutil.RedisURL()

	ctx := t.Context()
	lockConn := testutil.AcquireDBLock(t, dbURL)

	pools, err := db.NewPools(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pools.Close)

	redisClient, err := db.NewRedisClient(redisURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = redisClient.Close() })

	require.NoError(t, db.Migrate(ctx, pools, db.FindMigrationsDir()))
	_, err = pools.API.Exec(ctx, `
		TRUNCATE dispatch_offers, order_events, payment_events, idempotency_keys, orders, riders, restaurants, users RESTART IDENTITY CASCADE;
	`)
	require.NoError(t, err)
	require.NoError(t, redisClient.FlushDB(ctx).Err())

	authSvc, err := auth.NewService("test-locations-jwt-secret-32-bytes!!")
	require.NoError(t, err)
	logger := telemetry.NewLogger(&bytes.Buffer{})
	srv := httpapi.NewServer(httpapi.Deps{
		Logger:  logger,
		Auth:    authSvc,
		Metrics: telemetry.NewMetrics(),
	})

	pub := &spyPublisher{}
	svc := locations.NewService(pools.API, redisClient, pub, logger)
	h := locations.NewHandler(svc, authSvc, logger)
	h.Register(srv.API)

	custID := uuid.New()
	restID := uuid.New()
	riderID := uuid.New()
	orderID := uuid.New()

	_, err = pools.API.Exec(ctx, `
		INSERT INTO users (id, role, name) VALUES
		($1, 'customer', 'c1'),
		($2, 'restaurant', 'r1'),
		($3, 'rider', 'ri1')
	`, custID, restID, riderID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `INSERT INTO restaurants (id, lat, lng, avg_prep_seconds) VALUES ($1, 12.9716, 77.5946, 600)`, restID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `INSERT INTO riders (id, capacity, active_orders) VALUES ($1, 2, 1)`, riderID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `
		INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, ready_at)
		VALUES ($1, $2, $3, $4, 'PICKED_UP', 'PAID', 20000, '[]'::jsonb, 12.9900, 77.6100, 3, clock_timestamp())
	`, orderID, custID, restID, riderID)
	require.NoError(t, err)

	tok, err := authSvc.IssueToken(riderID, domain.RoleRider, time.Hour)
	require.NoError(t, err)

	return &locTestEnv{
		pools:    pools,
		lockConn: lockConn,
		redis:    redisClient,
		srv:      srv,
		svc:      svc,
		pub:      pub,
		riderID:  riderID,
		riderTok: tok,
		orderID:  orderID,
	}
}

func (e *locTestEnv) postLoc(t *testing.T, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/riders/"+e.riderID.String()+"/location", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+e.riderTok)
	e.srv.Router.ServeHTTP(rec, req)
	return rec
}

func TestFlexibleTimestampOutOfOrderDropAndLocationTick(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupLocationsTestEnv(t)

	rec1 := env.postLoc(t, `{"lat":12.9750,"lng":77.5980,"timestamp":1766500000}`)
	require.Equal(t, http.StatusOK, rec1.Code, rec1.Body.String())

	rec2 := env.postLoc(t, `{"lat":12.9780,"lng":77.6010,"timestamp":1766500005000}`)
	require.Equal(t, http.StatusOK, rec2.Code, rec2.Body.String())

	recOld := env.postLoc(t, `{"lat":12.9000,"lng":77.5000,"timestamp":1766500001000}`)
	require.Equal(t, http.StatusOK, recOld.Code, recOld.Body.String())
	var oldResp struct {
		Accepted bool `json:"accepted"`
	}
	require.NoError(t, json.Unmarshal(recOld.Body.Bytes(), &oldResp))
	assert.False(t, oldResp.Accepted)

	rfcTS := time.UnixMilli(1766500010000).UTC().Format(time.RFC3339)
	rec3 := env.postLoc(t, fmt.Sprintf(`{"lat":12.9800,"lng":77.6030,"timestamp":%q}`, rfcTS))
	require.Equal(t, http.StatusOK, rec3.Code, rec3.Body.String())

	// Assert Redis persisted geo & client_ts.
	loc, err := env.svc.GetRiderLocation(t.Context(), env.riderID)
	require.NoError(t, err)
	assert.InDelta(t, 12.9800, loc.Lat, 0.001)
	assert.InDelta(t, 77.6030, loc.Lng, 0.001)

	clientTS, err := env.redis.HGet(t.Context(), domain.RedisKeyRidersClientTS, env.riderID.String()).Result()
	require.NoError(t, err)
	assert.Equal(t, "1766500010000", clientTS)

	// Assert 3 location_tick events were published (not 4, since out-of-order dropped).
	events := env.pub.snapshot()
	require.Len(t, events, 3)
	for _, ev := range events {
		assert.Equal(t, domain.TrackEventKindLocationTick, ev.Kind)
		assert.Equal(t, env.orderID, ev.OrderID)
		assert.Equal(t, domain.OrderStatusPickedUp, ev.Status)
		assert.NotNil(t, ev.RiderLocation)
		assert.Positive(t, ev.ETASeconds)
	}

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestChunkedStalePruneRemovesSeenGeoAndClientTS(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupLocationsTestEnv(t)

	ctx := t.Context()
	// Seed 520 stale riders (> 500 chunk size) backdated > 60s ago + 1 fresh rider.
	staleTime := float64(time.Now().Unix() - 120)
	pipe := env.redis.Pipeline()
	for range 520 {
		id := uuid.NewString()
		pipe.GeoAdd(ctx, domain.RedisKeyRidersGeo, &redis.GeoLocation{
			Name:      id,
			Longitude: 77.5946,
			Latitude:  12.9716,
		})
		pipe.ZAdd(ctx, domain.RedisKeyRidersSeen, redis.Z{Score: staleTime, Member: id})
		pipe.HSet(ctx, domain.RedisKeyRidersClientTS, id, 1766500000000)
	}
	_, err := pipe.Exec(ctx)
	require.NoError(t, err)

	// Add 1 fresh online rider via HTTP.
	rec := env.postLoc(t, `{"lat":12.9716,"lng":77.5946}`)
	require.Equal(t, http.StatusOK, rec.Code)

	// FindNearbyOnline must prune all 520 stale riders in chunks and return only the 1 fresh rider.
	nearby, err := env.svc.FindNearbyOnline(ctx, 12.9716, 77.5946, 5.0)
	require.NoError(t, err)
	require.Len(t, nearby, 1)
	assert.Equal(t, env.riderID, nearby[0].RiderID)

	// Verify stale riders were removed from riders:seen, riders:geo, AND riders:client_ts.
	seenCount, err := env.redis.ZCard(ctx, domain.RedisKeyRidersSeen).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), seenCount)

	geoCount, err := env.redis.ZCard(ctx, domain.RedisKeyRidersGeo).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), geoCount)

	clientTSCount, err := env.redis.HLen(ctx, domain.RedisKeyRidersClientTS).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), clientTSCount)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func assertLocErrCode(t *testing.T, body []byte, wantCode domain.ErrorCode) {
	t.Helper()
	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(body, &env), "response body must be JSON error envelope: %s", string(body))
	assert.Equal(t, string(wantCode), env.Error.Code)
}

func TestRejectsTrailingJSONInLocationPayload(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupLocationsTestEnv(t)

	rec := env.postLoc(t, `{"lat":12.9716,"lng":77.5946} {"extra":true}`)
	assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	assertLocErrCode(t, rec.Body.Bytes(), domain.ErrCodeBadRequest)

	riderKey := env.riderID.String()
	_, seenErr := env.redis.ZScore(t.Context(), domain.RedisKeyRidersSeen, riderKey).Result()
	require.ErrorIs(t, seenErr, redis.Nil)
	_, geoErr := env.redis.ZScore(t.Context(), domain.RedisKeyRidersGeo, riderKey).Result()
	require.ErrorIs(t, geoErr, redis.Nil)
	exists, tsErr := env.redis.HExists(t.Context(), domain.RedisKeyRidersClientTS, riderKey).Result()
	require.NoError(t, tsErr)
	assert.False(t, exists)
}
