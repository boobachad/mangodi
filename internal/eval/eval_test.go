package eval_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/eval"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/jobs"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
)

func TestEvalActorsPrecisionSeedingAndMetrics(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	ctx := t.Context()
	dbURL := testutil.DBURL()
	redisURL := testutil.RedisURL()
	testutil.AcquireDBLock(t, dbURL)

	pools, err := db.NewPools(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pools.Close)

	redisClient, err := db.NewRedisClient(redisURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = redisClient.Close() })

	require.NoError(t, db.Migrate(ctx, pools, db.FindMigrationsDir()))
	// Run Migrate a second time to verify idempotency.
	require.NoError(t, db.Migrate(ctx, pools, db.FindMigrationsDir()))

	_, err = pools.API.Exec(ctx, `TRUNCATE dispatch_offers, order_events, payment_events, idempotency_keys, orders, riders, restaurants, users RESTART IDENTITY CASCADE`)
	require.NoError(t, err)
	require.NoError(t, redisClient.FlushDB(ctx).Err())

	authSvc, err := auth.NewService("dev_local_jwt_secret_change_me_32b")
	require.NoError(t, err)
	metrics := telemetry.NewMetrics()
	metrics.OffersCreated.Add(3)
	logger := telemetry.NewLogger(&bytes.Buffer{})

	srv := httpapi.NewServer(httpapi.Deps{
		Logger:  logger,
		Auth:    authSvc,
		Metrics: metrics,
	})
	evalHandler := eval.NewHandler(pools.API, redisClient, authSvc, metrics, logger)
	evalHandler.Register(srv.API)

	near := domain.Coords{Lat: 12.9716, Lng: 77.5946}
	body := `{"riders":3,"restaurants":3,"customers":0,"near":{"lat":12.9716,"lng":77.5946}}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/eval/actors", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	srv.Router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))

	// Verify 0-count customers serializes as [] (never null).
	assert.Contains(t, rec.Body.String(), `"customers":[]`)

	var resp struct {
		Riders      []eval.SeededRider `json:"riders"`
		Restaurants []eval.SeededActor `json:"restaurants"`
		Customers   []eval.SeededActor `json:"customers"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Len(t, resp.Riders, 3)
	require.Len(t, resp.Restaurants, 3)
	require.Empty(t, resp.Customers)

	// Verify restaurants[0] is at exact near (0 jitter), and restaurants[1..2] <= 300m.
	for i, r := range resp.Restaurants {
		var lat, lng float64
		err := pools.API.QueryRow(ctx, `SELECT lat, lng FROM restaurants WHERE id = $1`, r.ID).Scan(&lat, &lng)
		require.NoError(t, err)
		if i == 0 {
			assert.Zero(t, lat-near.Lat)
			assert.Zero(t, lng-near.Lng)
		} else {
			distM := domain.HaversineKM(near, domain.Coords{Lat: lat, Lng: lng}) * 1000.0
			assert.LessOrEqual(t, distM, 300.0)
		}
		claims, err := authSvc.VerifyToken(r.Token)
		require.NoError(t, err)
		assert.Equal(t, domain.RoleRestaurant, claims.Role)
		assert.Equal(t, r.ID, claims.ActorID)
	}

	// Verify riders persisted with default capacity=2 and seeded in Redis GEO & riders:seen within 1.5km.
	for _, r := range resp.Riders {
		assert.Equal(t, 2, r.Capacity)
		var capDB, activeDB int
		err := pools.API.QueryRow(ctx, `SELECT capacity, active_orders FROM riders WHERE id = $1`, r.ID).Scan(&capDB, &activeDB)
		require.NoError(t, err)
		assert.Equal(t, 2, capDB)
		assert.Equal(t, 0, activeDB)

		pos, err := redisClient.GeoPos(ctx, domain.RedisKeyRidersGeo, r.ID.String()).Result()
		require.NoError(t, err)
		require.Len(t, pos, 1)
		require.NotNil(t, pos[0])
		distM := domain.HaversineKM(near, domain.Coords{Lat: pos[0].Latitude, Lng: pos[0].Longitude}) * 1000.0
		assert.LessOrEqual(t, distM, 1500.0)

		seenScore, err := redisClient.ZScore(ctx, domain.RedisKeyRidersSeen, r.ID.String()).Result()
		require.NoError(t, err)
		assert.Positive(t, seenScore)
	}

	// Verify excessive actor counts are rejected with 422 VALIDATION_ERROR.
	recBad := httptest.NewRecorder()
	reqBad := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/eval/actors", bytes.NewBufferString(`{"riders":501,"restaurants":0,"customers":0,"near":{"lat":12.9716,"lng":77.5946}}`))
	reqBad.Header.Set("Content-Type", "application/json")
	srv.Router.ServeHTTP(recBad, reqBad)
	assert.Equal(t, http.StatusUnprocessableEntity, recBad.Code)
	assert.Contains(t, recBad.Body.String(), `"VALIDATION_ERROR"`)

	// Verify GET /api/eval/metrics.
	recM := httptest.NewRecorder()
	reqM := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/eval/metrics", nil)
	srv.Router.ServeHTTP(recM, reqM)
	require.Equal(t, http.StatusOK, recM.Code)
	var snap telemetry.MetricsSnapshot
	require.NoError(t, json.Unmarshal(recM.Body.Bytes(), &snap))
	assert.Equal(t, int64(3), snap.OffersCreated)
	assert.Positive(t, snap.Goroutines)
	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestCleanupOldDataWorkerPrunesExpiredKeysAndClosedOrders(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	ctx := t.Context()
	dbURL := testutil.DBURL()
	testutil.AcquireDBLock(t, dbURL)

	pools, err := db.NewPools(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pools.Close)

	require.NoError(t, db.Migrate(ctx, pools, db.FindMigrationsDir()))
	_, err = pools.API.Exec(ctx, `TRUNCATE dispatch_offers, order_events, payment_events, idempotency_keys, orders, riders, restaurants, users, river_job RESTART IDENTITY CASCADE`)
	require.NoError(t, err)

	custID := uuid.New()
	restID := uuid.New()
	riderID := uuid.New()
	oldOrderID := uuid.New()
	freshOrderID := uuid.New()

	_, err = pools.API.Exec(ctx, `INSERT INTO users (id, role, name) VALUES ($1, 'customer', 'c1'), ($2, 'restaurant', 'r1'), ($3, 'rider', 'd1')`, custID, restID, riderID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `INSERT INTO restaurants (id, lat, lng) VALUES ($1, 12.9716, 77.5946)`, restID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `INSERT INTO riders (id, capacity, active_orders) VALUES ($1, 2, 0)`, riderID)
	require.NoError(t, err)

	_, err = pools.API.Exec(ctx, `
		INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, dropoff_lat, dropoff_lng, ready_at, updated_at)
		VALUES
			($1, $2, $3, $5, 'DELIVERED', 'PAID', 25000, 12.98, 77.60, clock_timestamp() - INTERVAL '8 days', clock_timestamp() - INTERVAL '8 days'),
			($4, $2, $3, $5, 'DELIVERED', 'PAID', 25000, 12.98, 77.60, clock_timestamp(), clock_timestamp())
	`, oldOrderID, custID, restID, freshOrderID, riderID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `INSERT INTO order_events (order_id, order_seq, event_type) VALUES ($1, 1, 'ORDER_PLACED'), ($2, 1, 'ORDER_PLACED')`, oldOrderID, freshOrderID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `INSERT INTO payment_events (event_id, order_id, event_type, amount_scaled) VALUES ('evt_old', $1, 'payment.succeeded', 25000)`, oldOrderID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, expires_at, created_at) VALUES ($1, $2, $3, 1, 'EXPIRED', clock_timestamp() - INTERVAL '8 days', clock_timestamp() - INTERVAL '8 days' - INTERVAL '30 seconds')`, uuid.New(), oldOrderID, riderID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `
		INSERT INTO idempotency_keys (actor_id, key, request_hash, status_code, response_body, created_at)
		VALUES
			($1, 'old-key', 'h1', 201, '{}'::jsonb, clock_timestamp() - INTERVAL '8 days'),
			($1, 'fresh-key', 'h2', 201, '{}'::jsonb, clock_timestamp())
	`, custID)
	require.NoError(t, err)

	logger := telemetry.NewLogger(&bytes.Buffer{})
	workers := river.NewWorkers()
	river.AddWorker(workers, db.NewCleanupOldDataWorker(pools.River, logger))

	riverClient, err := river.NewClient(riverpgxv5.New(pools.River), &river.Config{
		Logger:  logger,
		Workers: workers,
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: 2},
		},
	})
	require.NoError(t, err)
	require.NoError(t, riverClient.Start(ctx))
	stopped := false
	t.Cleanup(func() {
		if !stopped {
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = riverClient.Stop(stopCtx)
		}
	})

	inserted, err := riverClient.Insert(ctx, jobs.CleanupOldDataArgs{}, nil)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var state string
		scanErr := pools.River.QueryRow(ctx, `SELECT state::text FROM river_job WHERE id = $1`, inserted.Job.ID).Scan(&state)
		return scanErr == nil && state == "completed"
	}, 5*time.Second, 50*time.Millisecond)

	require.NoError(t, riverClient.Stop(ctx))
	stopped = true

	var remainingKeys, remainingOrders int
	require.NoError(t, pools.API.QueryRow(ctx, `SELECT count(*) FROM idempotency_keys WHERE actor_id = $1`, custID).Scan(&remainingKeys))
	require.NoError(t, pools.API.QueryRow(ctx, `SELECT count(*) FROM orders`).Scan(&remainingOrders))
	assert.Equal(t, 1, remainingKeys)
	assert.Equal(t, 1, remainingOrders)

	var oldOrderEvents, oldPaymentEvents, oldDispatchOffers, freshOrderEvents int
	require.NoError(t, pools.API.QueryRow(ctx, `SELECT count(*) FROM order_events WHERE order_id = $1`, oldOrderID).Scan(&oldOrderEvents))
	require.NoError(t, pools.API.QueryRow(ctx, `SELECT count(*) FROM payment_events WHERE order_id = $1`, oldOrderID).Scan(&oldPaymentEvents))
	require.NoError(t, pools.API.QueryRow(ctx, `SELECT count(*) FROM dispatch_offers WHERE order_id = $1`, oldOrderID).Scan(&oldDispatchOffers))
	require.NoError(t, pools.API.QueryRow(ctx, `SELECT count(*) FROM order_events WHERE order_id = $1`, freshOrderID).Scan(&freshOrderEvents))
	assert.Equal(t, 0, oldOrderEvents)
	assert.Equal(t, 0, oldPaymentEvents)
	assert.Equal(t, 0, oldDispatchOffers)
	assert.Equal(t, 1, freshOrderEvents)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
