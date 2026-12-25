package dispatch_test

import (
	"context"
	"io"
	"runtime/pprof"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/dispatch"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/locations"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
)

type recordingPublisher struct {
	mu     sync.Mutex
	events []domain.TrackEvent
}

func (p *recordingPublisher) PublishTrackEvent(_ context.Context, ev domain.TrackEvent) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, ev)
	return nil
}

func (p *recordingPublisher) list() []domain.TrackEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]domain.TrackEvent, len(p.events))
	copy(out, p.events)
	return out
}

type testEnv struct {
	lockConn    *pgx.Conn
	pools       *db.Pools
	redis       *redis.Client
	riverClient *river.Client[pgx.Tx]
	authSvc     *auth.Service
	metrics     *telemetry.Metrics
	locator     *locations.Service
	pub         *recordingPublisher
	srv         *httpapi.Server
	dispatchW   *dispatch.DispatchOrderWorker
	timeoutW    *dispatch.OfferTimeoutWorker
	sweepW      *dispatch.SweepStaleOffersWorker
}

func setupTestEnv(t *testing.T) *testEnv {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	dbURL := testutil.DBURL()
	redisURL := testutil.RedisURL()

	lockConn := testutil.AcquireDBLock(t, dbURL)

	pools, err := db.NewPools(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pools.Close)
	require.NoError(t, db.Migrate(ctx, pools, db.FindMigrationsDir()))

	_, err = pools.API.Exec(ctx, `
		TRUNCATE TABLE dispatch_offers, payment_events, idempotency_keys, order_events, orders, riders, restaurants, users CASCADE;
		DELETE FROM river_job;
	`)
	require.NoError(t, err)

	rdb, err := db.NewRedisClient(redisURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rdb.Close() })
	require.NoError(t, rdb.Ping(ctx).Err())
	require.NoError(t, rdb.FlushDB(ctx).Err())

	authSvc, err := auth.NewService("dispatch-test-secret-0123456789abcdef")
	require.NoError(t, err)

	logger := telemetry.NewLogger(io.Discard)
	metrics := telemetry.NewMetrics()
	pub := &recordingPublisher{}
	locator := locations.NewService(pools.API, rdb, pub, logger)

	dispatchW := dispatch.NewDispatchOrderWorker(pools.River, rdb, locator, metrics, logger)
	freedW := dispatch.NewDispatchFreedSlotWorker(pools.River, rdb, locator, metrics, logger)
	timeoutW := dispatch.NewOfferTimeoutWorker(pools.River, rdb, metrics, logger)
	sweepW := dispatch.NewSweepStaleOffersWorker(pools.River, rdb, metrics, logger)

	workers := river.NewWorkers()
	river.AddWorker(workers, dispatchW)
	river.AddWorker(workers, freedW)
	river.AddWorker(workers, timeoutW)
	river.AddWorker(workers, sweepW)

	riverClient, err := river.NewClient(riverpgxv5.New(pools.River), &river.Config{
		Logger:  logger,
		Workers: workers,
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: 4},
		},
	})
	require.NoError(t, err)
	dispatchW.SetRiverClient(riverClient)
	freedW.SetRiverClient(riverClient)
	timeoutW.SetRiverClient(riverClient)
	sweepW.SetRiverClient(riverClient)

	srv := httpapi.NewServer(httpapi.Deps{
		Logger:  logger,
		Auth:    authSvc,
		Metrics: metrics,
	})
	handler := dispatch.NewHandler(pools.API, rdb, authSvc, locator, pub, metrics, logger)
	handler.SetRiverClient(riverClient)
	handler.Register(srv.API)

	return &testEnv{
		lockConn:    lockConn,
		pools:       pools,
		redis:       rdb,
		riverClient: riverClient,
		authSvc:     authSvc,
		metrics:     metrics,
		locator:     locator,
		pub:         pub,
		srv:         srv,
		dispatchW:   dispatchW,
		timeoutW:    timeoutW,
		sweepW:      sweepW,
	}
}

func assertNoGoroutineLeaks(t *testing.T) {
	t.Helper()
	if prof := pprof.Lookup("goroutineleak"); prof != nil {
		require.Equal(t, 0, prof.Count(), "expected zero leaked goroutines in runtime goroutineleak profile")
	}
}

func seedUser(t *testing.T, env *testEnv, role domain.Role, name string) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := env.pools.API.Exec(context.Background(),
		"INSERT INTO users (id, role, name) VALUES ($1, $2, $3)",
		id, string(role), name,
	)
	require.NoError(t, err)
	return id
}

func seedRestaurant(t *testing.T, env *testEnv, lat, lng float64) uuid.UUID {
	t.Helper()
	id := seedUser(t, env, domain.RoleRestaurant, "Rest")
	_, err := env.pools.API.Exec(context.Background(),
		"INSERT INTO restaurants (id, lat, lng, avg_prep_seconds) VALUES ($1, $2, $3, 600)",
		id, lat, lng,
	)
	require.NoError(t, err)
	return id
}

func seedRider(t *testing.T, env *testEnv, capacity, activeOrders int, lat, lng float64, online bool) uuid.UUID {
	t.Helper()
	id := seedUser(t, env, domain.RoleRider, "Rider")
	_, err := env.pools.API.Exec(context.Background(),
		"INSERT INTO riders (id, capacity, active_orders) VALUES ($1, $2, $3)",
		id, capacity, activeOrders,
	)
	require.NoError(t, err)
	if online {
		tsMS := time.Now().UnixMilli()
		_, err = env.locator.IngestLocation(context.Background(), id, domain.Coords{Lat: lat, Lng: lng}, true, tsMS)
		require.NoError(t, err)
	}
	return id
}

func startRiver(t *testing.T, env *testEnv) func() {
	t.Helper()
	require.NoError(t, env.riverClient.Start(context.Background()))
	return func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, env.riverClient.Stop(stopCtx))
	}
}

func seedReadyOrder(t *testing.T, env *testEnv, customerID, restID uuid.UUID, dropLat, dropLng float64) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 25000, '[]'::jsonb, $4, $5, 2, clock_timestamp(), clock_timestamp())
	`, id, customerID, restID, dropLat, dropLng)
	require.NoError(t, err)
	return id
}
