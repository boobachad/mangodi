package support_test

import (
	"context"
	"runtime/pprof"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/support"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
)

type stubLocator struct{}

func (stubLocator) FindNearbyOnline(_ context.Context, _, _, _ float64) ([]domain.NearbyRider, error) {
	return nil, nil
}

func (stubLocator) GetRiderLocation(_ context.Context, _ uuid.UUID) (*domain.Coords, error) {
	return &domain.Coords{Lat: 26.9130, Lng: 75.7880}, nil
}

func (stubLocator) IsRiderOnline(_ context.Context, _ uuid.UUID) (bool, error) {
	return true, nil
}

func (stubLocator) CountOnlineRiders(_ context.Context) (int64, error) {
	return 5, nil
}

type countingClient struct {
	name  string
	calls atomic.Int64
	fn    func(ctx context.Context, question string, tools *support.ToolBundle) (support.LLMResult, error)
}

func (c *countingClient) Name() string { return c.name }

func (c *countingClient) Ask(ctx context.Context, question string, tools *support.ToolBundle) (support.LLMResult, error) {
	c.calls.Add(1)
	if c.fn != nil {
		return c.fn(ctx, question, tools)
	}
	return support.LLMResult{Answer: "stub answer", Provider: c.name}, nil
}

type testEnv struct {
	lockConn *pgx.Conn
	pools    *db.Pools
	authSvc  *auth.Service
	metrics  *telemetry.Metrics
}

func setupDBEnv(t *testing.T) *testEnv {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dbURL := testutil.DBURL()

	lockConn := testutil.AcquireDBLock(t, dbURL)

	pools, err := db.NewPools(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pools.Close)
	require.NoError(t, db.Migrate(ctx, pools, db.FindMigrationsDir()))

	_, err = pools.API.Exec(ctx, `
		TRUNCATE TABLE dispatch_offers, payment_events, idempotency_keys, order_events, orders, riders, restaurants, users CASCADE;
	`)
	require.NoError(t, err)

	authSvc, err := auth.NewService("support-test-secret-0123456789abcdef")
	require.NoError(t, err)

	return &testEnv{
		lockConn: lockConn,
		pools:    pools,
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

func seedRestaurant(t *testing.T, env *testEnv) uuid.UUID {
	t.Helper()
	id := seedUser(t, env, domain.RoleRestaurant, "Spice Kitchen")
	_, err := env.pools.API.Exec(context.Background(),
		"INSERT INTO restaurants (id, lat, lng, avg_prep_seconds) VALUES ($1, 26.9124, 75.7873, 600)",
		id,
	)
	require.NoError(t, err)
	return id
}
