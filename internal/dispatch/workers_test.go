package dispatch_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/dispatch"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/jobs"
	"github.com/boobachad/mangodi/internal/locations"
	"github.com/boobachad/mangodi/internal/testutil"
)

func TestAcceptOffer_BatchRevalidationExpirySetsCooldown(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	ctx := context.Background()
	custID := seedUser(t, env, domain.RoleCustomer, "BatchCooldownCust")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)
	riderID := seedRider(t, env, 2, 1, 26.9125, 75.7874, true)

	// O1 is already PICKED_UP by this rider, so any pending batched offer for O2 fails
	// accept-time READY-only revalidation and must expire + set rider cooldown.
	o1 := seedReadyOrder(t, env, custID, restID, 26.9400, 75.7873)
	_, err := env.pools.API.Exec(ctx, `
		UPDATE orders SET status = 'PICKED_UP', rider_id = $2 WHERE id = $1
	`, o1, riderID)
	require.NoError(t, err)

	o2 := seedReadyOrder(t, env, custID, restID, 26.9420, 75.7873)
	offerID := uuid.New()
	_, err = env.pools.API.Exec(ctx, `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', true, clock_timestamp() + INTERVAL '30 seconds')
	`, offerID, o2, riderID)
	require.NoError(t, err)

	tok, err := env.authSvc.IssueToken(riderID, domain.RoleRider, time.Hour)
	require.NoError(t, err)

	req := httptest.NewRequestWithContext(ctx, http.MethodPost,
		"/api/riders/"+riderID.String()+"/offers/"+offerID.String()+"/accept", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	env.srv.Router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "OFFER_EXPIRED")

	var offerStatus string
	require.NoError(t, env.pools.API.QueryRow(ctx,
		"SELECT status FROM dispatch_offers WHERE id = $1", offerID).Scan(&offerStatus))
	require.Equal(t, string(domain.OfferStatusExpired), offerStatus)

	cooldownExists, err := env.redis.Exists(ctx, domain.RiderCooldownKey(riderID)).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), cooldownExists, "batch-revalidation expiry must set rider cooldown in Redis")
}

type countingBatchLocator struct {
	svc                *locations.Service
	pruneCalls         atomic.Int32
	findWithPruneCalls atomic.Int32
	noPruneCalls       atomic.Int32
}

func (c *countingBatchLocator) FindNearbyOnline(ctx context.Context, lat, lng, radiusKM float64) ([]domain.NearbyRider, error) {
	c.findWithPruneCalls.Add(1)
	return c.svc.FindNearbyOnline(ctx, lat, lng, radiusKM)
}

func (c *countingBatchLocator) GetRiderLocation(ctx context.Context, riderID uuid.UUID) (*domain.Coords, error) {
	return c.svc.GetRiderLocation(ctx, riderID)
}

func (c *countingBatchLocator) IsRiderOnline(ctx context.Context, riderID uuid.UUID) (bool, error) {
	return c.svc.IsRiderOnline(ctx, riderID)
}

func (c *countingBatchLocator) CountOnlineRiders(ctx context.Context) (int64, error) {
	return c.svc.CountOnlineRiders(ctx)
}

func (c *countingBatchLocator) PruneStaleRiders(ctx context.Context) (int64, error) {
	c.pruneCalls.Add(1)
	return c.svc.PruneStaleRiders(ctx)
}

func (c *countingBatchLocator) FindNearbyOnlineNoPrune(ctx context.Context, lat, lng, radiusKM float64) ([]domain.NearbyRider, error) {
	c.noPruneCalls.Add(1)
	return c.svc.FindNearbyOnlineNoPrune(ctx, lat, lng, radiusKM)
}

func TestDispatchOrderWorker_PrunesStaleRidersOncePerJob(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	ctx := context.Background()
	custID := seedUser(t, env, domain.RoleCustomer, "PruneOnceCust")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)

	// Seed a stale rider and an online rider ~8km away (forces multiple surge radii).
	staleRider := seedRider(t, env, 2, 0, 26.9125, 75.7874, true)
	require.NoError(t, env.redis.ZAdd(ctx, domain.RedisKeyRidersSeen, redis.Z{
		Score:  float64(time.Now().Unix() - 120),
		Member: staleRider.String(),
	}).Err())
	onlineRider1 := seedRider(t, env, 2, 0, 26.9850, 75.7873, true)
	onlineRider2 := seedRider(t, env, 2, 0, 26.9900, 75.7873, true)

	// Two waiting READY orders trigger both surge prioritization and multi-radius candidate search.
	_ = seedReadyOrder(t, env, custID, restID, 26.9300, 75.7900)
	targetOrder := seedReadyOrder(t, env, custID, restID, 26.9350, 75.7950)

	counting := &countingBatchLocator{svc: env.locator}
	worker := dispatch.NewDispatchOrderWorker(env.pools.River, env.redis, counting, env.metrics, nil)
	timeoutW := dispatch.NewOfferTimeoutWorker(env.pools.River, env.redis, env.metrics, nil)
	workers := river.NewWorkers()
	river.AddWorker(workers, worker)
	river.AddWorker(workers, timeoutW)

	rc, err := river.NewClient(riverpgxv5.New(env.pools.River), &river.Config{
		Workers: workers,
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: 1},
		},
	})
	require.NoError(t, err)
	worker.SetRiverClient(rc)

	require.NoError(t, rc.Start(ctx))
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, rc.Stop(stopCtx))
	}()

	inserted, err := rc.Insert(ctx, jobs.DispatchOrderArgs{OrderID: targetOrder, Attempt: 1}, nil)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var state string
		err := env.pools.API.QueryRow(ctx, "SELECT state FROM river_job WHERE id = $1", inserted.Job.ID).Scan(&state)
		return err == nil && state == "completed"
	}, 5*time.Second, 25*time.Millisecond)

	require.Equal(t, int32(1), counting.pruneCalls.Load(), "PruneStaleRiders must run once per dispatch job")
	require.Equal(t, int32(0), counting.findWithPruneCalls.Load(), "hot dispatch search loop must not call FindNearbyOnline")
	require.GreaterOrEqual(t, counting.noPruneCalls.Load(), int32(1), "dispatch search must use FindNearbyOnlineNoPrune")

	online, err := env.locator.IsRiderOnline(ctx, staleRider)
	require.NoError(t, err)
	require.False(t, online)

	rows, err := env.pools.API.Query(ctx, "SELECT rider_id FROM dispatch_offers WHERE status = 'PENDING'")
	require.NoError(t, err)
	defer rows.Close()
	var assignedRiders []uuid.UUID
	for rows.Next() {
		var rid uuid.UUID
		require.NoError(t, rows.Scan(&rid))
		assignedRiders = append(assignedRiders, rid)
	}
	require.NoError(t, rows.Err())
	require.ElementsMatch(t, []uuid.UUID{onlineRider1, onlineRider2}, assignedRiders)
	require.NotContains(t, assignedRiders, staleRider)
}

type cancelOnSetHook struct {
	cancel context.CancelFunc
}

func (h *cancelOnSetHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (h *cancelOnSetHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if cmd.Name() == "set" {
			h.cancel()
		}
		return err
	}
}

func (h *cancelOnSetHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestSweepStaleOffersWorker_ExitsImmediatelyOnCanceledContext(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)
	ctx := t.Context()

	custID := seedUser(t, env, domain.RoleCustomer, "SweepCancelCust")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)
	rider1 := seedRider(t, env, 2, 0, 26.9125, 75.7874, true)
	rider2 := seedRider(t, env, 2, 0, 26.9130, 75.7880, true)
	o1 := seedReadyOrder(t, env, custID, restID, 26.9300, 75.7900)
	o2 := seedReadyOrder(t, env, custID, restID, 26.9350, 75.7950)

	offer1 := uuid.New()
	offer2 := uuid.New()
	_, err := env.pools.API.Exec(ctx, `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, created_at, expires_at)
		VALUES
			($1, $2, $3, 1, 'PENDING', clock_timestamp() - INTERVAL '60 seconds', clock_timestamp() - INTERVAL '20 seconds'),
			($4, $5, $6, 1, 'PENDING', clock_timestamp() - INTERVAL '50 seconds', clock_timestamp() - INTERVAL '10 seconds')
	`, offer1, o1, rider1, offer2, o2, rider2)
	require.NoError(t, err)

	opts, err := redis.ParseURL(testutil.RedisURL())
	require.NoError(t, err)
	hookedRDB := redis.NewClient(opts)
	t.Cleanup(func() { _ = hookedRDB.Close() })

	workCtx, cancelWork := context.WithCancel(ctx)
	defer cancelWork()
	hookedRDB.AddHook(&cancelOnSetHook{cancel: cancelWork})

	worker := dispatch.NewSweepStaleOffersWorker(env.pools.River, hookedRDB, env.metrics, nil)
	worker.SetRiverClient(env.riverClient)

	err = worker.Work(workCtx, &river.Job[jobs.SweepStaleOffersArgs]{})
	require.ErrorIs(t, err, context.Canceled)

	var status1, status2 string
	require.NoError(t, env.pools.API.QueryRow(ctx, `SELECT status FROM dispatch_offers WHERE id = $1`, offer1).Scan(&status1))
	require.NoError(t, env.pools.API.QueryRow(ctx, `SELECT status FROM dispatch_offers WHERE id = $1`, offer2).Scan(&status2))
	require.Equal(t, string(domain.OfferStatusExpired), status1, "first stale offer should have been expired before cancellation")
	require.Equal(t, string(domain.OfferStatusPending), status2, "second stale offer must remain untouched after ctx cancellation")
}
