package dispatch_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/dispatch"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/jobs"
)

func seedReadyOrderAt(t *testing.T, env *testEnv, custID, restID uuid.UUID, dropLat, dropLng float64, readyAgo time.Duration) uuid.UUID {
	t.Helper()
	orderID := uuid.New()
	readyAt := time.Now().UTC().Add(-readyAgo)
	_, err := env.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at, created_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 20000, '[]'::jsonb, $4, $5, 3, $6, $6, $6)
	`, orderID, custID, restID, dropLat, dropLng, readyAt)
	require.NoError(t, err)
	return orderID
}

func TestSurgePrioritizesHotZoneAndPreservesPricing(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	// Two distinct ~1.1km+ zones (~2.2 km apart, both within 3 km of the midpoint rider).
	hotRest := seedRestaurant(t, env, 26.9000, 75.7800)
	coldRest := seedRestaurant(t, env, 26.9200, 75.7800)

	// 3 ready orders in hot zone, 1 ready order in cold zone; identical wait time (15s).
	hot1 := seedReadyOrderAt(t, env, custID, hotRest, 26.9050, 75.7850, 15*time.Second)
	hot2 := seedReadyOrderAt(t, env, custID, hotRest, 26.9060, 75.7850, 15*time.Second)
	hot3 := seedReadyOrderAt(t, env, custID, hotRest, 26.9070, 75.7850, 15*time.Second)
	cold1 := seedReadyOrderAt(t, env, custID, coldRest, 26.9250, 75.7850, 15*time.Second)

	// Single rider at midpoint (equidistant ~1.1 km from both restaurants) with capacity=1.
	riderID := seedRider(t, env, 1, 0, 26.9100, 75.7800, true)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	// Enqueue dispatch for the cold-zone order; surge prioritization must offer a hot-zone order first.
	_, err := env.riverClient.Insert(t.Context(), jobs.DispatchOrderArgs{OrderID: cold1, Attempt: 1}, nil)
	require.NoError(t, err)

	var offeredOrder uuid.UUID
	require.Eventually(t, func() bool {
		qErr := env.pools.API.QueryRow(t.Context(), `
			SELECT order_id FROM dispatch_offers WHERE rider_id = $1 AND status = 'PENDING'
		`, riderID).Scan(&offeredOrder)
		return qErr == nil
	}, 5*time.Second, 50*time.Millisecond)

	assert.Contains(t, []uuid.UUID{hot1, hot2, hot3}, offeredOrder, "hot-zone order must be prioritized over cold-zone order under surge")

	var modifiedCount int
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT COUNT(*) FROM orders WHERE total_scaled != 20000`).Scan(&modifiedCount))
	assert.Equal(t, 0, modifiedCount, "surge assignment must never mutate order pricing")
}

func TestSurgeStarvationBoostRescuesColdZoneOrder(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	hotRest := seedRestaurant(t, env, 26.9000, 75.7800)
	coldRest := seedRestaurant(t, env, 26.9200, 75.7800)

	// Hot zone has 3 fresh orders (10s wait); cold zone has 1 starving order (150s wait >= 120s -> +180s boost).
	hot1 := seedReadyOrderAt(t, env, custID, hotRest, 26.9050, 75.7850, 10*time.Second)
	_ = seedReadyOrderAt(t, env, custID, hotRest, 26.9060, 75.7850, 10*time.Second)
	_ = seedReadyOrderAt(t, env, custID, hotRest, 26.9070, 75.7850, 10*time.Second)
	starvingCold := seedReadyOrderAt(t, env, custID, coldRest, 26.9250, 75.7850, 150*time.Second)

	riderID := seedRider(t, env, 1, 0, 26.9100, 75.7800, true)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	_, err := env.riverClient.Insert(t.Context(), jobs.DispatchOrderArgs{OrderID: hot1, Attempt: 1}, nil)
	require.NoError(t, err)

	var offeredOrder uuid.UUID
	require.Eventually(t, func() bool {
		qErr := env.pools.API.QueryRow(t.Context(), `
			SELECT order_id FROM dispatch_offers WHERE rider_id = $1 AND status = 'PENDING'
		`, riderID).Scan(&offeredOrder)
		return qErr == nil
	}, 5*time.Second, 50*time.Millisecond)

	assert.Equal(t, starvingCold, offeredOrder, "starving cold-zone order (>=120s wait) must beat fresh hot-zone orders")
}

func TestRetryBackoffCappedAt30Seconds(t *testing.T) {
	assert.Equal(t, 3*time.Second, dispatch.RetryBackoff(0))
	assert.Equal(t, 3*time.Second, dispatch.RetryBackoff(1))
	assert.Equal(t, 6*time.Second, dispatch.RetryBackoff(2))
	assert.Equal(t, 12*time.Second, dispatch.RetryBackoff(3))
	assert.Equal(t, 24*time.Second, dispatch.RetryBackoff(4))
	assert.Equal(t, 30*time.Second, dispatch.RetryBackoff(5))
	assert.Equal(t, 30*time.Second, dispatch.RetryBackoff(10))
}

func TestSurgeFIFOTieBreakOnEqualPriority(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	rest := seedRestaurant(t, env, 26.9124, 75.7873)

	// Two orders in the same zone; olderOrder was ready 20s earlier than newerOrder.
	olderOrder := seedReadyOrderAt(t, env, custID, rest, 26.9200, 75.7873, 40*time.Second)
	newerOrder := seedReadyOrderAt(t, env, custID, rest, 26.9200, 75.7873, 20*time.Second)

	riderID := seedRider(t, env, 1, 0, 26.9125, 75.7873, true)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	_, err := env.riverClient.Insert(t.Context(), jobs.DispatchOrderArgs{OrderID: newerOrder, Attempt: 1}, nil)
	require.NoError(t, err)

	var offeredOrder uuid.UUID
	require.Eventually(t, func() bool {
		qErr := env.pools.API.QueryRow(t.Context(), `
			SELECT order_id FROM dispatch_offers WHERE rider_id = $1 AND status = 'PENDING'
		`, riderID).Scan(&offeredOrder)
		return qErr == nil
	}, 5*time.Second, 50*time.Millisecond)

	assert.Equal(t, olderOrder, offeredOrder, "older READY order must win FIFO ordering in the same zone")
}

func TestFreedSlotWorkerStopsAfterOfferingFreedSlot(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	rest := seedRestaurant(t, env, 26.9124, 75.7873)

	// Seed 8 waiting READY orders and 2 available riders; freed-slot job should stop after 1 offer.
	var oldestOrder uuid.UUID
	for i := range 8 {
		oid := seedReadyOrderAt(t, env, custID, rest, 26.9200, 75.7873, time.Duration(80-i*5)*time.Second)
		if i == 0 {
			oldestOrder = oid
		}
	}
	rider1 := seedRider(t, env, 1, 0, 26.9125, 75.7873, true)
	_ = seedRider(t, env, 1, 0, 26.9126, 75.7873, true)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	_, err := env.riverClient.Insert(t.Context(), jobs.DispatchFreedSlotArgs{
		RiderID:        rider1,
		TriggerOrderID: uuid.New(),
	}, nil)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var state string
		qErr := env.pools.API.QueryRow(t.Context(), `
			SELECT state::text FROM river_job WHERE kind = 'dispatch_freed_slot' ORDER BY id DESC LIMIT 1
		`).Scan(&state)
		return qErr == nil && state == "completed"
	}, 5*time.Second, 50*time.Millisecond)

	var pendingCount int
	var offeredOrder uuid.UUID
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `
		SELECT COUNT(*), MIN(order_id::text)::uuid FROM dispatch_offers WHERE status = 'PENDING'
	`).Scan(&pendingCount, &offeredOrder))
	assert.Equal(t, 1, pendingCount, "DispatchFreedSlotWorker must stop after offering the single freed slot")
	assert.Equal(t, oldestOrder, offeredOrder, "highest-priority waiting order must receive the freed-slot offer")
}
