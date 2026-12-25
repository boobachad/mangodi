package dispatch_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/jobs"
)

func TestBatchingRejectsPickedUpAndFarOrders(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	rest1 := seedRestaurant(t, env, 26.9124, 75.7873)
	restNear := seedRestaurant(t, env, 26.9140, 75.7873)
	restFar := seedRestaurant(t, env, 26.9324, 75.7873)

	// Rider with capacity=2 holding O1 in PICKED_UP status -> MUST NOT be batched.
	riderPickedUp := seedRider(t, env, 2, 1, 26.9124, 75.7873, true)
	o1PickedUp := uuid.New()
	_, err := env.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at, assigned_at, picked_up_at)
		VALUES ($1, $2, $3, $4, 'PICKED_UP', 'PAID', 20000, '[]'::jsonb, 26.9250, 75.7900, 4, clock_timestamp(), clock_timestamp(), clock_timestamp(), clock_timestamp())
	`, o1PickedUp, custID, rest1, riderPickedUp)
	require.NoError(t, err)

	// O2 at nearby restaurant along same direction; should NOT be offered to riderPickedUp.
	o2 := seedReadyOrder(t, env, custID, restNear, 26.9260, 75.7905)
	// O3 at far restaurant (>1km away) should NOT be batched either.
	o3Far := seedReadyOrder(t, env, custID, restFar, 26.9400, 75.7900)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	_, err = env.riverClient.Insert(t.Context(), jobs.DispatchOrderArgs{OrderID: o2, Attempt: 1}, nil)
	require.NoError(t, err)

	// Wait until attempt 2 is scheduled (meaning 0 candidates matched on attempt 1).
	require.Eventually(t, func() bool {
		var cnt int
		_ = env.pools.API.QueryRow(t.Context(),
			`SELECT COUNT(*) FROM river_job WHERE kind = 'dispatch_order' AND args->>'order_id' = $1 AND (args->>'attempt')::int >= 2`,
			o2.String()).Scan(&cnt)
		return cnt >= 1
	}, 5*time.Second, 50*time.Millisecond)

	var offerCnt int
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT COUNT(*) FROM dispatch_offers WHERE order_id = $1 AND rider_id = $2`,
		o2, riderPickedUp).Scan(&offerCnt))
	assert.Equal(t, 0, offerCnt, "rider with PICKED_UP order must not receive a batched offer")

	riderReady := seedRider(t, env, 2, 1, 26.9124, 75.7873, true)
	o1Ready := uuid.New()
	_, err = env.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at, assigned_at)
		VALUES ($1, $2, $3, $4, 'READY', 'PAID', 20000, '[]'::jsonb, 26.9250, 75.7900, 3, clock_timestamp(), clock_timestamp(), clock_timestamp())
	`, o1Ready, custID, rest1, riderReady)
	require.NoError(t, err)

	_, err = env.riverClient.Insert(t.Context(), jobs.DispatchOrderArgs{OrderID: o3Far, Attempt: 1}, nil)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var cnt int
		_ = env.pools.API.QueryRow(t.Context(),
			`SELECT COUNT(*) FROM river_job WHERE kind = 'dispatch_order' AND args->>'order_id' = $1 AND (args->>'attempt')::int >= 2`,
			o3Far.String()).Scan(&cnt)
		return cnt >= 1
	}, 5*time.Second, 50*time.Millisecond)

	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT COUNT(*) FROM dispatch_offers WHERE order_id = $1 AND rider_id = $2`,
		o3Far, riderReady).Scan(&offerCnt))
	assert.Equal(t, 0, offerCnt, "far order (>1km pickup) must not be batched onto riderReady")
}

func TestAcceptBatchedOfferRejects409WhenFirstOrderPickedUp(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	rest1 := seedRestaurant(t, env, 26.9124, 75.7873)
	rest2 := seedRestaurant(t, env, 26.9140, 75.7873)

	riderID := seedRider(t, env, 2, 1, 26.9124, 75.7873, true)
	o1 := uuid.New()
	_, err := env.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at, assigned_at)
		VALUES ($1, $2, $3, $4, 'READY', 'PAID', 20000, '[]'::jsonb, 26.9250, 75.7900, 3, clock_timestamp(), clock_timestamp(), clock_timestamp())
	`, o1, custID, rest1, riderID)
	require.NoError(t, err)

	o2 := seedReadyOrder(t, env, custID, rest2, 26.9260, 75.7905)
	offerID := uuid.New()
	_, err = env.pools.API.Exec(t.Context(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', true, clock_timestamp() + INTERVAL '30 seconds')
	`, offerID, o2, riderID)
	require.NoError(t, err)

	// Simulate O1 transitioning to PICKED_UP before rider accepts O2's batched offer.
	_, err = env.pools.API.Exec(t.Context(), `
		UPDATE orders SET status = 'PICKED_UP', picked_up_at = clock_timestamp() WHERE id = $1
	`, o1)
	require.NoError(t, err)

	tok, err := env.authSvc.IssueToken(riderID, domain.RoleRider, time.Hour)
	require.NoError(t, err)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/riders/"+riderID.String()+"/offers/"+offerID.String()+"/accept", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	env.srv.Router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusConflict, rec.Code, "stale batched offer must be rejected with 409: %s", rec.Body.String())
	assert.Contains(t, rec.Body.String(), "OFFER_EXPIRED")

	var offerStatus string
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT status FROM dispatch_offers WHERE id = $1`, offerID).Scan(&offerStatus))
	assert.Equal(t, "EXPIRED", offerStatus)
}
