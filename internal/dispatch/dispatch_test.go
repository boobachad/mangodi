package dispatch_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/jobs"
)

func TestOffers_EmptyReturnsNonNilJSONArray(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	riderID := seedRider(t, env, 2, 0, 26.9124, 75.7873, true)
	tok, err := env.authSvc.IssueToken(riderID, domain.RoleRider, time.Hour)
	require.NoError(t, err)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/riders/"+riderID.String()+"/offers", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	env.srv.Router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	require.JSONEq(t, `{"offers": []}`, rec.Body.String())
}

func TestAcceptOffer_50WayConcurrencyRace(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)
	riderID := seedRider(t, env, 2, 0, 26.9124, 75.7873, true)
	orderID := seedReadyOrder(t, env, custID, restID, 26.9200, 75.7900)

	offerID := uuid.New()
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() + INTERVAL '30 seconds')
	`, offerID, orderID, riderID)
	require.NoError(t, err)

	tok, err := env.authSvc.IssueToken(riderID, domain.RoleRider, time.Hour)
	require.NoError(t, err)

	const racers = 50
	start := make(chan struct{})
	var okCount atomic.Int64
	var conflictCount atomic.Int64
	var otherCount atomic.Int64
	var wg sync.WaitGroup

	path := "/api/riders/" + riderID.String() + "/offers/" + offerID.String() + "/accept"
	for range racers {
		wg.Go(func() {
			<-start
			req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, path, nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			rec := httptest.NewRecorder()
			env.srv.Router.ServeHTTP(rec, req)
			switch rec.Code {
			case http.StatusOK:
				okCount.Add(1)
			case http.StatusConflict:
				conflictCount.Add(1)
			default:
				otherCount.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()

	require.Equal(t, int64(1), okCount.Load(), "exactly 1 racer must win offer acceptance")
	require.Equal(t, int64(racers-1), conflictCount.Load(), "all other racers must receive 409")
	require.Equal(t, int64(0), otherCount.Load(), "zero unexpected status codes")

	var activeOrders int
	err = env.pools.API.QueryRow(context.Background(), "SELECT active_orders FROM riders WHERE id = $1", riderID).Scan(&activeOrders)
	require.NoError(t, err)
	require.Equal(t, 1, activeOrders)

	var assignedRider uuid.UUID
	var eventSeq int
	err = env.pools.API.QueryRow(context.Background(), "SELECT rider_id, event_seq FROM orders WHERE id = $1", orderID).Scan(&assignedRider, &eventSeq)
	require.NoError(t, err)
	require.Equal(t, riderID, assignedRider)
	require.Equal(t, 3, eventSeq)

	events := env.pub.list()
	require.Len(t, events, 1)
	require.Equal(t, domain.TrackEventKindStateEvent, events[0].Kind)
	require.Equal(t, "RIDER_ASSIGNED", events[0].EventType)
}

func TestAcceptOffer_BackdatedExpiryAndLockWaitReject(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)
	riderID := seedRider(t, env, 2, 0, 26.9124, 75.7873, true)
	orderID := seedReadyOrder(t, env, custID, restID, 26.9200, 75.7900)

	// Backdated expiry returns 409 OFFER_EXPIRED.
	offerID := uuid.New()
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at, created_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() - INTERVAL '1 second', clock_timestamp() - INTERVAL '31 seconds')
	`, offerID, orderID, riderID)
	require.NoError(t, err)

	tok, err := env.authSvc.IssueToken(riderID, domain.RoleRider, time.Hour)
	require.NoError(t, err)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/riders/"+riderID.String()+"/offers/"+offerID.String()+"/accept", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	env.srv.Router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusConflict, rec.Code)

	var errResp struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
	require.Equal(t, string(domain.ErrCodeOfferExpired), errResp.Error.Code)
	require.Equal(t, int64(1), env.metrics.Accept409Expired.Load())

	// Lock-wait expiry proves clock_timestamp() is used instead of frozen NOW().
	riderID2 := seedRider(t, env, 2, 0, 26.9125, 75.7874, true)
	tok2, err := env.authSvc.IssueToken(riderID2, domain.RoleRider, time.Hour)
	require.NoError(t, err)
	orderID2 := seedReadyOrder(t, env, custID, restID, 26.9200, 75.7900)
	offerID2 := uuid.New()
	_, err = env.pools.API.Exec(context.Background(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() + INTERVAL '200 milliseconds')
	`, offerID2, orderID2, riderID2)
	require.NoError(t, err)

	// Hold FOR NO KEY UPDATE on orderID2 for 350ms inside Postgres so accept waits past expires_at.
	lockHeld := make(chan struct{})
	lockDone := make(chan error, 1)
	go func() {
		tx, txErr := env.pools.API.Begin(context.Background())
		if txErr != nil {
			lockDone <- txErr
			return
		}
		var tmp uuid.UUID
		if qErr := tx.QueryRow(context.Background(), "SELECT id FROM orders WHERE id = $1 FOR NO KEY UPDATE", orderID2).Scan(&tmp); qErr != nil {
			_ = tx.Rollback(context.Background())
			lockDone <- qErr
			return
		}
		close(lockHeld)
		_, _ = tx.Exec(context.Background(), "SELECT pg_sleep(0.35)")
		lockDone <- tx.Commit(context.Background())
	}()

	<-lockHeld
	req2 := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/riders/"+riderID2.String()+"/offers/"+offerID2.String()+"/accept", nil)
	req2.Header.Set("Authorization", "Bearer "+tok2)
	rec2 := httptest.NewRecorder()
	env.srv.Router.ServeHTTP(rec2, req2)
	require.NoError(t, <-lockDone)

	require.Equal(t, http.StatusConflict, rec2.Code, "lock-wait accept past expires_at must fail via clock_timestamp()")
	require.NoError(t, json.Unmarshal(rec2.Body.Bytes(), &errResp))
	require.Equal(t, string(domain.ErrCodeOfferExpired), errResp.Error.Code)
}

func TestDispatchOrderWorker_SpilloverCapacityGuardAndEventSeq(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)

	// Rider 1 (closest): already holds a PENDING offer on another order.
	rider1 := seedRider(t, env, 2, 0, 26.9124, 75.7873, true)
	otherOrder := seedReadyOrder(t, env, custID, restID, 26.9200, 75.7900)
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() + INTERVAL '30 seconds')
	`, uuid.New(), otherOrder, rider1)
	require.NoError(t, err)

	// Rider 2 (second closest): at capacity (active_orders == capacity).
	_ = seedRider(t, env, 2, 2, 26.9130, 75.7873, true)

	// Rider 3 (third closest): available.
	rider3 := seedRider(t, env, 2, 0, 26.9150, 75.7873, true)

	targetOrder := seedReadyOrder(t, env, custID, restID, 26.9250, 75.7950)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	_, err = env.riverClient.Insert(context.Background(), jobs.DispatchOrderArgs{
		OrderID: targetOrder,
		Attempt: 1,
	}, nil)
	require.NoError(t, err)

	var offeredRider uuid.UUID
	require.Eventually(t, func() bool {
		return env.pools.API.QueryRow(context.Background(),
			"SELECT rider_id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'",
			targetOrder,
		).Scan(&offeredRider) == nil
	}, 5*time.Second, 25*time.Millisecond)
	require.Equal(t, rider3, offeredRider, "must spill over to rider3 without 25P02 abort")

	var eventSeq int
	err = env.pools.API.QueryRow(context.Background(), "SELECT event_seq FROM orders WHERE id = $1", targetOrder).Scan(&eventSeq)
	require.NoError(t, err)
	require.Equal(t, 3, eventSeq, "OFFER_CREATED must increment orders.event_seq")

	var timeoutJobs int
	err = env.pools.API.QueryRow(context.Background(), "SELECT COUNT(*) FROM river_job WHERE kind = 'offer_timeout'").Scan(&timeoutJobs)
	require.NoError(t, err)
	require.Equal(t, 1, timeoutJobs, "must schedule OfferTimeoutArgs atomically")
	require.Equal(t, int64(1), env.metrics.OffersCreated.Load())
}

func TestOfferTimeoutWorker_EarlyFireSnoozeAndExpiryCooldown(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)
	riderID := seedRider(t, env, 2, 0, 26.9124, 75.7873, true)
	orderID := seedReadyOrder(t, env, custID, restID, 26.9200, 75.7900)

	// Early fire returns river.JobSnooze and keeps the offer PENDING.
	offerID := uuid.New()
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() + INTERVAL '10 seconds')
	`, offerID, orderID, riderID)
	require.NoError(t, err)

	workErr := env.timeoutW.Work(context.Background(), &river.Job[jobs.OfferTimeoutArgs]{
		JobRow: &rivertype.JobRow{ID: 1},
		Args:   jobs.OfferTimeoutArgs{OfferID: offerID, OrderID: orderID, Attempt: 1},
	})
	_, isSnooze := errors.AsType[*rivertype.JobSnoozeError](workErr)
	require.True(t, isSnooze, "early-fire timeout worker must return JobSnooze, got %v", workErr)

	var status string
	err = env.pools.API.QueryRow(context.Background(), "SELECT status FROM dispatch_offers WHERE id = $1", offerID).Scan(&status)
	require.NoError(t, err)
	require.Equal(t, string(domain.OfferStatusPending), status)

	// Expired offer triggers OfferTimeoutWorker: mark EXPIRED, bump event_seq, enqueue Attempt+1, set cooldown.
	_, err = env.pools.API.Exec(context.Background(),
		"UPDATE dispatch_offers SET created_at = clock_timestamp() - INTERVAL '31 seconds', expires_at = clock_timestamp() - INTERVAL '1 second' WHERE id = $1",
		offerID,
	)
	require.NoError(t, err)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	_, err = env.riverClient.Insert(context.Background(), jobs.OfferTimeoutArgs{
		OfferID: offerID,
		OrderID: orderID,
		Attempt: 1,
	}, nil)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var st string
		if qErr := env.pools.API.QueryRow(context.Background(), "SELECT status FROM dispatch_offers WHERE id = $1", offerID).Scan(&st); qErr != nil {
			return false
		}
		return st == string(domain.OfferStatusExpired) && env.metrics.OffersExpired.Load() >= 1
	}, 5*time.Second, 25*time.Millisecond)

	var eventSeq int
	err = env.pools.API.QueryRow(t.Context(), "SELECT event_seq FROM orders WHERE id = $1", orderID).Scan(&eventSeq)
	require.NoError(t, err)
	require.Equal(t, 3, eventSeq)

	cooldownTTL, err := env.redis.TTL(t.Context(), domain.RiderCooldownKey(riderID)).Result()
	require.NoError(t, err)
	require.Greater(t, cooldownTTL, 50*time.Second, "expired offer must set 60s rider cooldown in Redis")
	require.LessOrEqual(t, cooldownTTL, 60*time.Second, "expired offer cooldown must not exceed 60s")
	require.Equal(t, int64(1), env.metrics.OffersExpired.Load())

	var redispatchCount int
	err = env.pools.API.QueryRow(t.Context(), "SELECT COUNT(*) FROM river_job WHERE kind = 'dispatch_order'").Scan(&redispatchCount)
	require.NoError(t, err)
	require.Equal(t, 1, redispatchCount)
}

func TestSweepStaleOffersWorker_RecoversStaleOffers(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)
	riderID := seedRider(t, env, 2, 0, 26.9124, 75.7873, true)
	orderID := seedReadyOrder(t, env, custID, restID, 26.9200, 75.7900)

	offerID := uuid.New()
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at, created_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() - INTERVAL '10 seconds', clock_timestamp() - INTERVAL '40 seconds')
	`, offerID, orderID, riderID)
	require.NoError(t, err)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	_, err = env.riverClient.Insert(context.Background(), jobs.SweepStaleOffersArgs{}, nil)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var st string
		if qErr := env.pools.API.QueryRow(t.Context(), "SELECT status FROM dispatch_offers WHERE id = $1", offerID).Scan(&st); qErr != nil {
			return false
		}
		return st == string(domain.OfferStatusExpired) && env.metrics.OffersExpired.Load() >= 1
	}, 5*time.Second, 25*time.Millisecond)

	var eventSeq int
	require.NoError(t, env.pools.API.QueryRow(t.Context(), "SELECT event_seq FROM orders WHERE id = $1", orderID).Scan(&eventSeq))
	require.Equal(t, 3, eventSeq)

	cooldownTTL, err := env.redis.TTL(t.Context(), domain.RiderCooldownKey(riderID)).Result()
	require.NoError(t, err)
	require.Greater(t, cooldownTTL, 50*time.Second, "swept stale offer must set 60s rider cooldown in Redis")
	require.LessOrEqual(t, cooldownTTL, 60*time.Second)

	var redispatchCount int
	require.NoError(t, env.pools.API.QueryRow(t.Context(), "SELECT COUNT(*) FROM river_job WHERE kind = 'dispatch_order'").Scan(&redispatchCount))
	require.Equal(t, 1, redispatchCount)
	require.Equal(t, int64(1), env.metrics.OffersExpired.Load())
}

func TestDispatchOrderWorker_DBTriedRiderDemotionAcrossRedisRestart(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)

	// Rider 1 is closer, Rider 2 is farther.
	rider1 := seedRider(t, env, 2, 0, 26.9124, 75.7873, true)
	rider2 := seedRider(t, env, 2, 0, 26.9250, 75.7873, true)
	orderID := seedReadyOrder(t, env, custID, restID, 26.9300, 75.7950)

	// Rider 1 already had an EXPIRED offer in DB, and Redis has NO cooldown key (simulating restart).
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at, responded_at, created_at)
		VALUES ($1, $2, $3, 1, 'EXPIRED', false, clock_timestamp() - INTERVAL '30 seconds', clock_timestamp(), clock_timestamp() - INTERVAL '60 seconds')
	`, uuid.New(), orderID, rider1)
	require.NoError(t, err)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	_, err = env.riverClient.Insert(context.Background(), jobs.DispatchOrderArgs{OrderID: orderID, Attempt: 2}, nil)
	require.NoError(t, err)

	var offeredRider uuid.UUID
	require.Eventually(t, func() bool {
		return env.pools.API.QueryRow(context.Background(),
			"SELECT rider_id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'",
			orderID,
		).Scan(&offeredRider) == nil
	}, 5*time.Second, 25*time.Millisecond)
	require.Equal(t, rider2, offeredRider, "DB tried-rider history must demote rider1 behind untried rider2")
}

func TestDispatchOrderWorker_SurgeRadiusReaches25KM(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	rest1 := seedRestaurant(t, env, 26.9124, 75.7873)

	// Surge radius test: rider is ~12km away (outside 3/6/10km, inside 25km).
	farRider := seedRider(t, env, 2, 0, 27.0200, 75.7873, true)
	surgeOrder := seedReadyOrder(t, env, custID, rest1, 26.9200, 75.7900)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	_, err := env.riverClient.Insert(t.Context(), jobs.DispatchOrderArgs{OrderID: surgeOrder, Attempt: 1}, nil)
	require.NoError(t, err)

	var offeredRider uuid.UUID
	require.Eventually(t, func() bool {
		return env.pools.API.QueryRow(t.Context(),
			"SELECT rider_id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'",
			surgeOrder,
		).Scan(&offeredRider) == nil
	}, 5*time.Second, 25*time.Millisecond)
	require.Equal(t, farRider, offeredRider, "surge radius expansion must reach 25 km")
}

func TestDispatchOrderWorker_GreedyTwoOrderBatching(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	rest1 := seedRestaurant(t, env, 26.9124, 75.7873)

	// Greedy 2-order batching test: partially-loaded rider with O1 near P2 and low detour.
	batchRider := seedRider(t, env, 2, 1, 26.9125, 75.7874, true)
	_, err := env.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at, assigned_at)
		VALUES ($1, $2, $3, $4, 'READY', 'PAID', 20000, '[]'::jsonb, 26.9400, 75.7873, 3, clock_timestamp(), clock_timestamp(), clock_timestamp())
	`, uuid.New(), custID, rest1, batchRider)
	require.NoError(t, err)

	// O2 pickup is ~200m from P1, dropoff is along the exact same ~3km corridor (detour <= 300s and <= 25% including 120s handover).
	rest2 := seedRestaurant(t, env, 26.9140, 75.7873)
	batchOrder := seedReadyOrder(t, env, custID, rest2, 26.9420, 75.7873)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	_, err = env.riverClient.Insert(t.Context(), jobs.DispatchOrderArgs{OrderID: batchOrder, Attempt: 1}, nil)
	require.NoError(t, err)

	var offeredRider uuid.UUID
	var isBatched bool
	require.Eventually(t, func() bool {
		return env.pools.API.QueryRow(t.Context(),
			"SELECT rider_id, is_batched FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'",
			batchOrder,
		).Scan(&offeredRider, &isBatched) == nil
	}, 5*time.Second, 25*time.Millisecond)
	require.Equal(t, batchRider, offeredRider)
	require.True(t, isBatched, "partially-loaded rider within 1km pickup and <=300s detour must be batched")
}

func TestDispatchOrderWorker_ExpandsRadiusWhenNearRiderHasPendingOffer(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)

	// Rider 1 is inside 3km but already holds a PENDING offer for another order.
	nearBusyRider := seedRider(t, env, 2, 0, 26.9125, 75.7874, true)
	otherOrder := seedReadyOrder(t, env, custID, restID, 26.9200, 75.7900)
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() + INTERVAL '30 seconds')
	`, uuid.New(), otherOrder, nearBusyRider)
	require.NoError(t, err)

	// Rider 2 is ~5km away (outside 3km, inside 6km) and completely free.
	farFreeRider := seedRider(t, env, 2, 0, 26.9574, 75.7873, true)
	targetOrder := seedReadyOrder(t, env, custID, restID, 26.9250, 75.7950)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	_, err = env.riverClient.Insert(context.Background(), jobs.DispatchOrderArgs{OrderID: targetOrder, Attempt: 1}, nil)
	require.NoError(t, err)

	var offeredRider uuid.UUID
	var attempt int
	require.Eventually(t, func() bool {
		return env.pools.API.QueryRow(context.Background(),
			"SELECT rider_id, attempt FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'",
			targetOrder,
		).Scan(&offeredRider, &attempt) == nil
	}, 2*time.Second, 25*time.Millisecond, "must expand past 3km on attempt 1 when near rider already has a PENDING offer")
	require.Equal(t, farFreeRider, offeredRider)
	require.Equal(t, 1, attempt)
}
