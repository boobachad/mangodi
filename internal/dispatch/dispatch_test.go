package dispatch_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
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
