package dispatch_test

import (
	"context"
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
