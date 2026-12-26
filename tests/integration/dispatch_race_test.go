package integration_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDispatch50WayAcceptRaceAndNonNilOffers(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 1, 1, 1, 2, 12.9716, 77.5946)

	// Empty offers endpoint must serialize {"offers":[]} (never null).
	code, _, raw := stack.doJSON(t, http.MethodGet, fmt.Sprintf("/api/riders/%s/offers", actors.Riders[0].ID), actors.Riders[0].Token, nil, nil)
	require.Equal(t, http.StatusOK, code)
	require.JSONEq(t, `{"offers":[]}`, string(raw))

	// Insert READY unassigned order and 1 PENDING offer directly for deterministic 50-way accept race.
	orderID := uuid.New()
	offerID := uuid.New()
	_, err := stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 20000, '[]'::jsonb, 12.9816, 77.6046, 3, clock_timestamp(), clock_timestamp())
	`, orderID, actors.Customers[0].ID, actors.Restaurants[0].ID)
	require.NoError(t, err)
	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() + INTERVAL '30 seconds')
	`, offerID, orderID, actors.Riders[0].ID)
	require.NoError(t, err)

	const racers = 50
	start := make(chan struct{})
	var wg sync.WaitGroup
	codes := make([]int, racers)
	for i := range racers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			c, _, _, reqErr := stack.doJSONErr(t.Context(), http.MethodPost, fmt.Sprintf("/api/riders/%s/offers/%s/accept", actors.Riders[0].ID, offerID), actors.Riders[0].Token, nil, nil)
			assert.NoError(t, reqErr)
			codes[idx] = c
		}(i)
	}
	close(start)
	wg.Wait()

	var okCount, conflictCount int
	for _, c := range codes {
		switch c {
		case http.StatusOK:
			okCount++
		case http.StatusConflict:
			conflictCount++
		default:
			t.Fatalf("unexpected status code in 50-way accept race: %d", c)
		}
	}
	require.Equal(t, 1, okCount, "exactly 1 winner in 50-way accept race")
	require.Equal(t, racers-1, conflictCount, "remaining 49 racers must receive 409")

	// Assert persisted Postgres state.
	var assignedRider *uuid.UUID
	var activeOrders int
	var offerStatus string
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT rider_id FROM orders WHERE id = $1`, orderID).Scan(&assignedRider))
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT active_orders FROM riders WHERE id = $1`, actors.Riders[0].ID).Scan(&activeOrders))
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT status FROM dispatch_offers WHERE id = $1`, offerID).Scan(&offerStatus))
	require.NotNil(t, assignedRider)
	require.Equal(t, actors.Riders[0].ID, *assignedRider)
	require.Equal(t, 1, activeOrders)
	require.Equal(t, "ACCEPTED", offerStatus)
}

func TestDispatchLockWaitLateAcceptClockTimestamp(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 1, 1, 1, 2, 12.9716, 77.5946)

	orderID := uuid.New()
	offerID := uuid.New()
	_, err := stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 20000, '[]'::jsonb, 12.9816, 77.6046, 3, clock_timestamp(), clock_timestamp())
	`, orderID, actors.Customers[0].ID, actors.Restaurants[0].ID)
	require.NoError(t, err)
	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() + INTERVAL '300 milliseconds')
	`, offerID, orderID, actors.Riders[0].ID)
	require.NoError(t, err)

	// Hold FOR NO KEY UPDATE on order row while firing Accept so Accept begins its tx BEFORE expires_at
	// and acquires the lock AFTER expires_at, proving clock_timestamp() (not NOW()) rejects the stale offer.
	tx, err := stack.pools.API.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(t.Context()) }()
	var dummy uuid.UUID
	require.NoError(t, tx.QueryRow(t.Context(), `SELECT id FROM orders WHERE id = $1 FOR NO KEY UPDATE`, orderID).Scan(&dummy))

	acceptDone := make(chan int, 1)
	go func() {
		c, _, _, reqErr := stack.doJSONErr(t.Context(), http.MethodPost, fmt.Sprintf("/api/riders/%s/offers/%s/accept", actors.Riders[0].ID, offerID), actors.Riders[0].Token, nil, nil)
		assert.NoError(t, reqErr)
		acceptDone <- c
	}()

	// Wait until wall-clock in Postgres passes expires_at (no time.Sleep).
	require.Eventually(t, func() bool {
		var expired bool
		qErr := stack.pools.API.QueryRow(t.Context(), `
			SELECT clock_timestamp() > expires_at FROM dispatch_offers WHERE id = $1
		`, offerID).Scan(&expired)
		return qErr == nil && expired
	}, 3*time.Second, 25*time.Millisecond)

	require.NoError(t, tx.Rollback(t.Context()))

	acceptCode := <-acceptDone
	require.Equal(t, http.StatusConflict, acceptCode, "lock-wait late accept must fail with 409 OFFER_EXPIRED")

	var assignedRider *uuid.UUID
	var activeOrders int
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT rider_id FROM orders WHERE id = $1`, orderID).Scan(&assignedRider))
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT active_orders FROM riders WHERE id = $1`, actors.Riders[0].ID).Scan(&activeOrders))
	require.Nil(t, assignedRider)
	require.Equal(t, 0, activeOrders)
}

func TestDispatchSpilloverCapacityGuardAndTriedRiderDemotion(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: true})
	defer stack.closeAndAssertNoLeaks(t)

	const nearLat, nearLng = 12.9716, 77.5946
	actors := stack.seedActors(t, 3, 1, 1, 1, nearLat, nearLng)

	// R0: closest, but at capacity (active_orders == capacity == 1).
	// R1: second closest, but already has an EXPIRED offer on this order (DB tried-rider demotion).
	// R2: third closest, untried and available -> MUST receive the new PENDING offer.
	_, err := stack.pools.API.Exec(t.Context(), `UPDATE riders SET active_orders = 1 WHERE id = $1`, actors.Riders[0].ID)
	require.NoError(t, err)

	coords := [][2]float64{
		{nearLat, nearLng},
		{nearLat + 0.001, nearLng},
		{nearLat + 0.003, nearLng},
	}
	for i, c := range coords {
		code, _, _ := stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/location", actors.Riders[i].ID), actors.Riders[i].Token, nil, map[string]any{
			"lat": c[0], "lng": c[1],
		})
		require.Equal(t, http.StatusOK, code)
	}

	// Create and pay order, accept it, then pre-insert an EXPIRED offer for R1 before marking READY.
	code, _, orderRaw := stack.doJSON(t, http.MethodPost, "/api/orders", actors.Customers[0].Token, map[string]string{
		"Idempotency-Key": "spillover-demotion-order",
	}, map[string]any{
		"restaurant_id": actors.Restaurants[0].ID.String(),
		"items":         []map[string]any{{"name": "thali", "qty": 1, "price": 250}},
		"total":         250,
		"dropoff":       map[string]float64{"lat": 12.9816, "lng": 77.6046},
	})
	require.Equal(t, http.StatusCreated, code)
	var created struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(orderRaw, &created))

	whBody := []byte(fmt.Sprintf(`{"id":"evt-spill-1","type":"payment.succeeded","data":{"order_id":"%s","amount":250}}`, created.ID))
	code, _, _ = stack.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": signWebhook(testWebhookSecret, time.Now().Unix(), whBody),
	}, whBody)
	require.Equal(t, http.StatusOK, code)

	code, _, _ = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", created.ID), actors.Restaurants[0].Token, nil, map[string]string{"status": "ACCEPTED"})
	require.Equal(t, http.StatusOK, code)

	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at, responded_at, created_at)
		VALUES ($1, $2, $3, 1, 'EXPIRED', false, clock_timestamp() - INTERVAL '60 seconds', clock_timestamp() - INTERVAL '30 seconds', clock_timestamp() - INTERVAL '90 seconds')
	`, uuid.New(), created.ID, actors.Riders[1].ID)
	require.NoError(t, err)

	// Mark READY -> triggers River DispatchOrderWorker.
	code, _, _ = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", created.ID), actors.Restaurants[0].Token, nil, map[string]string{"status": "READY"})
	require.Equal(t, http.StatusOK, code)

	var offeredRider uuid.UUID
	require.Eventually(t, func() bool {
		qErr := stack.pools.API.QueryRow(t.Context(), `
			SELECT rider_id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'
		`, created.ID).Scan(&offeredRider)
		return qErr == nil
	}, 5*time.Second, 50*time.Millisecond)
	require.Equal(t, actors.Riders[2].ID, offeredRider, "must skip at-capacity R0 and demote tried R1 to offer R2")

	// Assert orders.event_seq incremented for OFFER_CREATED (1 PLACED, 2 PAID, 3 ACCEPTED, 4 READY, 5 OFFER_CREATED).
	var eventSeq int
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT event_seq FROM orders WHERE id = $1`, created.ID).Scan(&eventSeq))
	require.Equal(t, 5, eventSeq)
}
