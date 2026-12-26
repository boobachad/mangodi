package integration_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/domain"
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

func TestCancelUnassignedOrderExpiresPendingOffers(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 1, 1, 1, 2, 12.9716, 77.5946)

	orderID := uuid.New()
	offerID := uuid.New()
	_, err := stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 18000, '[]'::jsonb, 12.9816, 77.6046, 4, clock_timestamp(), clock_timestamp())
	`, orderID, actors.Customers[0].ID, actors.Restaurants[0].ID)
	require.NoError(t, err)
	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() + INTERVAL '30 seconds')
	`, offerID, orderID, actors.Riders[0].ID)
	require.NoError(t, err)

	code, _, raw := stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", orderID), actors.Restaurants[0].Token, nil, map[string]string{"status": "CANCELLED"})
	require.Equal(t, http.StatusOK, code, "cancel failed: %s", string(raw))

	var orderStatus, offerStatus string
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT status FROM orders WHERE id = $1`, orderID).Scan(&orderStatus))
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT status FROM dispatch_offers WHERE id = $1`, offerID).Scan(&offerStatus))
	require.Equal(t, "CANCELLED", orderStatus)
	require.Equal(t, "EXPIRED", offerStatus, "unassigned READY -> CANCELLED must unconditionally expire PENDING offers")
}

func TestRedisTime60sOfflineCutoffAndChunkedPrune(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 2, 1, 0, 2, 12.9716, 77.5946)
	staleID := actors.Riders[0].ID
	freshID := actors.Riders[1].ID

	// Ingest fresh ping via HTTP (including timestamp so riders:client_ts is populated for both).
	nowMs := time.Now().UnixMilli()
	code, _, _ := stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/location", staleID), actors.Riders[0].Token, nil, map[string]any{
		"lat": 12.9716, "lng": 77.5946, "timestamp": nowMs,
	})
	require.Equal(t, http.StatusOK, code)
	code, _, _ = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/location", freshID), actors.Riders[1].Token, nil, map[string]any{
		"lat": 12.9720, "lng": 77.5950, "timestamp": nowMs,
	})
	require.Equal(t, http.StatusOK, code)

	// Backdate staleID in riders:seen to Redis TIME - 75s.
	srvTime, err := stack.redis.Time(t.Context()).Result()
	require.NoError(t, err)
	require.NoError(t, stack.redis.ZAdd(t.Context(), domain.RedisKeyRidersSeen, redis.Z{
		Score:  float64(srvTime.Unix() - 75),
		Member: staleID.String(),
	}).Err())

	nearby, err := stack.locSvc.FindNearbyOnline(t.Context(), 12.9716, 77.5946, 5.0)
	require.NoError(t, err)
	require.Len(t, nearby, 1)
	require.Equal(t, freshID, nearby[0].RiderID)

	// Verify staleID was pruned from ALL 3 Redis structures: riders:seen, riders:geo, and riders:client_ts.
	_, err = stack.redis.ZScore(t.Context(), domain.RedisKeyRidersSeen, staleID.String()).Result()
	require.ErrorIs(t, err, redis.Nil, "stale rider must be removed from riders:seen")

	pos, err := stack.redis.GeoPos(t.Context(), domain.RedisKeyRidersGeo, staleID.String()).Result()
	require.NoError(t, err)
	require.Len(t, pos, 1)
	require.Nil(t, pos[0], "stale rider must be removed from riders:geo")

	exists, err := stack.redis.HExists(t.Context(), domain.RedisKeyRidersClientTS, staleID.String()).Result()
	require.NoError(t, err)
	require.False(t, exists, "stale rider must be removed from riders:client_ts")
}

func TestRateLimitPerActorIsolation(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false, rateLimitAPIRPM: 600})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 0, 1, 2, 2, 12.9716, 77.5946)

	// Seed one order per customer so /api/support/ask returns 200.
	orderIDs := make([]string, 2)
	for i := range 2 {
		code, _, raw := stack.doJSON(t, http.MethodPost, "/api/orders", actors.Customers[i].Token, map[string]string{
			"Idempotency-Key": "rl-order-" + strconv.Itoa(i),
		}, map[string]any{
			"restaurant_id": actors.Restaurants[0].ID.String(),
			"items":         []map[string]any{{"name": "tea", "qty": 1, "price": 50}},
			"total":         50,
			"dropoff":       map[string]float64{"lat": 12.98, "lng": 77.60},
		})
		require.Equal(t, http.StatusCreated, code)
		var out struct {
			ID string `json:"id"`
		}
		require.NoError(t, json.Unmarshal(raw, &out))
		orderIDs[i] = out.ID
	}

	// Exhaust 30 req/min support rate limit for Customer 0.
	for i := range 30 {
		code, _, raw := stack.doJSON(t, http.MethodPost, "/api/support/ask", actors.Customers[0].Token, nil, map[string]any{
			"order_id": orderIDs[0],
			"question": "Status?",
		})
		require.Equal(t, http.StatusOK, code, "request %d failed: %s", i+1, string(raw))
	}

	// 31st request for Customer 0 on support must return 429 RATE_LIMITED with Retry-After.
	code, hdr, raw := stack.doJSON(t, http.MethodPost, "/api/support/ask", actors.Customers[0].Token, nil, map[string]any{
		"order_id": orderIDs[0],
		"question": "Status again?",
	})
	require.Equal(t, http.StatusTooManyRequests, code)
	require.NotEmpty(t, hdr.Get("Retry-After"))
	var rlErr apiErrorEnvelope
	require.NoError(t, json.Unmarshal(raw, &rlErr))
	require.Equal(t, "RATE_LIMITED", rlErr.Error.Code)

	// Isolation 1: Customer 1's /api/support/ask is unaffected.
	code, _, _ = stack.doJSON(t, http.MethodPost, "/api/support/ask", actors.Customers[1].Token, nil, map[string]any{
		"order_id": orderIDs[1],
		"question": "Status?",
	})
	require.Equal(t, http.StatusOK, code)

	// Isolation 2: Customer 0's standard API bucket (600 req/min) is unaffected.
	code, _, _ = stack.doJSON(t, http.MethodGet, "/api/orders/"+orderIDs[0], actors.Customers[0].Token, nil, nil)
	require.Equal(t, http.StatusOK, code)
}

func TestForeignRiderOfferAcceptHijack(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 2, 1, 1, 2, 12.9716, 77.5946)
	riderA, riderB := actors.Riders[0], actors.Riders[1]
	nowMs := time.Now().UnixMilli()
	for _, r := range actors.Riders {
		code, _, raw := stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/location", r.ID), r.Token, nil, map[string]any{
			"lat": 12.9716, "lng": 77.5946, "timestamp": nowMs,
		})
		require.Equal(t, http.StatusOK, code, string(raw))
	}

	orderID := uuid.New()
	offerID := uuid.New()
	_, err := stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 18000, '[]'::jsonb, 12.9816, 77.6046, 4, clock_timestamp(), clock_timestamp())
	`, orderID, actors.Customers[0].ID, actors.Restaurants[0].ID)
	require.NoError(t, err)
	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() + INTERVAL '30 seconds')
	`, offerID, orderID, riderA.ID)
	require.NoError(t, err)

	// Path 1: wrong URL rider (Rider B calling Rider A's accept URL) -> 403 FORBIDDEN.
	code, _, raw := stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/offers/%s/accept", riderA.ID, offerID), riderB.Token, nil, nil)
	require.Equal(t, http.StatusForbidden, code, string(raw))
	{
		var errEnv apiErrorEnvelope
		require.NoError(t, json.Unmarshal(raw, &errEnv))
		require.Equal(t, "FORBIDDEN", errEnv.Error.Code)
	}

	code, _, raw = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/offers/%s/accept", riderB.ID, offerID), riderB.Token, nil, nil)
	require.Equal(t, http.StatusForbidden, code, string(raw))
	{
		var errEnv apiErrorEnvelope
		require.NoError(t, json.Unmarshal(raw, &errEnv))
		require.Equal(t, "FORBIDDEN", errEnv.Error.Code)
	}

	srvTime, err := stack.redis.Time(t.Context()).Result()
	require.NoError(t, err)
	require.NoError(t, stack.redis.ZAdd(t.Context(), domain.RedisKeyRidersSeen, redis.Z{
		Score:  float64(srvTime.Unix() - 120),
		Member: riderB.ID.String(),
	}).Err())
	code, _, raw = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/offers/%s/accept", riderB.ID, offerID), riderB.Token, nil, nil)
	require.Equal(t, http.StatusForbidden, code, string(raw))
	{
		var errEnv apiErrorEnvelope
		require.NoError(t, json.Unmarshal(raw, &errEnv))
		require.Equal(t, "FORBIDDEN", errEnv.Error.Code)
	}

	var offerStatus string
	var assignedRider *uuid.UUID
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT status FROM dispatch_offers WHERE id = $1`, offerID).Scan(&offerStatus))
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT rider_id FROM orders WHERE id = $1`, orderID).Scan(&assignedRider))
	require.Equal(t, "PENDING", offerStatus)
	require.Nil(t, assignedRider)

	code, _, raw = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/offers/%s/accept", riderA.ID, offerID), riderA.Token, nil, nil)
	require.Equal(t, http.StatusOK, code, string(raw))

	var finalOfferStatus string
	var finalAssignedRider uuid.UUID
	var finalActiveOrders int
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT status FROM dispatch_offers WHERE id = $1`, offerID).Scan(&finalOfferStatus))
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT rider_id FROM orders WHERE id = $1`, orderID).Scan(&finalAssignedRider))
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT active_orders FROM riders WHERE id = $1`, riderA.ID).Scan(&finalActiveOrders))
	require.Equal(t, "ACCEPTED", finalOfferStatus)
	require.Equal(t, riderA.ID, finalAssignedRider)
	require.Equal(t, 1, finalActiveOrders)
}

func TestHighConcurrencyDispatchAndPruneVsPingRace(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 100, 10, 50, 2, 12.9716, 77.5946)
	nowMs := time.Now().UnixMilli()
	for i, r := range actors.Riders {
		_, err := stack.locSvc.IngestLocation(t.Context(), r.ID, domain.Coords{
			Lat: 12.9716 + float64(i%10)*0.001,
			Lng: 77.5946 + float64(i/10)*0.001,
		}, true, nowMs)
		require.NoError(t, err)
	}

	orderIDs := seedReadyOrdersBulk(t, stack, actors, 300)
	offerPairs := seedPendingOffersRoundRobin(t, stack, orderIDs, actors)
	acceptOffersConcurrently(t, stack, offerPairs, actors)
	assertZeroDispatchViolations(t, stack)

	runPruneVsPingRace(t, stack, actors)
}

type offerAcceptPair struct {
	offerID  uuid.UUID
	riderIdx int
}

func seedReadyOrdersBulk(t *testing.T, stack *integrationStack, actors seededActorsResp, count int) []uuid.UUID {
	t.Helper()
	ids := make([]uuid.UUID, count)
	for i := range count {
		ids[i] = uuid.New()
		_, err := stack.pools.API.Exec(t.Context(), `
			INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at)
			VALUES ($1, $2, $3, 'READY', 'PAID', 15000, '[]'::jsonb, $4, $5, 3, clock_timestamp(), clock_timestamp())
		`, ids[i], actors.Customers[i%len(actors.Customers)].ID, actors.Restaurants[i%len(actors.Restaurants)].ID,
			12.9800+float64(i%20)*0.0005, 77.6000+float64(i%15)*0.0005)
		require.NoError(t, err)
	}
	return ids
}

func seedPendingOffersRoundRobin(t *testing.T, stack *integrationStack, orderIDs []uuid.UUID, actors seededActorsResp) []offerAcceptPair {
	t.Helper()
	pairs := make([]offerAcceptPair, 0, len(actors.Riders))
	for i := range len(actors.Riders) {
		offerID := uuid.New()
		_, err := stack.pools.API.Exec(t.Context(), `
			INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
			VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() + INTERVAL '60 seconds')
		`, offerID, orderIDs[i], actors.Riders[i].ID)
		require.NoError(t, err)
		pairs = append(pairs, offerAcceptPair{offerID: offerID, riderIdx: i})
	}
	return pairs
}

func acceptOffersConcurrently(t *testing.T, stack *integrationStack, pairs []offerAcceptPair, actors seededActorsResp) {
	t.Helper()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, pair := range pairs {
		for range 3 {
			wg.Add(1)
			go func(p offerAcceptPair) {
				defer wg.Done()
				<-start
				r := actors.Riders[p.riderIdx]
				code, _, _, err := stack.doJSONErr(t.Context(), http.MethodPost,
					fmt.Sprintf("/api/riders/%s/offers/%s/accept", r.ID, p.offerID), r.Token, nil, nil)
				assert.NoError(t, err)
				assert.Contains(t, []int{http.StatusOK, http.StatusConflict}, code)
			}(pair)
		}
	}
	close(start)
	wg.Wait()
}

func assertZeroDispatchViolations(t *testing.T, stack *integrationStack) {
	t.Helper()
	var doubleAssigned, capViolations, acceptedCount int
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `
		SELECT COUNT(*) FROM (
			SELECT order_id FROM dispatch_offers WHERE status = 'ACCEPTED' GROUP BY order_id HAVING COUNT(*) > 1
		) dup
	`).Scan(&doubleAssigned))
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `
		SELECT COUNT(*) FROM riders WHERE active_orders > capacity OR active_orders < 0
	`).Scan(&capViolations))
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `
		SELECT COUNT(*) FROM dispatch_offers WHERE status = 'ACCEPTED'
	`).Scan(&acceptedCount))
	require.Equal(t, 0, doubleAssigned, "must have zero double-assigned orders")
	require.Equal(t, 0, capViolations, "must have zero rider capacity violations")
	require.Equal(t, 100, acceptedCount, "each of the 100 pending offers must be accepted exactly once")
}

func runPruneVsPingRace(t *testing.T, stack *integrationStack, actors seededActorsResp) {
	t.Helper()
	srvTime, err := stack.redis.Time(t.Context()).Result()
	require.NoError(t, err)
	for i := range 50 {
		riderKey := actors.Riders[i].ID.String()
		require.NoError(t, stack.redis.ZAdd(t.Context(), domain.RedisKeyRidersSeen, redis.Z{
			Score:  float64(srvTime.Unix() - 120),
			Member: riderKey,
		}).Err())
		require.NoError(t, stack.redis.HSet(t.Context(), domain.RedisKeyRidersClientTS, riderKey, srvTime.UnixMilli()-120000).Err())
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			<-start
			_, pruneErr := stack.locSvc.PruneStaleRiders(t.Context())
			assert.NoError(t, pruneErr)
		})
	}
	nowMs := time.Now().UnixMilli()
	for i := 50; i < 100; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			_, pingErr := stack.locSvc.IngestLocation(t.Context(), actors.Riders[idx].ID, domain.Coords{
				Lat: 12.9750,
				Lng: 77.5980,
			}, true, nowMs+int64(idx))
			assert.NoError(t, pingErr)
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range 50 {
		riderKey := actors.Riders[i].ID.String()
		_, seenErr := stack.redis.ZScore(t.Context(), domain.RedisKeyRidersSeen, riderKey).Result()
		require.ErrorIs(t, seenErr, redis.Nil, "stale rider %d must be pruned from riders:seen", i)
		_, geoErr := stack.redis.ZScore(t.Context(), domain.RedisKeyRidersGeo, riderKey).Result()
		require.ErrorIs(t, geoErr, redis.Nil, "stale rider %d must be pruned from riders:geo", i)
		exists, tsErr := stack.redis.HExists(t.Context(), domain.RedisKeyRidersClientTS, riderKey).Result()
		require.NoError(t, tsErr)
		require.False(t, exists, "stale rider %d must be pruned from riders:client_ts", i)
	}
	for i := 50; i < 100; i++ {
		online, err := stack.locSvc.IsRiderOnline(t.Context(), actors.Riders[i].ID)
		require.NoError(t, err)
		require.True(t, online, "fresh rider %d must not be lost during concurrent prune", i)
	}
}
