package integration_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/domain"
)

type apiErrorEnvelope struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
		Details []any  `json:"details"`
	} `json:"error"`
}

func TestContractIngressHeadersAndOriginVerify(t *testing.T) {
	// ORIGIN_VERIFY_SECRET unset -> requests pass without header; Cache-Control: no-store & chi 404/405 envelope hold.
	t.Run("origin_verify_disabled", func(t *testing.T) {
		stackOff := startStack(t, stackOpts{originVerifySecret: ""})
		defer stackOff.closeAndAssertNoLeaks(t)

		code, hdr, raw := stackOff.doJSON(t, http.MethodGet, "/healthz", "", nil, nil)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, "no-store", hdr.Get("Cache-Control"))
		require.Contains(t, string(raw), `"status":"ok"`)

		code, hdr, raw = stackOff.doJSON(t, http.MethodGet, "/api/does-not-exist", "", nil, nil)
		require.Equal(t, http.StatusNotFound, code)
		require.Equal(t, "no-store", hdr.Get("Cache-Control"))
		var err404 apiErrorEnvelope
		require.NoError(t, json.Unmarshal(raw, &err404))
		require.Equal(t, "NOT_FOUND", err404.Error.Code)

		code, hdr, raw = stackOff.doJSON(t, http.MethodDelete, "/healthz", "", nil, nil)
		require.Equal(t, http.StatusMethodNotAllowed, code)
		require.Equal(t, "no-store", hdr.Get("Cache-Control"))
		var err405 apiErrorEnvelope
		require.NoError(t, json.Unmarshal(raw, &err405))
		require.Equal(t, "METHOD_NOT_ALLOWED", err405.Error.Code)
	})

	// ORIGIN_VERIFY_SECRET set -> missing/wrong header rejected with 403; matching header accepted; loopback /healthz allowed.
	t.Run("origin_verify_enabled", func(t *testing.T) {
		stackOn := startStack(t, stackOpts{originVerifySecret: "cf-origin-secret-xyz"})
		defer stackOn.closeAndAssertNoLeaks(t)

		code, _, raw := stackOn.doJSON(t, http.MethodGet, "/api/does-not-exist", "", nil, nil)
		require.Equal(t, http.StatusForbidden, code)
		var err403 apiErrorEnvelope
		require.NoError(t, json.Unmarshal(raw, &err403))
		require.Equal(t, "FORBIDDEN", err403.Error.Code)

		code, _, _ = stackOn.doJSON(t, http.MethodGet, "/api/does-not-exist", "", map[string]string{"X-Origin-Verify": "cf-origin-secret-xyz"}, nil)
		require.Equal(t, http.StatusNotFound, code)

		// Loopback /healthz bypasses X-Origin-Verify for Docker HEALTHCHECK.
		code, _, _ = stackOn.doJSON(t, http.MethodGet, "/healthz", "", nil, nil)
		require.Equal(t, http.StatusOK, code)
	})
}

func TestEvalActorsPrecisionAndNearestRider(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: true})
	defer stack.closeAndAssertNoLeaks(t)

	const nearLat, nearLng = 12.9716, 77.5946
	status, _, raw := stack.doJSON(t, http.MethodPost, "/api/eval/actors", "", nil, map[string]any{
		"riders":         2,
		"restaurants":    2,
		"customers":      0,
		"rider_capacity": 2,
		"near":           map[string]float64{"lat": nearLat, "lng": nearLng},
	})
	require.Equal(t, http.StatusCreated, status)
	// Verify empty customers slice serializes as [] (never null).
	require.Contains(t, string(raw), `"customers":[]`)

	var seeded seededActorsResp
	require.NoError(t, json.Unmarshal(raw, &seeded))
	require.Len(t, seeded.Restaurants, 2)
	require.Len(t, seeded.Riders, 2)

	// Verify restaurants[0] persisted in Postgres at exact near (0 jitter).
	var r0Lat, r0Lng float64
	err := stack.pools.API.QueryRow(t.Context(), `SELECT lat, lng FROM restaurants WHERE id = $1`, seeded.Restaurants[0].ID).Scan(&r0Lat, &r0Lng)
	require.NoError(t, err)
	require.InDelta(t, nearLat, r0Lat, 1e-9, "restaurants[0] must be at exact near lat")
	require.InDelta(t, nearLng, r0Lng, 1e-9, "restaurants[0] must be at exact near lng")

	// Seed 1 customer and pin Rider 0 at exact restaurant[0] and Rider 1 ~1.1km away.
	custSeed := stack.seedActors(t, 0, 0, 1, 2, nearLat, nearLng)
	code, _, _ := stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/location", seeded.Riders[0].ID), seeded.Riders[0].Token, nil, map[string]any{
		"lat": nearLat, "lng": nearLng,
	})
	require.Equal(t, http.StatusOK, code)
	code, _, _ = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/location", seeded.Riders[1].ID), seeded.Riders[1].Token, nil, map[string]any{
		"lat": nearLat + 0.01, "lng": nearLng,
	})
	require.Equal(t, http.StatusOK, code)

	// Create, pay, accept, and mark order READY -> nearest rider (Riders[0]) must get the offer.
	code, _, orderRaw := stack.doJSON(t, http.MethodPost, "/api/orders", custSeed.Customers[0].Token, map[string]string{
		"Idempotency-Key": "nearest-rider-order-1",
	}, map[string]any{
		"restaurant_id": seeded.Restaurants[0].ID.String(),
		"items":         []map[string]any{{"name": "dosa", "qty": 1, "price": 150}},
		"total":         150,
		"dropoff":       map[string]float64{"lat": 12.9816, "lng": 77.6046},
	})
	require.Equal(t, http.StatusCreated, code)
	var created struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(orderRaw, &created))

	whPayload := []byte(fmt.Sprintf(`{"id":"evt-near-1","type":"payment.succeeded","data":{"order_id":"%s","amount":150}}`, created.ID))
	sig := signWebhook(testWebhookSecret, time.Now().Unix(), whPayload)
	code, _, _ = stack.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{"X-Signature": sig}, whPayload)
	require.Equal(t, http.StatusOK, code)

	code, _, _ = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", created.ID), seeded.Restaurants[0].Token, nil, map[string]string{"status": "ACCEPTED"})
	require.Equal(t, http.StatusOK, code)
	code, _, _ = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", created.ID), seeded.Restaurants[0].Token, nil, map[string]string{"status": "READY"})
	require.Equal(t, http.StatusOK, code)

	// Wait for River DispatchOrderWorker to offer to exact nearest rider (Riders[0]).
	var offeredRider uuid.UUID
	require.Eventually(t, func() bool {
		qErr := stack.pools.API.QueryRow(t.Context(), `
			SELECT rider_id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'
		`, created.ID).Scan(&offeredRider)
		return qErr == nil
	}, 5*time.Second, 50*time.Millisecond)
	require.Equal(t, seeded.Riders[0].ID, offeredRider, "nearest rider at exact near must be offered first")
}

func TestOrdersAliasesNumericTotalAndLifecycleGuards(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 1, 1, 1, 2, 12.9716, 77.5946)
	adminTok, err := stack.authSvc.IssueToken(uuid.New(), domain.RoleAdmin, time.Hour)
	require.NoError(t, err)

	// Create order using common aliases (item_id, quantity, unit_price, delivery_location).
	code, hdr, raw := stack.doJSON(t, http.MethodPost, "/api/orders", actors.Customers[0].Token, map[string]string{
		"Idempotency-Key": "alias-order-key",
	}, map[string]any{
		"restaurant_id":     actors.Restaurants[0].ID.String(),
		"items":             []map[string]any{{"item_id": "idli", "quantity": 2, "unit_price": 125.25}},
		"total":             250.5,
		"delivery_location": map[string]float64{"lat": 12.9816, "lng": 77.6046},
	})
	require.Equal(t, http.StatusCreated, code, "create order failed: %s", string(raw))
	require.Equal(t, "no-store", hdr.Get("Cache-Control"))

	// Assert total is a JSON number (not a quoted string).
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var created map[string]any
	require.NoError(t, dec.Decode(&created))
	totalNum, ok := created["total"].(json.Number)
	require.True(t, ok, "total must serialize as a JSON number, got %T (%v)", created["total"], created["total"])
	require.Equal(t, "250.5", totalNum.String())

	orderID, ok := created["id"].(string)
	require.True(t, ok)

	// Assert persisted total_scaled == 25050 in Postgres.
	var totalScaled int64
	err = stack.pools.API.QueryRow(t.Context(), `SELECT total_scaled FROM orders WHERE id = $1`, orderID).Scan(&totalScaled)
	require.NoError(t, err)
	require.Equal(t, int64(25050), totalScaled)

	// Unpaid PLACED -> ACCEPTED must return 409 PAYMENT_REQUIRED.
	code, _, raw = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", orderID), actors.Restaurants[0].Token, nil, map[string]string{"status": "ACCEPTED"})
	require.Equal(t, http.StatusConflict, code)
	var payErr apiErrorEnvelope
	require.NoError(t, json.Unmarshal(raw, &payErr))
	require.Equal(t, "PAYMENT_REQUIRED", payErr.Error.Code)

	// Pay via signed webhook using copied JSON number total.
	whBody := []byte(fmt.Sprintf(`{"id":"evt-pay-1","type":"payment.succeeded","data":{"order_id":"%s","amount":%s}}`, orderID, totalNum.String()))
	sig := signWebhook(testWebhookSecret, time.Now().Unix(), whBody)
	code, _, _ = stack.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{"X-Signature": sig}, whBody)
	require.Equal(t, http.StatusOK, code)

	// Advance PLACED -> ACCEPTED -> READY.
	code, _, _ = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", orderID), actors.Restaurants[0].Token, nil, map[string]string{"status": "ACCEPTED"})
	require.Equal(t, http.StatusOK, code)
	code, _, _ = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", orderID), actors.Restaurants[0].Token, nil, map[string]string{"status": "READY"})
	require.Equal(t, http.StatusOK, code)

	// Unassigned READY -> PICKED_UP MUST fail with 409 for BOTH rider AND admin.
	code, _, _ = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", orderID), actors.Riders[0].Token, nil, map[string]string{"status": "PICKED_UP"})
	require.Equal(t, http.StatusConflict, code)
	code, _, raw = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", orderID), adminTok, nil, map[string]string{"status": "PICKED_UP"})
	require.Equal(t, http.StatusConflict, code)
	var stateErr apiErrorEnvelope
	require.NoError(t, json.Unmarshal(raw, &stateErr))
	require.Equal(t, "INVALID_STATE_TRANSITION", stateErr.Error.Code)

	// Verify Postgres row remained READY with rider_id IS NULL.
	var dbStatus string
	var dbRider *uuid.UUID
	err = stack.pools.API.QueryRow(t.Context(), `SELECT status, rider_id FROM orders WHERE id = $1`, orderID).Scan(&dbStatus, &dbRider)
	require.NoError(t, err)
	require.Equal(t, "READY", dbStatus)
	require.Nil(t, dbRider)
}

func TestOrdersIdempotency20WayRace(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 0, 1, 1, 2, 12.9716, 77.5946)
	payload := map[string]any{
		"restaurant_id": actors.Restaurants[0].ID.String(),
		"items":         []map[string]any{{"name": "biryani", "qty": 1, "price": 320}},
		"total":         320,
		"dropoff":       map[string]float64{"lat": 12.98, "lng": 77.60},
	}

	const workers = 20
	start := make(chan struct{})
	var wg sync.WaitGroup
	ids := make([]string, workers)
	codes := make([]int, workers)

	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			code, _, raw, reqErr := stack.doJSONErr(t.Context(), http.MethodPost, "/api/orders", actors.Customers[0].Token, map[string]string{
				"Idempotency-Key": "race-idem-key-20",
			}, payload)
			assert.NoError(t, reqErr)
			codes[idx] = code
			var out struct {
				ID string `json:"id"`
			}
			if json.Unmarshal(raw, &out) == nil {
				ids[idx] = out.ID
			}
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range workers {
		require.Equal(t, http.StatusCreated, codes[i])
		require.NotEmpty(t, ids[i])
		require.Equal(t, ids[0], ids[i], "all 20 idempotent replays must return identical order id")
	}

	// Verify persisted DB count == 1.
	var orderCount, idemCount int
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM orders`).Scan(&orderCount))
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM idempotency_keys`).Scan(&idemCount))
	require.Equal(t, 1, orderCount)
	require.Equal(t, 1, idemCount)

	// Reusing the same Idempotency-Key with a different payload must return 422 IDEMPOTENCY_MISMATCH.
	diffPayload := map[string]any{
		"restaurant_id": actors.Restaurants[0].ID.String(),
		"items":         []map[string]any{{"name": "biryani", "qty": 2, "price": 320}},
		"total":         640,
		"dropoff":       map[string]float64{"lat": 12.98, "lng": 77.60},
	}
	code, _, raw := stack.doJSON(t, http.MethodPost, "/api/orders", actors.Customers[0].Token, map[string]string{
		"Idempotency-Key": "race-idem-key-20",
	}, diffPayload)
	require.Equal(t, http.StatusUnprocessableEntity, code)
	var mismatchErr apiErrorEnvelope
	require.NoError(t, json.Unmarshal(raw, &mismatchErr))
	require.Equal(t, "IDEMPOTENCY_MISMATCH", mismatchErr.Error.Code)
}

func TestPaymentsWebhookSecurityAndConcurrentDuplicates(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 0, 1, 1, 2, 12.9716, 77.5946)

	// Malformed JSON with forged signature -> 401 BEFORE JSON parsing.
	code, _, _ := stack.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": fmt.Sprintf("t=%d,v1=deadbeef", time.Now().Unix()),
	}, []byte(`{malformed-json`))
	require.Equal(t, http.StatusUnauthorized, code)

	// Valid HMAC with stale timestamp (301s old) -> 401 WEBHOOK_TIMESTAMP_EXPIRED.
	staleBody := []byte(`{"id":"evt-stale","type":"payment.succeeded","data":{"order_id":"00000000-0000-0000-0000-000000000001","amount":100}}`)
	staleSig := signWebhook(testWebhookSecret, time.Now().Unix()-301, staleBody)
	code, _, raw := stack.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{"X-Signature": staleSig}, staleBody)
	require.Equal(t, http.StatusUnauthorized, code)
	var staleErr apiErrorEnvelope
	require.NoError(t, json.Unmarshal(raw, &staleErr))
	require.Equal(t, "WEBHOOK_TIMESTAMP_EXPIRED", staleErr.Error.Code)

	// Valid HMAC for missing order_id -> 404 NOT_FOUND (SQLSTATE 23503 mapped, zero 500).
	missingBody := []byte(fmt.Sprintf(`{"id":"evt-missing","type":"payment.succeeded","data":{"order_id":"%s","amount":100}}`, uuid.New().String()))
	missingSig := signWebhook(testWebhookSecret, time.Now().Unix(), missingBody)
	code, _, raw = stack.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{"X-Signature": missingSig}, missingBody)
	require.Equal(t, http.StatusNotFound, code)
	var notFoundErr apiErrorEnvelope
	require.NoError(t, json.Unmarshal(raw, &notFoundErr))
	require.Equal(t, "NOT_FOUND", notFoundErr.Error.Code)

	// Create real order and fire 10 concurrent duplicate webhooks behind start barrier.
	code, _, orderRaw := stack.doJSON(t, http.MethodPost, "/api/orders", actors.Customers[0].Token, map[string]string{
		"Idempotency-Key": "wh-dup-order",
	}, map[string]any{
		"restaurant_id": actors.Restaurants[0].ID.String(),
		"items":         []map[string]any{{"name": "poha", "qty": 1, "price": 90}},
		"total":         90,
		"dropoff":       map[string]float64{"lat": 12.98, "lng": 77.60},
	})
	require.Equal(t, http.StatusCreated, code)
	var created struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(orderRaw, &created))

	validBody := []byte(fmt.Sprintf(`{"id":"evt-dup-1","type":"payment.succeeded","data":{"order_id":"%s","amount":90}}`, created.ID))
	validSig := signWebhook(testWebhookSecret, time.Now().Unix(), validBody)

	const dupWorkers = 10
	start := make(chan struct{})
	var wg sync.WaitGroup
	dupCodes := make([]int, dupWorkers)
	for i := range dupWorkers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			c, _, _, reqErr := stack.doJSONErr(t.Context(), http.MethodPost, "/api/payments/webhook", "", map[string]string{"X-Signature": validSig}, validBody)
			assert.NoError(t, reqErr)
			dupCodes[idx] = c
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range dupWorkers {
		assert.Equal(t, http.StatusOK, dupCodes[i])
	}

	var payEventCount, orderEventSeq int
	var payStatus string
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM payment_events WHERE event_id = 'evt-dup-1'`).Scan(&payEventCount))
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT payment_status, event_seq FROM orders WHERE id = $1`, created.ID).Scan(&payStatus, &orderEventSeq))
	require.Equal(t, 1, payEventCount)
	require.Equal(t, "PAID", payStatus)
	require.Equal(t, 2, orderEventSeq, "ORDER_PLACED=1, PAYMENT_SUCCEEDED=2")
}

func TestConcurrentWebhookVsCancel(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 0, 1, 1, 2, 12.9716, 77.5946)
	const iterations = 25

	for i := range iterations {
		code, _, raw := stack.doJSON(t, http.MethodPost, "/api/orders", actors.Customers[0].Token, map[string]string{
			"Idempotency-Key": fmt.Sprintf("wh-cancel-race-%d", i),
		}, map[string]any{
			"restaurant_id": actors.Restaurants[0].ID.String(),
			"items":         []map[string]any{{"name": "dosa", "qty": 1, "price": 120}},
			"total":         120,
			"dropoff":       map[string]float64{"lat": 12.98, "lng": 77.60},
		})
		require.Equal(t, http.StatusCreated, code, string(raw))
		var created struct {
			ID string `json:"id"`
		}
		require.NoError(t, json.Unmarshal(raw, &created))

		whBody := []byte(fmt.Sprintf(`{"id":"evt-cancel-race-%d","type":"payment.succeeded","data":{"order_id":"%s","amount":120}}`, i, created.ID))
		whSig := signWebhook(testWebhookSecret, time.Now().Unix(), whBody)

		start := make(chan struct{})
		var wg sync.WaitGroup
		var whCode, cancelCode int
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			c, _, _, err := stack.doJSONErr(t.Context(), http.MethodPost, "/api/payments/webhook", "", map[string]string{"X-Signature": whSig}, whBody)
			assert.NoError(t, err)
			whCode = c
		}()
		go func() {
			defer wg.Done()
			<-start
			c, _, _, err := stack.doJSONErr(t.Context(), http.MethodPost, fmt.Sprintf("/api/orders/%s/status", created.ID),
				actors.Customers[0].Token, nil, map[string]string{"status": "CANCELLED"})
			assert.NoError(t, err)
			cancelCode = c
		}()
		close(start)
		wg.Wait()

		require.Equal(t, http.StatusOK, whCode)
		require.Equal(t, http.StatusOK, cancelCode)

		var status, payStatus string
		var payEvents int
		require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT status, payment_status FROM orders WHERE id = $1`, created.ID).Scan(&status, &payStatus))
		require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM payment_events WHERE order_id = $1`, created.ID).Scan(&payEvents))
		require.Equal(t, "CANCELLED", status)
		require.Equal(t, "REFUND_REQUIRED", payStatus)
		require.Equal(t, 1, payEvents)
	}
}

func TestConcurrentConflictingIdempotencyKey(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 0, 1, 1, 2, 12.9716, 77.5946)
	payloadA := map[string]any{
		"restaurant_id": actors.Restaurants[0].ID.String(),
		"items":         []map[string]any{{"name": "biryani", "qty": 1, "price": 320}},
		"total":         320,
		"dropoff":       map[string]float64{"lat": 12.98, "lng": 77.60},
	}
	payloadB := map[string]any{
		"restaurant_id": actors.Restaurants[0].ID.String(),
		"items":         []map[string]any{{"name": "biryani", "qty": 2, "price": 320}},
		"total":         640,
		"dropoff":       map[string]float64{"lat": 12.98, "lng": 77.60},
	}

	const totalWorkers = 20
	codes := make([]int, totalWorkers)
	ids := make([]string, totalWorkers)
	errCodes := make([]string, totalWorkers)

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range totalWorkers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload := payloadA
			if idx >= 10 {
				payload = payloadB
			}
			<-start
			c, _, raw, err := stack.doJSONErr(t.Context(), http.MethodPost, "/api/orders", actors.Customers[0].Token, map[string]string{
				"Idempotency-Key": "conflict-race-key-20",
			}, payload)
			assert.NoError(t, err)
			codes[idx] = c
			if c == http.StatusCreated {
				var out struct {
					ID string `json:"id"`
				}
				if json.Unmarshal(raw, &out) == nil {
					ids[idx] = out.ID
				}
			} else {
				var env apiErrorEnvelope
				if json.Unmarshal(raw, &env) == nil {
					errCodes[idx] = env.Error.Code
				}
			}
		}(i)
	}
	close(start)
	wg.Wait()

	createdCount, mismatchCount := 0, 0
	var winningID string
	for i := range totalWorkers {
		switch codes[i] {
		case http.StatusCreated:
			createdCount++
			if winningID == "" {
				winningID = ids[i]
			}
			require.Equal(t, winningID, ids[i])
		case http.StatusUnprocessableEntity:
			mismatchCount++
			require.Equal(t, "IDEMPOTENCY_MISMATCH", errCodes[i])
		default:
			t.Fatalf("unexpected HTTP status %d", codes[i])
		}
	}
	require.Equal(t, 10, createdCount)
	require.Equal(t, 10, mismatchCount)

	var orderCount int
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM orders`).Scan(&orderCount))
	require.Equal(t, 1, orderCount)
}

func TestConcurrentWebhookContention(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 0, 1, 1, 2, 12.9716, 77.5946)
	createOrder := func(key string) string {
		code, _, raw := stack.doJSON(t, http.MethodPost, "/api/orders", actors.Customers[0].Token, map[string]string{
			"Idempotency-Key": key,
		}, map[string]any{
			"restaurant_id": actors.Restaurants[0].ID.String(),
			"items":         []map[string]any{{"name": "idli", "qty": 1, "price": 100}},
			"total":         100,
			"dropoff":       map[string]float64{"lat": 12.98, "lng": 77.60},
		})
		require.Equal(t, http.StatusCreated, code, string(raw))
		var out struct {
			ID string `json:"id"`
		}
		require.NoError(t, json.Unmarshal(raw, &out))
		return out.ID
	}

	// Part 1: 20 parallel distinct event_ids on 1 order -> 1 applied, 19 duplicate:true, 1 payment_events row.
	order1 := createOrder("wh-contention-distinct")
	const n = 20
	dups := make([]bool, n)
	start1 := make(chan struct{})
	var wg1 sync.WaitGroup
	for i := range n {
		wg1.Add(1)
		go func(idx int) {
			defer wg1.Done()
			body := []byte(fmt.Sprintf(`{"id":"evt-distinct-%d","type":"payment.succeeded","data":{"order_id":"%s","amount":100}}`, idx, order1))
			sig := signWebhook(testWebhookSecret, time.Now().Unix(), body)
			<-start1
			c, _, raw, err := stack.doJSONErr(t.Context(), http.MethodPost, "/api/payments/webhook", "", map[string]string{"X-Signature": sig}, body)
			assert.NoError(t, err)
			assert.Equal(t, http.StatusOK, c)
			var resp struct {
				Duplicate bool `json:"duplicate"`
			}
			if assert.NoError(t, json.Unmarshal(raw, &resp)) {
				dups[idx] = resp.Duplicate
			}
		}(i)
	}
	close(start1)
	wg1.Wait()

	applied, dupCount := 0, 0
	for _, d := range dups {
		if d {
			dupCount++
		} else {
			applied++
		}
	}
	require.Equal(t, 1, applied)
	require.Equal(t, 19, dupCount)
	var rowCount1 int
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM payment_events WHERE order_id = $1`, order1).Scan(&rowCount1))
	require.Equal(t, 1, rowCount1)

	// Part 2: 20 parallel identical event_id replays on 1 order -> all 200, 1 payment_events row.
	order2 := createOrder("wh-contention-same")
	sameBody := []byte(fmt.Sprintf(`{"id":"evt-same-20","type":"payment.succeeded","data":{"order_id":"%s","amount":100}}`, order2))
	sameSig := signWebhook(testWebhookSecret, time.Now().Unix(), sameBody)
	start2 := make(chan struct{})
	replayCodes := make([]int, n)
	replayErrs := make([]error, n)
	var wg2 sync.WaitGroup
	for i := range n {
		wg2.Go(func() {
			<-start2
			c, _, _, err := stack.doJSONErr(t.Context(), http.MethodPost, "/api/payments/webhook", "", map[string]string{"X-Signature": sameSig}, sameBody)
			replayCodes[i] = c
			replayErrs[i] = err
		})
	}
	close(start2)
	wg2.Wait()
	for i := range n {
		require.NoError(t, replayErrs[i])
		require.Equal(t, http.StatusOK, replayCodes[i])
	}

	var rowCount2 int
	require.NoError(t, stack.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM payment_events WHERE order_id = $1`, order2).Scan(&rowCount2))
	require.Equal(t, 1, rowCount2)
}
