package integration_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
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
