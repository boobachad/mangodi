package integration_test

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStage2EReadyzLoopbackBypass(t *testing.T) {
	s := startStack(t, stackOpts{
		startRiver:         false,
		originVerifySecret: "test-origin-secret",
	})
	defer s.closeAndAssertNoLeaks(t)

	// Direct loopback /readyz bypasses OriginVerifyMiddleware and returns 200 {"status":"ready"}.
	code, _, raw := s.doJSON(t, http.MethodGet, "/readyz", "", nil, nil)
	require.Equal(t, http.StatusOK, code, "expected 200 on /readyz: %s", string(raw))
	var readyResp struct {
		Status string `json:"status"`
	}
	require.NoError(t, json.Unmarshal(raw, &readyResp))
	assert.Equal(t, "ready", readyResp.Status)
}

func TestStage2ECrossEndpointETAParity(t *testing.T) {
	s := startStack(t, stackOpts{startRiver: true})
	defer s.closeAndAssertNoLeaks(t)

	// Seed actors (also exercises pgx.Batch seeding path).
	actors := s.seedActors(t, 5, 2, 2, 1, 26.9124, 75.7873)
	rest := actors.Restaurants[0]
	cust := actors.Customers[0]
	rider := actors.Riders[0]

	postRiderLoc(t, s, rider.ID, rider.Token, 26.9124, 75.7873)

	// Phase: READY (assigned) -> exact ETA parity across GET /orders/:id, SSE snapshot, and support.
	orderID := createPaidReadyOrder(t, s, cust.ID, cust.Token, rest.ID, rest.Token, 26.9350, 75.7873)
	waitAndAcceptOffer(t, s, rider.ID, rider.Token, orderID)
	assertETAParity(t, s, orderID, cust.Token, "READY-assigned", 708, 708)

	transitionStatus(t, s, orderID, rider.Token, "PICKED_UP")
	assertETAParity(t, s, orderID, cust.Token, "PICKED_UP", 588, 588)

	transitionStatus(t, s, orderID, rider.Token, "DELIVERED")
	_, detailETA := getOrderDetailETA(t, s, orderID, cust.Token)
	sseETA, _ := readInitialSSESnapshotETA(t, s, orderID, cust.Token)
	m7ETA, _ := askSupportETA(t, s, orderID, cust.Token)
	assert.Equal(t, 0, detailETA)
	assert.Equal(t, 0, sseETA)
	assert.Equal(t, 0, m7ETA)
}

func assertETAParity(t *testing.T, s *integrationStack, orderID [16]byte, custTok, phase string, minETA, maxETA int) {
	t.Helper()
	_, detailETA := getOrderDetailETA(t, s, orderID, custTok)
	sseETA, _ := readInitialSSESnapshotETA(t, s, orderID, custTok)
	m7ETA, _ := askSupportETA(t, s, orderID, custTok)
	assert.GreaterOrEqual(t, detailETA, minETA, "%s: detail ETA %d below golden min %d", phase, detailETA, minETA)
	assert.LessOrEqual(t, detailETA, maxETA, "%s: detail ETA %d above golden max %d", phase, detailETA, maxETA)
	assert.Equal(t, detailETA, sseETA, "%s: SSE snapshot ETA must equal GET /api/orders/:id", phase)
	assert.Equal(t, detailETA, m7ETA, "%s: support ETA must equal GET /api/orders/:id", phase)
}

func TestWaveBPrepAnchorETAParityOnAcceptedOrder(t *testing.T) {
	s := startStack(t, stackOpts{startRiver: false})
	defer s.closeAndAssertNoLeaks(t)

	actors := s.seedActors(t, 1, 1, 1, 2, 26.9124, 75.7873)
	rest := actors.Restaurants[0]
	cust := actors.Customers[0]

	code, _, raw := s.doJSON(t, http.MethodPost, "/api/orders", cust.Token, map[string]string{
		"Idempotency-Key": "eta-prep-anchor-1",
	}, map[string]any{
		"restaurant_id": rest.ID,
		"items":         []map[string]any{{"name": "dosa", "qty": 1, "price": 250}},
		"total":         250,
		"dropoff":       map[string]any{"lat": 26.9350, "lng": 75.7873},
	})
	require.Equal(t, http.StatusCreated, code, string(raw))
	var created struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(raw, &created))
	orderID := uuid.MustParse(created.ID)

	whBody, err := json.Marshal(map[string]any{
		"id":   "evt_waveb_prep_1",
		"type": "payment.succeeded",
		"data": map[string]any{"order_id": orderID.String(), "amount": 250},
	})
	require.NoError(t, err)
	sig := signWebhook(testWebhookSecret, time.Now().Unix(), whBody)
	code, _, raw = s.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{"X-Signature": sig}, whBody)
	require.Equal(t, http.StatusOK, code, string(raw))
	transitionStatus(t, s, orderID, rest.Token, "ACCEPTED")

	_, err = s.pools.API.Exec(t.Context(), `
		UPDATE orders SET created_at = paid_at - INTERVAL '120 seconds' WHERE id = $1
	`, orderID)
	require.NoError(t, err)

	assertETAParity(t, s, orderID, cust.Token, "ACCEPTED-backdated-created_at", 1485, 1490)
}
