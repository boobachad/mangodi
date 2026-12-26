package integration_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/domain"
)

func TestStage2BBatchedETAPrivacyPromisedAtAndRouteCollapse(t *testing.T) {
	s := startStack(t, stackOpts{startRiver: true})
	defer s.closeAndAssertNoLeaks(t)

	// Seed 1 rider (capacity=2), 2 restaurants, 2 customers around Jaipur center.
	actors := s.seedActors(t, 1, 2, 2, 2, 26.9124, 75.7873)
	rider := actors.Riders[0]
	rest1 := actors.Restaurants[0]
	rest2 := actors.Restaurants[1]
	cust1 := actors.Customers[0]
	cust2 := actors.Customers[1]

	// Place restaurants 150m apart and keep rider online right next to them.
	_, err := s.pools.API.Exec(t.Context(), `UPDATE restaurants SET lat = 26.9124, lng = 75.7873 WHERE id = $1`, rest1.ID)
	require.NoError(t, err)
	_, err = s.pools.API.Exec(t.Context(), `UPDATE restaurants SET lat = 26.9137, lng = 75.7873 WHERE id = $1`, rest2.ID)
	require.NoError(t, err)
	postRiderLoc(t, s, rider.ID, rider.Token, 26.9120, 75.7873)

	// Create, pay, accept, and mark O1 READY -> rider accepts O1.
	o1 := createPaidReadyOrder(t, s, cust1.ID, cust1.Token, rest1.ID, rest1.Token, 26.9350, 75.7873)
	waitAndAcceptOffer(t, s, rider.ID, rider.Token, o1)

	// Create, pay, accept, and mark O2 READY -> same rider receives batched offer and accepts.
	o2 := createPaidReadyOrder(t, s, cust2.ID, cust2.Token, rest2.ID, rest2.Token, 26.9365, 75.7873)
	waitAndAcceptOffer(t, s, rider.ID, rider.Token, o2)

	// Verify rider_routes row has 4 stops.
	var stopsJSON []byte
	require.NoError(t, s.pools.API.QueryRow(t.Context(),
		`SELECT stops FROM rider_routes WHERE rider_id = $1`, rider.ID).Scan(&stopsJSON))
	var stops []domain.RouteStop
	require.NoError(t, json.Unmarshal(stopsJSON, &stops))
	require.Len(t, stops, 4)

	// Verify GET /api/orders/:id, SSE /track snapshot, and support agree on batched ETA
	// and never leak the paired order ID or paired dropoff coordinates.
	o2DetailRaw, o2ETA := getOrderDetailETA(t, s, o2, cust2.Token)
	assert.NotContains(t, o2DetailRaw, o1.String(), "GET /api/orders/:id must not leak paired order ID")
	assert.NotContains(t, o2DetailRaw, "26.935", "GET /api/orders/:id must not leak paired dropoff")

	sseETA, sseRaw := readInitialSSESnapshotETA(t, s, o2, cust2.Token)
	assert.Equal(t, o2ETA, sseETA, "SSE snapshot ETA must match GET /api/orders/:id")
	assert.NotContains(t, sseRaw, o1.String(), "SSE frame must not leak paired order ID")

	m7ETA, m7Raw := askSupportETA(t, s, o2, cust2.Token)
	assert.Equal(t, o2ETA, m7ETA, "support ETA must match GET /api/orders/:id")
	assert.NotContains(t, m7Raw, o1.String(), "support response must not leak paired order ID")

	// Transition O1 READY -> PICKED_UP: promised_delivery_at frozen & rider_routes advances to 3 stops.
	transitionStatus(t, s, o1, rider.Token, "PICKED_UP")

	var promisedAt *time.Time
	require.NoError(t, s.pools.API.QueryRow(t.Context(),
		`SELECT promised_delivery_at FROM orders WHERE id = $1`, o1).Scan(&promisedAt))
	require.NotNil(t, promisedAt, "promised_delivery_at must be frozen on PICKED_UP")

	require.NoError(t, s.pools.API.QueryRow(t.Context(),
		`SELECT stops FROM rider_routes WHERE rider_id = $1`, rider.ID).Scan(&stopsJSON))
	stops = nil
	require.NoError(t, json.Unmarshal(stopsJSON, &stops))
	assert.Len(t, stops, 3, "O1 pickup stop should be removed from rider_routes on PICKED_UP")

	// Deliver O1 -> rider_routes collapses (deleted because <= 1 order remains).
	transitionStatus(t, s, o1, rider.Token, "DELIVERED")
	var routeCount int
	require.NoError(t, s.pools.API.QueryRow(t.Context(),
		`SELECT COUNT(*) FROM rider_routes WHERE rider_id = $1`, rider.ID).Scan(&routeCount))
	assert.Equal(t, 0, routeCount, "rider_routes must collapse when <= 1 order remains")
}

func postRiderLoc(t *testing.T, s *integrationStack, riderID uuid.UUID, tok string, lat, lng float64) {
	t.Helper()
	code, _, raw := s.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/location", riderID), tok, nil, map[string]any{
		"lat":       lat,
		"lng":       lng,
		"timestamp": time.Now().UTC().Format(time.RFC3339),
	})
	require.Equal(t, http.StatusOK, code, "postRiderLoc failed: %s", string(raw))
}

func createPaidReadyOrder(
	t *testing.T,
	s *integrationStack,
	custID uuid.UUID, custTok string,
	restID uuid.UUID, restTok string,
	dropLat, dropLng float64,
) uuid.UUID {
	t.Helper()
	code, _, raw := s.doJSON(t, http.MethodPost, "/api/orders", custTok, map[string]string{
		"Idempotency-Key": uuid.NewString(),
	}, map[string]any{
		"customer_id":   custID.String(),
		"restaurant_id": restID.String(),
		"items":         []map[string]any{{"name": "Thali", "qty": 1, "price": "15.00"}},
		"dropoff":       map[string]any{"lat": dropLat, "lng": dropLng},
	})
	require.Equal(t, http.StatusCreated, code, "create order failed: %s", string(raw))

	var created struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(raw, &created))
	orderID := uuid.MustParse(created.ID)

	payload := map[string]any{
		"id":   "evt_" + uuid.NewString(),
		"type": "payment.succeeded",
		"data": map[string]any{
			"order_id": orderID.String(),
			"amount":   "15.00",
		},
	}
	bodyBytes, err := json.Marshal(payload)
	require.NoError(t, err)
	sig := signWebhook(testWebhookSecret, time.Now().Unix(), bodyBytes)
	code, _, raw = s.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": sig,
	}, bodyBytes)
	require.Equal(t, http.StatusOK, code, "payment webhook failed: %s", string(raw))

	transitionStatus(t, s, orderID, restTok, "ACCEPTED")
	transitionStatus(t, s, orderID, restTok, "READY")
	return orderID
}

func waitAndAcceptOffer(t *testing.T, s *integrationStack, riderID uuid.UUID, riderTok string, orderID uuid.UUID) {
	t.Helper()
	var offerID string
	require.Eventually(t, func() bool {
		code, _, raw := s.doJSON(t, http.MethodGet, fmt.Sprintf("/api/riders/%s/offers", riderID), riderTok, nil, nil)
		if code != http.StatusOK {
			return false
		}
		var out struct {
			Offers []struct {
				OfferID string `json:"offer_id"`
				OrderID string `json:"order_id"`
			} `json:"offers"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return false
		}
		for _, o := range out.Offers {
			if o.OrderID == orderID.String() {
				offerID = o.OfferID
				return true
			}
		}
		return false
	}, 5*time.Second, 50*time.Millisecond, "expected offer for order %s", orderID)

	code, _, raw := s.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/offers/%s/accept", riderID, offerID), riderTok, nil, nil)
	require.Equal(t, http.StatusOK, code, "accept offer failed: %s", string(raw))
}

func getOrderDetailETA(t *testing.T, s *integrationStack, orderID uuid.UUID, tok string) (string, int) {
	t.Helper()
	code, _, raw := s.doJSON(t, http.MethodGet, fmt.Sprintf("/api/orders/%s", orderID), tok, nil, nil)
	require.Equal(t, http.StatusOK, code, "get order detail failed: %s", string(raw))
	var out struct {
		ETASeconds int `json:"eta_seconds"`
	}
	require.NoError(t, json.Unmarshal(raw, &out))
	return string(raw), out.ETASeconds
}

func readInitialSSESnapshotETA(t *testing.T, s *integrationStack, orderID uuid.UUID, tok string) (int, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/api/orders/%s/track", s.httpSrv.URL, orderID), nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "text/event-stream")

	resp, err := s.client.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	reader := bufio.NewReader(resp.Body)
	frame, err := readNextSSEFrame(reader)
	require.NoError(t, err)
	var body struct {
		Kind       string `json:"kind"`
		ETASeconds int    `json:"eta_seconds"`
	}
	require.NoError(t, json.Unmarshal([]byte(frame.Data), &body))
	require.Equal(t, "snapshot", body.Kind)
	return body.ETASeconds, frame.Data
}

func askSupportETA(t *testing.T, s *integrationStack, orderID uuid.UUID, tok string) (int, string) {
	t.Helper()
	code, _, raw := s.doJSON(t, http.MethodPost, "/api/support/ask", tok, nil, map[string]any{
		"order_id": orderID.String(),
		"question": "Where is my order?",
	})
	require.Equal(t, http.StatusOK, code, "support/ask failed: %s", string(raw))
	var out struct {
		ETASeconds int `json:"eta_seconds"`
	}
	require.NoError(t, json.Unmarshal(raw, &out))
	return out.ETASeconds, string(raw)
}

func transitionStatus(t *testing.T, s *integrationStack, orderID uuid.UUID, tok, status string) {
	t.Helper()
	code, _, raw := s.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", orderID), tok, nil, map[string]string{
		"status": status,
	})
	require.Equal(t, http.StatusOK, code, "transition to %s failed: %s", status, string(raw))
}

func TestStage2BPickupAndBatchedAcceptRaceSerialized(t *testing.T) {
	s := startStack(t, stackOpts{startRiver: false})
	defer s.closeAndAssertNoLeaks(t)

	actors := s.seedActors(t, 1, 2, 2, 2, 26.9124, 75.7873)
	rider := actors.Riders[0]
	rest1 := actors.Restaurants[0]
	rest2 := actors.Restaurants[1]
	cust1 := actors.Customers[0]
	cust2 := actors.Customers[1]

	_, err := s.pools.API.Exec(t.Context(), `UPDATE restaurants SET lat = 26.9124, lng = 75.7873 WHERE id = $1`, rest1.ID)
	require.NoError(t, err)
	_, err = s.pools.API.Exec(t.Context(), `UPDATE restaurants SET lat = 26.9137, lng = 75.7873 WHERE id = $1`, rest2.ID)
	require.NoError(t, err)
	postRiderLoc(t, s, rider.ID, rider.Token, 26.9120, 75.7873)

	// O1 assigned to rider in READY status (active_orders=1); O2 has a PENDING batched offer.
	o1 := uuid.New()
	_, err = s.pools.API.Exec(t.Context(), `UPDATE riders SET active_orders = 1 WHERE id = $1`, rider.ID)
	require.NoError(t, err)
	_, err = s.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at, assigned_at)
		VALUES ($1, $2, $3, $4, 'READY', 'PAID', 20000, '[]'::jsonb, 26.9350, 75.7873, 3, clock_timestamp(), clock_timestamp(), clock_timestamp())
	`, o1, cust1.ID, rest1.ID, rider.ID)
	require.NoError(t, err)

	o2 := uuid.New()
	_, err = s.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 20000, '[]'::jsonb, 26.9365, 75.7873, 3, clock_timestamp(), clock_timestamp())
	`, o2, cust2.ID, rest2.ID)
	require.NoError(t, err)

	offerID := uuid.New()
	_, err = s.pools.API.Exec(t.Context(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', true, clock_timestamp() + INTERVAL '30 seconds')
	`, offerID, o2, rider.ID)
	require.NoError(t, err)

	type statusResult struct {
		code int
		err  error
	}
	start := make(chan struct{})
	pickupDone := make(chan statusResult, 1)
	acceptDone := make(chan statusResult, 1)

	go func() {
		<-start
		code, _, _, reqErr := s.doJSONErr(t.Context(), http.MethodPost, fmt.Sprintf("/api/orders/%s/status", o1), rider.Token, nil, map[string]string{"status": "PICKED_UP"})
		pickupDone <- statusResult{code: code, err: reqErr}
	}()
	go func() {
		<-start
		code, _, _, reqErr := s.doJSONErr(t.Context(), http.MethodPost, fmt.Sprintf("/api/riders/%s/offers/%s/accept", rider.ID, offerID), rider.Token, nil, nil)
		acceptDone <- statusResult{code: code, err: reqErr}
	}()

	close(start)
	pickupRes := <-pickupDone
	acceptRes := <-acceptDone
	require.NoError(t, pickupRes.err)
	require.NoError(t, acceptRes.err)
	pickupCode := pickupRes.code
	acceptCode := acceptRes.code
	require.Equal(t, http.StatusOK, pickupCode)

	if acceptCode == http.StatusConflict {
		var routeCount int
		require.NoError(t, s.pools.API.QueryRow(t.Context(),
			`SELECT COUNT(*) FROM rider_routes WHERE rider_id = $1`, rider.ID).Scan(&routeCount))
		assert.Equal(t, 0, routeCount)
		return
	}

	require.Equal(t, http.StatusOK, acceptCode)
	var stopsJSON []byte
	require.NoError(t, s.pools.API.QueryRow(t.Context(),
		`SELECT stops FROM rider_routes WHERE rider_id = $1`, rider.ID).Scan(&stopsJSON))
	var stops []domain.RouteStop
	require.NoError(t, json.Unmarshal(stopsJSON, &stops))
	assert.Len(t, stops, 3, "O1 PICKUP stop must never remain in rider_routes after PICKED_UP")
	for _, st := range stops {
		assert.False(t, st.OrderID == o1 && st.Type == domain.RouteStopTypePickup,
			"stale PICKUP stop for O1 must not exist in rider_routes")
	}
}

func TestStage2BO1ReceivesLiveBatchedETAPushWhenO2Accepted(t *testing.T) {
	s := startStack(t, stackOpts{startRiver: true})
	defer s.closeAndAssertNoLeaks(t)

	actors := s.seedActors(t, 1, 2, 2, 2, 26.9124, 75.7873)
	rider := actors.Riders[0]
	rest1 := actors.Restaurants[0]
	rest2 := actors.Restaurants[1]
	cust1 := actors.Customers[0]
	cust2 := actors.Customers[1]

	_, err := s.pools.API.Exec(t.Context(), `UPDATE restaurants SET lat = 26.9124, lng = 75.7873 WHERE id = $1`, rest1.ID)
	require.NoError(t, err)
	_, err = s.pools.API.Exec(t.Context(), `UPDATE restaurants SET lat = 26.9137, lng = 75.7873 WHERE id = $1`, rest2.ID)
	require.NoError(t, err)
	postRiderLoc(t, s, rider.ID, rider.Token, 26.9120, 75.7873)

	// O1 assigned to rider (unbatched solo).
	o1 := createPaidReadyOrder(t, s, cust1.ID, cust1.Token, rest1.ID, rest1.Token, 26.9350, 75.7873)
	waitAndAcceptOffer(t, s, rider.ID, rider.Token, o1)

	// Customer 1 opens live SSE stream and reads initial solo snapshot.
	streamCtx, cancelStream := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelStream()
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, fmt.Sprintf("%s/api/orders/%s/track", s.httpSrv.URL, o1), nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+cust1.Token)
	req.Header.Set("Accept", "text/event-stream")

	resp, err := s.client.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	reader := bufio.NewReader(resp.Body)
	snapFrame, err := readNextSSEFrame(reader)
	require.NoError(t, err)
	var snapBody struct {
		Kind       string `json:"kind"`
		ETASeconds int    `json:"eta_seconds"`
	}
	require.NoError(t, json.Unmarshal([]byte(snapFrame.Data), &snapBody))
	require.Equal(t, "snapshot", snapBody.Kind)

	// Now O2 is batched onto the same rider; O1's open SSE stream must immediately get a batched ETA tick.
	o2 := createPaidReadyOrder(t, s, cust2.ID, cust2.Token, rest2.ID, rest2.Token, 26.9365, 75.7873)
	waitAndAcceptOffer(t, s, rider.ID, rider.Token, o2)

	tickFrame, err := readNextSSEFrame(reader)
	require.NoError(t, err, "O1 SSE stream must receive live batched ETA update when O2 is batched")
	require.Equal(t, "location_tick", tickFrame.Event)
	require.Empty(t, tickFrame.ID)
	var tickBody struct {
		Kind       string `json:"kind"`
		ETASeconds int    `json:"eta_seconds"`
	}
	require.NoError(t, json.Unmarshal([]byte(tickFrame.Data), &tickBody))
	assert.Equal(t, "location_tick", tickBody.Kind)
	assert.Greater(t, tickBody.ETASeconds, snapBody.ETASeconds, "O1 batched ETA must reflect the added stop")
	assert.NotContains(t, tickFrame.Data, o2.String(), "O1 SSE update must never leak paired order ID")
	assert.NotContains(t, tickFrame.Data, "26.9365", "O1 SSE update must never leak paired dropoff")
}
