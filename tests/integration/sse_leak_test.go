package integration_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type sseFramePayload struct {
	Kind          string `json:"kind"`
	OrderSeq      int    `json:"order_seq"`
	OrderID       string `json:"order_id"`
	Status        string `json:"status"`
	ETASeconds    int    `json:"eta_seconds"`
	RiderLocation *struct {
		Lat float64 `json:"lat"`
		Lng float64 `json:"lng"`
	} `json:"rider_location"`
	EventType string `json:"event_type"`
}

func TestSSELiveLocationTicksAndLastEventIDReplay(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 1, 1, 1, 2, 12.9716, 77.5946)

	// Seed a READY order assigned to Rider 0 with initial order_events seq=1..4.
	orderID := uuid.New()
	_, err := stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at, assigned_at)
		VALUES ($1, $2, $3, $4, 'READY', 'PAID', 20000, '[]'::jsonb, 12.9816, 77.6046, 4, clock_timestamp(), clock_timestamp(), clock_timestamp())
	`, orderID, actors.Customers[0].ID, actors.Restaurants[0].ID, actors.Riders[0].ID)
	require.NoError(t, err)
	_, err = stack.pools.API.Exec(t.Context(), `
		UPDATE riders SET active_orders = 1 WHERE id = $1
	`, actors.Riders[0].ID)
	require.NoError(t, err)

	// Connect to SSE via ?token= query param and verify immediate snapshot frame with uniform fields.
	streamCtx, streamCancel := context.WithCancel(t.Context())
	defer streamCancel()
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet,
		fmt.Sprintf("%s/api/orders/%s/track?token=%s", stack.httpSrv.URL, orderID, actors.Customers[0].Token), nil)
	require.NoError(t, err)

	sseClient := &http.Client{Timeout: 0}
	defer sseClient.CloseIdleConnections()
	resp, err := sseClient.Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "no-cache, no-transform", resp.Header.Get("Cache-Control"))
	require.Equal(t, "no", resp.Header.Get("X-Accel-Buffering"))

	reader := bufio.NewReader(resp.Body)
	snapFrame, err := readNextSSEFrame(reader)
	require.NoError(t, err)
	require.Equal(t, "snapshot", snapFrame.Event)
	require.Equal(t, "4", snapFrame.ID)

	var snap sseFramePayload
	require.NoError(t, json.Unmarshal([]byte(snapFrame.Data), &snap))
	require.Equal(t, orderID.String(), snap.OrderID)
	require.Equal(t, "READY", snap.Status)
	require.Positive(t, snap.ETASeconds)
	require.NotNil(t, snap.RiderLocation)

	// Send a live rider GPS ping -> MUST arrive as location_tick WITHOUT SSE id: and WITH uniform fields.
	code, _, raw := stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/riders/%s/location", actors.Riders[0].ID), actors.Riders[0].Token, nil, map[string]any{
		"lat": 12.9750, "lng": 77.5980, "timestamp": time.Now().UTC().Format(time.RFC3339),
	})
	require.Equal(t, http.StatusOK, code, "location ping failed: %s", string(raw))

	tickFrame, err := readNextSSEFrame(reader)
	require.NoError(t, err)
	require.Equal(t, "location_tick", tickFrame.Event)
	require.Empty(t, tickFrame.ID, "location_tick must NOT emit an SSE id:")

	var tick sseFramePayload
	require.NoError(t, json.Unmarshal([]byte(tickFrame.Data), &tick))
	require.Equal(t, orderID.String(), tick.OrderID)
	require.Equal(t, "READY", tick.Status)
	require.Positive(t, tick.ETASeconds)
	require.NotNil(t, tick.RiderLocation)
	require.InDelta(t, 12.9750, tick.RiderLocation.Lat, 1e-4)

	// Close first stream.
	streamCancel()
	_ = resp.Body.Close()

	// Advance order READY -> PICKED_UP -> DELIVERED while client is disconnected.
	code, _, raw = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", orderID), actors.Riders[0].Token, nil, map[string]string{"status": "PICKED_UP"})
	require.Equal(t, http.StatusOK, code, "picked up failed: %s", string(raw))
	code, _, raw = stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", orderID), actors.Riders[0].Token, nil, map[string]string{"status": "DELIVERED"})
	require.Equal(t, http.StatusOK, code, "delivered failed: %s", string(raw))

	// Reconnect with Last-Event-ID: 4 -> must replay seq 5 (ORDER_PICKED_UP) and seq 6 (ORDER_DELIVERED).
	replayCtx, replayCancel := context.WithCancel(t.Context())
	defer replayCancel()
	req2, err := http.NewRequestWithContext(replayCtx, http.MethodGet,
		fmt.Sprintf("%s/api/orders/%s/track", stack.httpSrv.URL, orderID), nil)
	require.NoError(t, err)
	req2.Header.Set("Authorization", "Bearer "+actors.Customers[0].Token)
	req2.Header.Set("Last-Event-ID", "4")

	resp2, err := sseClient.Do(req2)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp2.StatusCode)

	r2 := bufio.NewReader(resp2.Body)
	f5, err := readNextSSEFrame(r2)
	require.NoError(t, err)
	require.Equal(t, "state_event", f5.Event)
	require.Equal(t, "5", f5.ID)
	var p5 sseFramePayload
	require.NoError(t, json.Unmarshal([]byte(f5.Data), &p5))
	require.Equal(t, "ORDER_PICKED_UP", p5.EventType)

	f6, err := readNextSSEFrame(r2)
	require.NoError(t, err)
	require.Equal(t, "state_event", f6.Event)
	require.Equal(t, "6", f6.ID)
	var p6 sseFramePayload
	require.NoError(t, json.Unmarshal([]byte(f6.Data), &p6))
	require.Equal(t, "ORDER_DELIVERED", p6.EventType)
	require.Equal(t, "DELIVERED", p6.Status)
	require.Equal(t, orderID.String(), p6.OrderID)

	_, eofErr := readNextSSEFrame(r2)
	require.ErrorIs(t, eofErr, io.EOF, "terminal replay must close stream with EOF")

	replayCancel()
	_ = resp2.Body.Close()

	require.Eventually(t, func() bool {
		return stack.metrics.ActiveSSEStreams.Load() == 0
	}, 2*time.Second, 25*time.Millisecond)
}

func TestSSEShutdownGracefulDrainNoLeaks(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: true})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 1, 1, 1, 2, 12.9716, 77.5946)

	code, _, orderRaw := stack.doJSON(t, http.MethodPost, "/api/orders", actors.Customers[0].Token, map[string]string{
		"Idempotency-Key": "sse-shutdown-order",
	}, map[string]any{
		"restaurant_id": actors.Restaurants[0].ID.String(),
		"items":         []map[string]any{{"name": "chai", "qty": 1, "price": 40}},
		"total":         40,
		"dropoff":       map[string]float64{"lat": 12.98, "lng": 77.60},
	})
	require.Equal(t, http.StatusCreated, code)
	var created struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(orderRaw, &created))

	const streamCount = 5
	sseClient := &http.Client{Timeout: 0}
	defer sseClient.CloseIdleConnections()

	resps := make([]*http.Response, streamCount)
	for i := range streamCount {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
			fmt.Sprintf("%s/api/orders/%s/track?token=%s", stack.httpSrv.URL, created.ID, actors.Customers[0].Token), nil)
		require.NoError(t, err)
		resp, err := sseClient.Do(req)
		require.NoError(t, err)
		defer func(r *http.Response) { _ = r.Body.Close() }(resp)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		// Read initial snapshot to confirm stream is live.
		snapFrame, err := readNextSSEFrame(bufio.NewReader(resp.Body))
		require.NoError(t, err)
		require.Equal(t, "snapshot", snapFrame.Event)
		resps[i] = resp
	}

	// Verify /api/eval/metrics reports active_sse_streams == 5.
	code, _, mRaw := stack.doJSON(t, http.MethodGet, "/api/eval/metrics", "", nil, nil)
	require.Equal(t, http.StatusOK, code)
	var metricsSnap struct {
		ActiveSSEStreams int64 `json:"active_sse_streams"`
	}
	require.NoError(t, json.Unmarshal(mRaw, &metricsSnap))
	require.Equal(t, int64(streamCount), metricsSnap.ActiveSSEStreams)

	// Cancel shutdownCtx as in SIGTERM drain so all 5 streams close.
	var drainWG sync.WaitGroup
	for _, r := range resps {
		drainWG.Add(1)
		go func(resp *http.Response) {
			defer drainWG.Done()
			buf := make([]byte, 256)
			for {
				_, readErr := resp.Body.Read(buf)
				if readErr != nil {
					_ = resp.Body.Close()
					return
				}
			}
		}(r)
	}

	stack.cancelApp()
	drainWG.Wait()

	require.Eventually(t, func() bool {
		return stack.metrics.ActiveSSEStreams.Load() == 0
	}, 2*time.Second, 25*time.Millisecond, "active_sse_streams must drop to 0 on shutdownCtx cancel")
}
