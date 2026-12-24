package tracking_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"runtime/pprof"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
)

func TestTerminalOrdersHideLiveRiderLocationOnSSE(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupTrackingTestEnv(t)

	client := &http.Client{}

	for _, termStatus := range []domain.OrderStatus{domain.OrderStatusDelivered, domain.OrderStatusCancelled} {
		t.Run(string(termStatus), func(t *testing.T) {
			_, err := env.pools.API.Exec(t.Context(), `
				UPDATE orders SET status = $1 WHERE id = $2
			`, string(termStatus), env.orderID)
			require.NoError(t, err)

			streamCtx, cancelStream := context.WithCancel(t.Context())
			req, err := http.NewRequestWithContext(streamCtx, http.MethodGet,
				env.httpSrv.URL+"/api/orders/"+env.orderID.String()+"/track?token="+env.customerTok, nil)
			require.NoError(t, err)

			resp, err := client.Do(req)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode)

			reader := bufio.NewReader(resp.Body)
			snap, err := readNextSSEFrame(reader)
			require.NoError(t, err)
			assert.Equal(t, "snapshot", snap.event)

			var snapBody map[string]any
			require.NoError(t, json.Unmarshal([]byte(snap.data), &snapBody))
			assert.Equal(t, string(termStatus), snapBody["status"])
			assert.Nil(t, snapBody["rider_location"], "terminal order must not leak live rider GPS coordinates")
			assert.InDelta(t, float64(0), snapBody["eta_seconds"], 1e-6)

			_, eofErr := readNextSSEFrame(reader)
			require.ErrorIs(t, eofErr, io.EOF, "server must close SSE stream after terminal snapshot")

			cancelStream()
			_ = resp.Body.Close()
			require.Eventually(t, func() bool {
				return env.metrics.ActiveSSEStreams.Load() == 0
			}, 2*time.Second, 20*time.Millisecond)
		})
	}

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestFutureOrUnknownLastEventIDEmitsFreshSnapshot(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupTrackingTestEnv(t)

	client := &http.Client{}
	streamCtx, cancelStream := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet,
		env.httpSrv.URL+"/api/orders/"+env.orderID.String()+"/track?token="+env.customerTok, nil)
	require.NoError(t, err)
	req.Header.Set("Last-Event-ID", "999999")

	resp, err := client.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	type frameRes struct {
		f   sseFrame
		err error
	}
	ch := make(chan frameRes, 1)
	go func() {
		f, rErr := readNextSSEFrame(bufio.NewReader(resp.Body))
		ch <- frameRes{f: f, err: rErr}
	}()

	select {
	case res := <-ch:
		require.NoError(t, res.err)
		assert.Equal(t, "snapshot", res.f.event, "future Last-Event-ID must reset and emit a fresh snapshot")
		assert.Equal(t, "2", res.f.id)
	case <-time.After(1 * time.Second):
		cancelStream()
		_ = resp.Body.Close()
		<-ch
		t.Fatal("timed out waiting for snapshot on future Last-Event-ID (client stalled)")
	}

	cancelStream()
	_ = resp.Body.Close()
	require.Eventually(t, func() bool {
		return env.metrics.ActiveSSEStreams.Load() == 0
	}, 2*time.Second, 20*time.Millisecond)
	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestLastEventIDReplayPreservesHistoricalStatuses(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupTrackingTestEnv(t)

	// Advance order to DELIVERED (seq=6) with realistic historical events.
	_, err := env.pools.API.Exec(t.Context(), `DELETE FROM order_events WHERE order_id = $1`, env.orderID)
	require.NoError(t, err)
	_, err = env.pools.API.Exec(t.Context(), `
		UPDATE orders SET status = 'DELIVERED', event_seq = 6 WHERE id = $1
	`, env.orderID)
	require.NoError(t, err)
	_, err = env.pools.API.Exec(t.Context(), `
		INSERT INTO order_events (order_id, order_seq, event_type) VALUES
		($1, 1, 'ORDER_PLACED'),
		($1, 2, 'PAYMENT_SUCCEEDED'),
		($1, 3, 'ORDER_READY'),
		($1, 4, 'OFFER_CREATED'),
		($1, 5, 'RIDER_ASSIGNED'),
		($1, 6, 'ORDER_DELIVERED')
	`, env.orderID)
	require.NoError(t, err)

	client := &http.Client{}
	streamCtx, cancelStream := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet,
		env.httpSrv.URL+"/api/orders/"+env.orderID.String()+"/track?token="+env.customerTok, nil)
	require.NoError(t, err)
	req.Header.Set("Last-Event-ID", "1")

	resp, err := client.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	reader := bufio.NewReader(resp.Body)
	expected := []struct {
		id        string
		eventType string
		status    string
	}{
		{id: "2", eventType: "PAYMENT_SUCCEEDED", status: "PLACED"},
		{id: "3", eventType: "ORDER_READY", status: "READY"},
		{id: "4", eventType: "OFFER_CREATED", status: "READY"},
		{id: "5", eventType: "RIDER_ASSIGNED", status: "READY"},
		{id: "6", eventType: "ORDER_DELIVERED", status: "DELIVERED"},
	}

	for _, want := range expected {
		frame, rErr := readNextSSEFrame(reader)
		require.NoError(t, rErr)
		assert.Equal(t, "state_event", frame.event)
		assert.Equal(t, want.id, frame.id)
		var body map[string]any
		require.NoError(t, json.Unmarshal([]byte(frame.data), &body))
		assert.Equal(t, want.eventType, body["event_type"])
		assert.Equal(t, want.status, body["status"], "replayed %s must report historical status %s", want.eventType, want.status)
	}

	_, eofErr := readNextSSEFrame(reader)
	require.ErrorIs(t, eofErr, io.EOF, "server must close SSE stream after replaying terminal event")

	cancelStream()
	_ = resp.Body.Close()
	require.Eventually(t, func() bool {
		return env.metrics.ActiveSSEStreams.Load() == 0
	}, 2*time.Second, 20*time.Millisecond)
	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
