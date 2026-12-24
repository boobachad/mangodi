package tracking_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"runtime/pprof"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/tracking"
)

func TestSSESnapshotLocationTickDedupAndLastEventIDReplay(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupTrackingTestEnv(t)

	client := &http.Client{}

	reqForb, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
		env.httpSrv.URL+"/api/orders/"+env.orderID.String()+"/track?token="+env.otherTok, nil)
	require.NoError(t, err)
	respForb, err := client.Do(reqForb)
	require.NoError(t, err)
	_ = respForb.Body.Close()
	assert.Equal(t, http.StatusForbidden, respForb.StatusCode)
	assert.Equal(t, "no-store", respForb.Header.Get("Cache-Control"))

	streamCtx, cancelStream := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet,
		env.httpSrv.URL+"/api/orders/"+env.orderID.String()+"/track?token="+env.customerTok, nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "no-cache, no-transform", resp.Header.Get("Cache-Control"))
	assert.Equal(t, "no", resp.Header.Get("X-Accel-Buffering"))

	reader := bufio.NewReader(resp.Body)

	// Immediate snapshot frame with id: 2 and uniform fields.
	snap, err := readNextSSEFrame(reader)
	require.NoError(t, err)
	assert.Equal(t, "snapshot", snap.event)
	assert.Equal(t, "2", snap.id)
	var snapBody tracking.FrameBody
	require.NoError(t, json.Unmarshal([]byte(snap.data), &snapBody))
	assert.Equal(t, env.orderID, snapBody.OrderID)
	assert.Equal(t, domain.OrderStatusReady, snapBody.Status)
	assert.Equal(t, 2, snapBody.OrderSeq)
	assert.Positive(t, snapBody.ETASeconds)
	require.NotNil(t, snapBody.RiderLocation)
	assert.InDelta(t, 12.9720, snapBody.RiderLocation.Lat, 1e-4)
	assert.InDelta(t, 77.5950, snapBody.RiderLocation.Lng, 1e-4)

	// Publish a stale state_event (seq=2 <= last_sent_seq=2) -> must be dropped.
	require.NoError(t, env.pub.PublishTrackEvent(t.Context(), domain.TrackEvent{
		Kind:       domain.TrackEventKindStateEvent,
		OrderSeq:   2,
		OrderID:    env.orderID,
		Status:     domain.OrderStatusReady,
		ETASeconds: 600,
		EventType:  "ORDER_READY",
		OccurredAt: time.Now().UTC(),
	}))

	// Publish a location_tick (seq=0 <= last_sent_seq=2) -> MUST NOT be dropped and MUST have empty id:.
	require.NoError(t, env.pub.PublishTrackEvent(t.Context(), domain.TrackEvent{
		Kind:          domain.TrackEventKindLocationTick,
		OrderSeq:      0,
		OrderID:       env.orderID,
		Status:        domain.OrderStatusReady,
		RiderLocation: &domain.Coords{Lat: 12.9730, Lng: 77.5960},
		ETASeconds:    540,
		EventType:     "LOCATION_TICK",
		OccurredAt:    time.Now().UTC(),
	}))

	tick, err := readNextSSEFrame(reader)
	require.NoError(t, err)
	assert.Equal(t, "location_tick", tick.event)
	assert.Empty(t, tick.id, "location_tick MUST NOT carry an SSE id:")
	var tickBody tracking.FrameBody
	require.NoError(t, json.Unmarshal([]byte(tick.data), &tickBody))
	assert.Equal(t, domain.TrackEventKindLocationTick, tickBody.Kind)
	assert.Equal(t, env.orderID, tickBody.OrderID)
	assert.Equal(t, 540, tickBody.ETASeconds)
	require.NotNil(t, tickBody.RiderLocation)
	assert.InDelta(t, 12.9730, tickBody.RiderLocation.Lat, 1e-6)

	// Publish a newer state_event (seq=3) -> MUST be delivered with id: 3.
	require.NoError(t, env.pub.PublishTrackEvent(t.Context(), domain.TrackEvent{
		Kind:       domain.TrackEventKindStateEvent,
		OrderSeq:   3,
		OrderID:    env.orderID,
		Status:     domain.OrderStatusPickedUp,
		ETASeconds: 420,
		EventType:  "ORDER_PICKED_UP",
		OccurredAt: time.Now().UTC(),
	}))

	stEv, err := readNextSSEFrame(reader)
	require.NoError(t, err)
	assert.Equal(t, "state_event", stEv.event)
	assert.Equal(t, "3", stEv.id)

	cancelStream()
	_ = resp.Body.Close()

	require.Eventually(t, func() bool {
		return env.metrics.ActiveSSEStreams.Load() == 0
	}, 2*time.Second, 20*time.Millisecond)

	replayCtx, cancelReplay := context.WithCancel(t.Context())
	reqReplay, err := http.NewRequestWithContext(replayCtx, http.MethodGet,
		env.httpSrv.URL+"/api/orders/"+env.orderID.String()+"/track", nil)
	require.NoError(t, err)
	reqReplay.Header.Set("Authorization", "Bearer "+env.customerTok)
	reqReplay.Header.Set("Last-Event-ID", "1")
	respReplay, err := client.Do(reqReplay)
	require.NoError(t, err)
	defer func() { _ = respReplay.Body.Close() }()

	replayed, err := readNextSSEFrame(bufio.NewReader(respReplay.Body))
	require.NoError(t, err)
	assert.Equal(t, "state_event", replayed.event)
	assert.Equal(t, "2", replayed.id)
	var repBody tracking.FrameBody
	require.NoError(t, json.Unmarshal([]byte(replayed.data), &repBody))
	assert.Equal(t, "ORDER_READY", repBody.EventType)
	assert.Equal(t, 2, repBody.OrderSeq)
	assert.Equal(t, env.orderID, repBody.OrderID)

	cancelReplay()
	_ = respReplay.Body.Close()

	require.Eventually(t, func() bool {
		return env.metrics.ActiveSSEStreams.Load() == 0
	}, 2*time.Second, 20*time.Millisecond)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

// Pure in-memory testing/synctest heartbeat & shutdownCtx drain test (zero real TCP/DB/Redis).
