package tracking_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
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

type memSub struct {
	ch     chan string
	closed bool
	mu     sync.Mutex
}

func (m *memSub) Channel() <-chan string { return m.ch }
func (m *memSub) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.closed {
		m.closed = true
		close(m.ch)
	}
	return nil
}

type memSubscriber struct{}

func (memSubscriber) Subscribe(_ context.Context, _ string) (tracking.Subscription, error) {
	return &memSub{ch: make(chan string, 4)}, nil
}

type memOrderStore struct {
	snap tracking.OrderSnapshot
}

func (m memOrderStore) LoadOrderSnapshot(_ context.Context, _ uuid.UUID) (tracking.OrderSnapshot, error) {
	return m.snap, nil
}

func (m memOrderStore) EventExists(_ context.Context, _ uuid.UUID, seq int) (bool, error) {
	return seq > 0 && seq <= m.snap.EventSeq, nil
}

func (m memOrderStore) ListMissedEvents(_ context.Context, _ uuid.UUID, _ int) ([]tracking.StoredEvent, error) {
	return make([]tracking.StoredEvent, 0), nil
}

type pipeResponseWriter struct {
	header http.Header
	pw     *io.PipeWriter
	status int
}

func (w *pipeResponseWriter) Header() http.Header         { return w.header }
func (w *pipeResponseWriter) WriteHeader(code int)        { w.status = code }
func (w *pipeResponseWriter) Write(p []byte) (int, error) { return w.pw.Write(p) }
func (w *pipeResponseWriter) Flush()                      {}

func TestSSEHeartbeatAndShutdownDrainSynctest(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	synctest.Test(t, func(t *testing.T) {
		authSvc, err := auth.NewService("synctest-secret-32-bytes-minimum!!")
		require.NoError(t, err)
		metrics := telemetry.NewMetrics()
		logger := telemetry.NewLogger(&bytes.Buffer{})
		srv := httpapi.NewServer(httpapi.Deps{
			Logger:  logger,
			Auth:    authSvc,
			Metrics: metrics,
		})

		custID := uuid.New()
		orderID := uuid.New()
		tok, err := authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
		require.NoError(t, err)

		shutdownCtx, cancelApp := context.WithCancel(t.Context())
		h := tracking.NewHandler(tracking.Deps{
			Store: memOrderStore{snap: tracking.OrderSnapshot{
				ID:           orderID,
				CustomerID:   custID,
				RestaurantID: uuid.New(),
				Status:       domain.OrderStatusReady,
				EventSeq:     2,
				RestCoords:   domain.Coords{Lat: 12.9716, Lng: 77.5946},
				Dropoff:      domain.Coords{Lat: 12.9800, Lng: 77.6000},
				CreatedAt:    time.Now(),
			}},
			Subscriber:  memSubscriber{},
			Auth:        authSvc,
			Metrics:     metrics,
			Logger:      logger,
			ShutdownCtx: shutdownCtx,
		})
		h.Register(srv.API)

		pr, pw := io.Pipe()
		defer func() { _ = pr.Close() }()
		w := &pipeResponseWriter{header: make(http.Header), pw: pw}

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
			"/api/orders/"+orderID.String()+"/track?token="+tok, nil)
		req.Header.Set("Last-Event-ID", "2")

		done := make(chan struct{})
		go func() {
			defer close(done)
			defer func() { _ = pw.Close() }()
			srv.Router.ServeHTTP(w, req)
		}()

		reader := bufio.NewReader(pr)

		start := time.Now()
		// First byte must flush immediately (: connected\n\n).
		line1, err := reader.ReadString('\n')
		require.NoError(t, err)
		assert.Equal(t, ": connected\n", line1)
		sep1, err := reader.ReadString('\n')
		require.NoError(t, err)
		assert.Equal(t, "\n", sep1)

		// Fake clock advances 15s instantly when all goroutines are durably blocked -> : ping\n\n.
		linePing, err := reader.ReadString('\n')
		require.NoError(t, err)
		assert.Equal(t, ": ping\n", linePing)
		assert.Equal(t, 15*time.Second, time.Since(start))
		sep2, err := reader.ReadString('\n')
		require.NoError(t, err)
		assert.Equal(t, "\n", sep2)

		// Cancel shutdownCtx -> SSE handler must exit and decrement active_sse_streams to 0.
		cancelApp()
		<-done
		assert.Equal(t, int64(0), metrics.ActiveSSEStreams.Load())
	})

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
