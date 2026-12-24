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
	"sync/atomic"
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

type toggleLocator struct {
	stale atomic.Bool
}

func (l *toggleLocator) FindNearbyOnline(_ context.Context, _, _, _ float64) ([]domain.NearbyRider, error) {
	return nil, nil
}

func (l *toggleLocator) GetRiderLocation(_ context.Context, _ uuid.UUID) (*domain.Coords, error) {
	if l.stale.Load() {
		return nil, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "rider location stale")
	}
	return &domain.Coords{Lat: 12.9720, Lng: 77.5950}, nil
}

func (l *toggleLocator) IsRiderOnline(_ context.Context, _ uuid.UUID) (bool, error) {
	return !l.stale.Load(), nil
}

func (l *toggleLocator) CountOnlineRiders(_ context.Context) (int64, error) {
	return 1, nil
}

func TestSSEStaleRiderPushesNilLocationTickAfter60sSynctest(t *testing.T) {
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
		riderID := uuid.New()
		orderID := uuid.New()
		tok, err := authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
		require.NoError(t, err)

		loc := &toggleLocator{}
		shutdownCtx, cancelApp := context.WithCancel(t.Context())
		h := tracking.NewHandler(tracking.Deps{
			Store: memOrderStore{snap: tracking.OrderSnapshot{
				ID:           orderID,
				CustomerID:   custID,
				RestaurantID: uuid.New(),
				RiderID:      &riderID,
				Status:       domain.OrderStatusPickedUp,
				EventSeq:     4,
				RestCoords:   domain.Coords{Lat: 12.9716, Lng: 77.5946},
				Dropoff:      domain.Coords{Lat: 12.9800, Lng: 77.6000},
				CreatedAt:    time.Now(),
			}},
			Subscriber:   memSubscriber{},
			RiderLocator: loc,
			Auth:         authSvc,
			Metrics:      metrics,
			Logger:       logger,
			ShutdownCtx:  shutdownCtx,
		})
		h.Register(srv.API)

		pr, pw := io.Pipe()
		defer func() { _ = pr.Close() }()
		w := &pipeResponseWriter{header: make(http.Header), pw: pw}

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
			"/api/orders/"+orderID.String()+"/track?token="+tok, nil)

		done := make(chan struct{})
		go func() {
			defer close(done)
			defer func() { _ = pw.Close() }()
			srv.Router.ServeHTTP(w, req)
		}()

		reader := bufio.NewReader(pr)

		snap, err := readNextSSEFrame(reader)
		require.NoError(t, err)
		assert.Equal(t, "snapshot", snap.event)
		var snapBody map[string]any
		require.NoError(t, json.Unmarshal([]byte(snap.data), &snapBody))
		assert.NotNil(t, snapBody["rider_location"])

		loc.stale.Store(true)

		type sseReadResult struct {
			frame sseFrame
			err   error
		}
		staleStart := time.Now()
		frameCh := make(chan sseReadResult, 1)
		go func() {
			for {
				f, rErr := readNextSSEFrame(reader)
				if rErr != nil {
					frameCh <- sseReadResult{err: rErr}
					return
				}
				if f.event == "location_tick" {
					frameCh <- sseReadResult{frame: f}
					return
				}
			}
		}()

		select {
		case res := <-frameCh:
			require.NoError(t, res.err)
			assert.Empty(t, res.frame.id, "location_tick must not emit an SSE id:")
			assert.Equal(t, 60*time.Second, time.Since(staleStart))
			var body tracking.FrameBody
			require.NoError(t, json.Unmarshal([]byte(res.frame.data), &body))
			assert.Equal(t, "LOCATION_STALE", body.EventType)
			assert.Equal(t, domain.OrderStatusPickedUp, body.Status)
			assert.Nil(t, body.RiderLocation, "stale location_tick must clear rider_location to nil")
		case <-time.After(65 * time.Second):
			cancelApp()
			_ = pr.Close()
			<-done
			t.Fatal("expected mid-stream stale location_tick with rider_location=nil after 60s of rider silence")
		}

		cancelApp()
		_ = pr.Close()
		<-done
		assert.Equal(t, int64(0), metrics.ActiveSSEStreams.Load())
	})

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestTerminalSSEReturns204OnReconnectAndClosesMidStream(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupTrackingTestEnv(t)

	client := &http.Client{}

	streamCtx, cancelStream := context.WithCancel(t.Context())
	defer cancelStream()
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet,
		env.httpSrv.URL+"/api/orders/"+env.orderID.String()+"/track?token="+env.customerTok, nil)
	require.NoError(t, err)

	resp, err := client.Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	reader := bufio.NewReader(resp.Body)
	snapFrame, err := readNextSSEFrame(reader)
	require.NoError(t, err)
	assert.Equal(t, "snapshot", snapFrame.event)

	delivered := domain.TrackEvent{
		Kind:       domain.TrackEventKindStateEvent,
		OrderSeq:   6,
		OrderID:    env.orderID,
		Status:     domain.OrderStatusDelivered,
		ETASeconds: 0,
		EventType:  "ORDER_DELIVERED",
		OccurredAt: time.Now().UTC(),
	}
	payload, err := json.Marshal(delivered)
	require.NoError(t, err)
	require.NoError(t, env.redis.Publish(t.Context(), domain.OrderTrackChannel(env.orderID), payload).Err())

	termFrame, err := readNextSSEFrame(reader)
	require.NoError(t, err)
	assert.Equal(t, "state_event", termFrame.event)
	assert.Equal(t, "6", termFrame.id)
	var termBody tracking.FrameBody
	require.NoError(t, json.Unmarshal([]byte(termFrame.data), &termBody))
	assert.Equal(t, "ORDER_DELIVERED", termBody.EventType)
	assert.Equal(t, 6, termBody.OrderSeq)
	assert.Equal(t, env.orderID, termBody.OrderID)
	assert.Equal(t, domain.OrderStatusDelivered, termBody.Status)
	assert.Equal(t, 0, termBody.ETASeconds)

	_, eofErr := readNextSSEFrame(reader)
	require.ErrorIs(t, eofErr, io.EOF, "mid-stream DELIVERED must trigger clean server-initiated EOF")
	_ = resp.Body.Close()

	require.Eventually(t, func() bool {
		return env.metrics.ActiveSSEStreams.Load() == 0
	}, 2*time.Second, 20*time.Millisecond)

	_, err = env.pools.API.Exec(t.Context(), `
		UPDATE orders SET status = 'DELIVERED', event_seq = 6 WHERE id = $1
	`, env.orderID)
	require.NoError(t, err)

	for _, lastID := range []string{"6", "9"} {
		rReq, rErr := http.NewRequestWithContext(t.Context(), http.MethodGet,
			env.httpSrv.URL+"/api/orders/"+env.orderID.String()+"/track?token="+env.customerTok, nil)
		require.NoError(t, rErr)
		rReq.Header.Set("Last-Event-ID", lastID)

		rResp, doErr := client.Do(rReq)
		require.NoError(t, doErr)
		assert.Equal(t, http.StatusNoContent, rResp.StatusCode, "Last-Event-ID=%s on terminal order must return 204", lastID)
		_ = rResp.Body.Close()
	}

	assert.Equal(t, int64(0), env.metrics.ActiveSSEStreams.Load())
	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
