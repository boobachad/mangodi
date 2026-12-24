package tracking_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"testing"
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

type deadlineRecorderWriter struct {
	mu           sync.Mutex
	header       http.Header
	buf          bytes.Buffer
	status       int
	deadlines    []time.Time
	deadlineErr  error
	failOnSetNum int
	setCount     int
}

func (w *deadlineRecorderWriter) Header() http.Header  { return w.header }
func (w *deadlineRecorderWriter) WriteHeader(code int) { w.status = code }
func (w *deadlineRecorderWriter) Flush()               {}
func (w *deadlineRecorderWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *deadlineRecorderWriter) SetWriteDeadline(t time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.setCount++
	w.deadlines = append(w.deadlines, t)
	if w.deadlineErr != nil && (w.failOnSetNum == 0 || w.setCount >= w.failOnSetNum) {
		return w.deadlineErr
	}
	return nil
}

type failingSubscriber struct{ err error }

func (f failingSubscriber) Subscribe(_ context.Context, _ string) (tracking.Subscription, error) {
	return nil, f.err
}

type trackedSub struct {
	ch     chan string
	closed atomic.Bool
}

func (s *trackedSub) Channel() <-chan string { return s.ch }
func (s *trackedSub) Close() error {
	s.closed.Store(true)
	return nil
}

type staticSubProvider struct{ sub tracking.Subscription }

func (p staticSubProvider) Subscribe(_ context.Context, _ string) (tracking.Subscription, error) {
	return p.sub, nil
}

type failSecondLoadStore struct {
	snap  tracking.OrderSnapshot
	calls atomic.Int32
}

func (m *failSecondLoadStore) LoadOrderSnapshot(_ context.Context, _ uuid.UUID) (tracking.OrderSnapshot, error) {
	if m.calls.Add(1) == 1 {
		return m.snap, nil
	}
	return tracking.OrderSnapshot{}, errors.New("db reload failed")
}

func (m *failSecondLoadStore) EventExists(_ context.Context, _ uuid.UUID, _ int) (bool, error) {
	return false, nil
}

func (m *failSecondLoadStore) ListMissedEvents(_ context.Context, _ uuid.UUID, _ int) ([]tracking.StoredEvent, error) {
	return nil, nil
}

func TestSSEWriteDeadlineSetAndClearedPerWrite(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	authSvc, err := auth.NewService("deadline-secret-32-bytes-minimum!!")
	require.NoError(t, err)
	metrics := telemetry.NewMetrics()
	logger := telemetry.NewLogger(&bytes.Buffer{})
	srv := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: authSvc, Metrics: metrics})

	custID := uuid.New()
	orderID := uuid.New()
	tok, err := authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	sub := &trackedSub{ch: make(chan string, 4)}
	shutdownCtx, cancelApp := context.WithCancel(t.Context())
	t.Cleanup(cancelApp)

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
		Subscriber:        staticSubProvider{sub: sub},
		Auth:              authSvc,
		Metrics:           metrics,
		Logger:            logger,
		ShutdownCtx:       shutdownCtx,
		HeartbeatInterval: 15 * time.Millisecond,
	})
	h.Register(srv.API)

	// Fail on the 5th SetWriteDeadline call (the heartbeat write) to exercise timeout teardown.
	before := time.Now()
	w := &deadlineRecorderWriter{
		header:       make(http.Header),
		deadlineErr:  os.ErrDeadlineExceeded,
		failOnSetNum: 5,
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		"/api/orders/"+orderID.String()+"/track?token="+tok, nil)
	srv.Router.ServeHTTP(w, req)
	after := time.Now()

	assert.Equal(t, int64(0), metrics.ActiveSSEStreams.Load())
	assert.True(t, sub.closed.Load())

	w.mu.Lock()
	deadlines := append([]time.Time(nil), w.deadlines...)
	w.mu.Unlock()

	require.GreaterOrEqual(t, len(deadlines), 5)
	assert.True(t, deadlines[0].IsZero(), "initial preStreamMiddleware clear must be zero")
	assert.False(t, deadlines[1].IsZero(), "snapshot write must set ~now+5s deadline")
	assert.True(t, !deadlines[1].Before(before.Add(4*time.Second)) && !deadlines[1].After(after.Add(6*time.Second)),
		"snapshot deadline %v out of expected [now+4s, now+6s] window", deadlines[1])
	assert.True(t, deadlines[3].IsZero(), "snapshot write must clear deadline afterward")
	assert.False(t, deadlines[4].IsZero(), "heartbeat write must set deadline before aborting")

	// Also verify http.ErrNotSupported does not abort writes (e.g., ResponseRecorder compatibility).
	t.Run("ErrNotSupported allowed", func(t *testing.T) {
		sub2 := &trackedSub{ch: make(chan string, 1)}
		sc2, cancel2 := context.WithCancel(t.Context())
		t.Cleanup(cancel2)
		srv2 := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: authSvc, Metrics: metrics})
		h2 := tracking.NewHandler(tracking.Deps{
			Store: memOrderStore{snap: tracking.OrderSnapshot{
				ID:           orderID,
				CustomerID:   custID,
				RestaurantID: uuid.New(),
				Status:       domain.OrderStatusDelivered,
				EventSeq:     5,
				RestCoords:   domain.Coords{Lat: 12.9716, Lng: 77.5946},
				Dropoff:      domain.Coords{Lat: 12.9800, Lng: 77.6000},
				CreatedAt:    time.Now(),
			}},
			Subscriber:  staticSubProvider{sub: sub2},
			Auth:        authSvc,
			Metrics:     metrics,
			Logger:      logger,
			ShutdownCtx: sc2,
		})
		h2.Register(srv2.API)

		w2 := &deadlineRecorderWriter{header: make(http.Header), deadlineErr: http.ErrNotSupported}
		req2 := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
			"/api/orders/"+orderID.String()+"/track?token="+tok, nil)
		srv2.Router.ServeHTTP(w2, req2)
		assert.Contains(t, w2.buf.String(), "SNAPSHOT")
		assert.Equal(t, int64(0), metrics.ActiveSSEStreams.Load())
	})

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestSSESubscribeFailureReturns503NoStore(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	authSvc, err := auth.NewService("subfail-secret-32-bytes-minimum!!!")
	require.NoError(t, err)
	metrics := telemetry.NewMetrics()
	logger := telemetry.NewLogger(&bytes.Buffer{})
	srv := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: authSvc, Metrics: metrics})

	custID := uuid.New()
	orderID := uuid.New()
	tok, err := authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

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
		Subscriber: failingSubscriber{err: errors.New("redis down")},
		Auth:       authSvc,
		Metrics:    metrics,
		Logger:     logger,
	})
	h.Register(srv.API)

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		"/api/orders/"+orderID.String()+"/track?token="+tok, nil)
	srv.Router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
	assert.Equal(t, string(domain.ErrCodeServiceUnavailable), env.Error.Code)
	assert.Equal(t, int64(0), metrics.ActiveSSEStreams.Load())
}

func TestSSEPostSubscribeSnapshotErrorAbortsStream(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	authSvc, err := auth.NewService("reload-secret-32-bytes-minimum!!!!")
	require.NoError(t, err)
	metrics := telemetry.NewMetrics()
	var logBuf bytes.Buffer
	logger := telemetry.NewLogger(&logBuf)
	srv := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: authSvc, Metrics: metrics})

	custID := uuid.New()
	orderID := uuid.New()
	tok, err := authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	sub := &trackedSub{ch: make(chan string, 4)}
	store := &failSecondLoadStore{snap: tracking.OrderSnapshot{
		ID:           orderID,
		CustomerID:   custID,
		RestaurantID: uuid.New(),
		Status:       domain.OrderStatusReady,
		EventSeq:     2,
		RestCoords:   domain.Coords{Lat: 12.9716, Lng: 77.5946},
		Dropoff:      domain.Coords{Lat: 12.9800, Lng: 77.6000},
		CreatedAt:    time.Now(),
	}}

	h := tracking.NewHandler(tracking.Deps{
		Store:      store,
		Subscriber: staticSubProvider{sub: sub},
		Auth:       authSvc,
		Metrics:    metrics,
		Logger:     logger,
	})
	h.Register(srv.API)

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		"/api/orders/"+orderID.String()+"/track?token="+tok, nil)
	srv.Router.ServeHTTP(rec, req)

	assert.Empty(t, rec.Body.String(), "must emit zero SSE frames on post-subscribe reload error")
	assert.True(t, sub.closed.Load(), "subscription must be closed on abort")
	assert.Equal(t, int64(0), metrics.ActiveSSEStreams.Load())
	assert.Contains(t, logBuf.String(), "sse post-subscribe snapshot reload failed")
}
