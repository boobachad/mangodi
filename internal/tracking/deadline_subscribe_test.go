package tracking_test

import (
	"bytes"
	"context"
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
