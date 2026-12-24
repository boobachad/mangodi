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

type chanSubscriber struct {
	ch chan string
}

func (s *chanSubscriber) Subscribe(_ context.Context, _ string) (tracking.Subscription, error) {
	return &memSub{ch: s.ch}, nil
}

func TestSSEStaleStateEventDoesNotRegressSnapshotStatus(t *testing.T) {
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

		sub := &chanSubscriber{ch: make(chan string, 4)}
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
			Subscriber:   sub,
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

		staleEv, err := json.Marshal(domain.TrackEvent{
			Kind:      domain.TrackEventKindStateEvent,
			OrderID:   orderID,
			OrderSeq:  3,
			Status:    domain.OrderStatusReady,
			EventType: "ORDER_READY",
		})
		require.NoError(t, err)
		sub.ch <- string(staleEv)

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
			assert.Equal(t, 60*time.Second, time.Since(staleStart))
			var body tracking.FrameBody
			require.NoError(t, json.Unmarshal([]byte(res.frame.data), &body))
			assert.Equal(t, "LOCATION_STALE", body.EventType)
			assert.Equal(t, domain.OrderStatusPickedUp, body.Status,
				"stale state_event must not regress tracked snapshot status")
			assert.Nil(t, body.RiderLocation)
		case <-time.After(65 * time.Second):
			cancelApp()
			_ = pr.Close()
			<-done
			t.Fatal("timed out waiting for LOCATION_STALE frame")
		}

		cancelApp()
		_ = pr.Close()
		<-done
		assert.Equal(t, int64(0), metrics.ActiveSSEStreams.Load())
	})

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
