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

type chanSub struct {
	ch chan string
}

func (s *chanSub) Subscribe(_ context.Context, _ string) (tracking.Subscription, error) {
	return &chanSubscription{ch: s.ch}, nil
}

type chanSubscription struct {
	ch chan string
}

func (s *chanSubscription) Channel() <-chan string { return s.ch }
func (s *chanSubscription) Close() error           { return nil }

func TestSSE_ArmsStaleTimerOnRiderAssignedStateEvent(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	synctest.Test(t, func(t *testing.T) {
		var logBuf bytes.Buffer
		logger := telemetry.NewLogger(&logBuf)
		authSvc, err := auth.NewService("test_jwt_secret_at_least_32_bytes_long")
		require.NoError(t, err)
		metrics := telemetry.NewMetrics()
		srv := httpapi.NewServer(httpapi.Deps{
			Logger:  logger,
			Auth:    authSvc,
			Metrics: metrics,
		})

		custID := uuid.New()
		orderID := uuid.New()
		tok, err := authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
		require.NoError(t, err)

		subCh := make(chan string, 4)
		loc := &toggleLocator{}
		loc.stale.Store(true) // Initially unassigned / no live loc on snapshot.
		shutdownCtx, cancelApp := context.WithCancel(t.Context())
		h := tracking.NewHandler(tracking.Deps{
			Store: memOrderStore{snap: tracking.OrderSnapshot{
				ID:           orderID,
				CustomerID:   custID,
				RestaurantID: uuid.New(),
				RiderID:      nil,
				Status:       domain.OrderStatusReady,
				EventSeq:     3,
				RestCoords:   domain.Coords{Lat: 12.9716, Lng: 77.5946},
				Dropoff:      domain.Coords{Lat: 12.9800, Lng: 77.6000},
				CreatedAt:    time.Now(),
			}},
			Subscriber:   &chanSub{ch: subCh},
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
		assert.Nil(t, snapBody["rider_location"])

		rawEv, mErr := json.Marshal(domain.TrackEvent{
			Kind:          domain.TrackEventKindStateEvent,
			OrderSeq:      4,
			OrderID:       orderID,
			Status:        domain.OrderStatusReady,
			RiderLocation: &domain.Coords{Lat: 12.9720, Lng: 77.5950},
			ETASeconds:    420,
			EventType:     "RIDER_ASSIGNED",
			OccurredAt:    time.Now().UTC(),
		})
		require.NoError(t, mErr)
		subCh <- string(rawEv)

		assignedFrame, err := readNextSSEFrame(reader)
		require.NoError(t, err)
		assert.Equal(t, "state_event", assignedFrame.event)
		var assignedBody tracking.FrameBody
		require.NoError(t, json.Unmarshal([]byte(assignedFrame.data), &assignedBody))
		assert.Equal(t, "RIDER_ASSIGNED", assignedBody.EventType)
		assert.Equal(t, 4, assignedBody.OrderSeq)
		assert.Equal(t, orderID, assignedBody.OrderID)
		assert.Equal(t, domain.OrderStatusReady, assignedBody.Status)
		assert.Equal(t, 420, assignedBody.ETASeconds)
		require.NotNil(t, assignedBody.RiderLocation)
		assert.InDelta(t, 12.9720, assignedBody.RiderLocation.Lat, 1e-6)
		assert.InDelta(t, 77.5950, assignedBody.RiderLocation.Lng, 1e-6)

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
			assert.Empty(t, res.frame.id)
			assert.Equal(t, 60*time.Second, time.Since(staleStart))
			var body tracking.FrameBody
			require.NoError(t, json.Unmarshal([]byte(res.frame.data), &body))
			assert.Equal(t, "LOCATION_STALE", body.EventType)
			assert.Equal(t, domain.OrderStatusReady, body.Status)
			assert.Nil(t, body.RiderLocation)
		case <-time.After(65 * time.Second):
			cancelApp()
			_ = pr.Close()
			<-done
			t.Fatal("expected LOCATION_STALE location_tick after RIDER_ASSIGNED with live RiderLocation")
		}

		cancelApp()
		_ = pr.Close()
		<-done
		assert.Equal(t, int64(0), metrics.ActiveSSEStreams.Load())
	})

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
