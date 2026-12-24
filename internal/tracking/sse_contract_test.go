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
