package telemetry

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
)

type ctxKeyRequestID struct{}

// Metrics holds per-instance atomic observability counters with zero domain state.
type Metrics struct {
	ActiveSSEStreams atomic.Int64
	IdleHTTPConns    atomic.Int64

	connStates sync.Map
}

type MetricsSnapshot struct {
	ActiveSSEStreams int64 `json:"active_sse_streams"`
	IdleHTTPConns    int64 `json:"idle_http_conns"`
	Goroutines       int   `json:"goroutines"`
}

func NewMetrics() *Metrics {
	return &Metrics{}
}

// TrackConnState updates IdleHTTPConns across http.Server ConnState transitions
// without leaking closed or hijacked connections.
func (m *Metrics) TrackConnState(conn net.Conn, state http.ConnState) {
	if m == nil || conn == nil {
		return
	}
	switch state {
	case http.StateIdle:
		if prev, loaded := m.connStates.Swap(conn, state); !loaded || prev != http.StateIdle {
			m.IdleHTTPConns.Add(1)
		}
	case http.StateClosed, http.StateHijacked:
		if prev, loaded := m.connStates.LoadAndDelete(conn); loaded && prev == http.StateIdle {
			m.IdleHTTPConns.Add(-1)
		}
	case http.StateNew, http.StateActive:
		if prev, loaded := m.connStates.Swap(conn, state); loaded && prev == http.StateIdle {
			m.IdleHTTPConns.Add(-1)
		}
	}
}

func (m *Metrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		ActiveSSEStreams: m.ActiveSSEStreams.Load(),
		IdleHTTPConns:    m.IdleHTTPConns.Load(),
		Goroutines:       runtime.NumGoroutine(),
	}
}

func NewLogger(w io.Writer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
}

func WithRequestID(ctx context.Context, requestID string) context.Context {
	return context.WithValue(ctx, ctxKeyRequestID{}, requestID)
}

func RequestIDFromContext(ctx context.Context) string {
	v, _ := ctx.Value(ctxKeyRequestID{}).(string)
	return v
}
