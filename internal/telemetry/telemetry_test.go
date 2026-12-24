package telemetry_test

import (
	"net"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/boobachad/mangodi/internal/telemetry"
)

func TestTrackConnStateTracksIdleTransitionsWithoutUnderflow(t *testing.T) {
	m := telemetry.NewMetrics()
	c1, s1 := net.Pipe()
	defer func() { _ = c1.Close(); _ = s1.Close() }()
	c2, s2 := net.Pipe()
	defer func() { _ = c2.Close(); _ = s2.Close() }()

	// Direct New -> Active -> Closed must never decrement IdleHTTPConns.
	m.TrackConnState(c1, http.StateNew)
	m.TrackConnState(c1, http.StateActive)
	m.TrackConnState(c1, http.StateClosed)
	assert.Zero(t, m.IdleHTTPConns.Load())

	m.TrackConnState(c2, http.StateNew)
	m.TrackConnState(c2, http.StateActive)
	m.TrackConnState(c2, http.StateIdle)
	m.TrackConnState(c2, http.StateIdle)
	assert.Equal(t, int64(1), m.IdleHTTPConns.Load())
	assert.Equal(t, int64(1), m.Snapshot().IdleHTTPConns)

	m.TrackConnState(c2, http.StateActive)
	assert.Zero(t, m.IdleHTTPConns.Load())

	m.TrackConnState(c2, http.StateIdle)
	assert.Equal(t, int64(1), m.IdleHTTPConns.Load())
	m.TrackConnState(c2, http.StateClosed)
	assert.Zero(t, m.IdleHTTPConns.Load())

	m.TrackConnState(c2, http.StateClosed)
	m.TrackConnState(c2, http.StateHijacked)
	assert.Zero(t, m.IdleHTTPConns.Load())
}
