package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/config"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestInitAppAndFourStepGracefulDrain(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	dbURL := testutil.DBURL()
	redisURL := testutil.RedisURL()
	testutil.AcquireDBLock(t, dbURL)

	cfg := config.Config{
		Port:                 "0",
		DatabaseURL:          dbURL,
		RedisURL:             redisURL,
		JWTSecret:            "dev_local_jwt_secret_change_me_32b",
		PaymentWebhookSecret: "whsec_aiopen_r2_test",
		EnableEvalHooks:      true,
		RateLimitAPIRPM:      600,
		LLMChain:             []string{"deterministic"},
	}

	shutdownCtx, cancelApp := context.WithCancel(t.Context())
	logBuf := &syncBuffer{}
	logger := telemetry.NewLogger(logBuf)

	application, err := initApp(t.Context(), shutdownCtx, cancelApp, cfg, logger)
	require.NoError(t, err)
	t.Cleanup(application.closeStorage)
	require.NoError(t, application.riverClient.Start(context.Background()))
	drained := false
	t.Cleanup(func() {
		if !drained {
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = application.riverClient.Stop(stopCtx)
		}
	})

	// Verify httpServer.ErrorLog is wired to slog at Error level.
	require.NotNil(t, application.httpServer.ErrorLog)
	application.httpServer.ErrorLog.Print("synthetic http server error")
	assert.Contains(t, logBuf.String(), "synthetic http server error")
	assert.Contains(t, logBuf.String(), "ERROR")

	// Verify /healthz (liveness) and /readyz (readiness) against real Postgres + Redis.
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil)
	application.httpServer.Handler.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"status":"ok"}`, rec.Body.String())

	recReady := httptest.NewRecorder()
	reqReady := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil)
	application.httpServer.Handler.ServeHTTP(recReady, reqReady)
	assert.Equal(t, http.StatusOK, recReady.Code)
	assert.JSONEq(t, `{"status":"ready"}`, recReady.Body.String())

	// Execute strict 4-step graceful drain.
	application.gracefulDrain()
	drained = true

	// After drain (pools closed + shutdownCtx cancelled), /healthz stays 200 (pure liveness) while /readyz returns 503.
	recPostLive := httptest.NewRecorder()
	reqPostLive := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil)
	application.httpServer.Handler.ServeHTTP(recPostLive, reqPostLive)
	assert.Equal(t, http.StatusOK, recPostLive.Code)

	recPostReady := httptest.NewRecorder()
	reqPostReady := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil)
	application.httpServer.Handler.ServeHTTP(recPostReady, reqPostReady)
	assert.Equal(t, http.StatusServiceUnavailable, recPostReady.Code)
	assert.Equal(t, "no-store", recPostReady.Header().Get("Cache-Control"))
	var readyErr struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(recPostReady.Body.Bytes(), &readyErr))
	assert.Equal(t, "SERVICE_UNAVAILABLE", readyErr.Error.Code)
	require.ErrorIs(t, shutdownCtx.Err(), context.Canceled)
	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestEvalHooksDisabledReturns404(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	dbURL := testutil.DBURL()
	redisURL := testutil.RedisURL()
	testutil.AcquireDBLock(t, dbURL)

	cfg := config.Config{
		Port:                 "0",
		DatabaseURL:          dbURL,
		RedisURL:             redisURL,
		JWTSecret:            "dev_local_jwt_secret_change_me_32b",
		PaymentWebhookSecret: "whsec_aiopen_r2_test",
		EnableEvalHooks:      false,
		RateLimitAPIRPM:      600,
		LLMChain:             []string{"deterministic"},
	}

	shutdownCtx, cancelApp := context.WithCancel(t.Context())
	logger := telemetry.NewLogger(&bytes.Buffer{})

	application, err := initApp(t.Context(), shutdownCtx, cancelApp, cfg, logger)
	require.NoError(t, err)
	t.Cleanup(application.closeStorage)

	for _, tc := range []struct {
		method string
		path   string
	}{
		{method: http.MethodPost, path: "/api/eval/actors"},
		{method: http.MethodGet, path: "/api/eval/metrics"},
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil)
		application.httpServer.Handler.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusNotFound, rec.Code)
		assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))

		var env struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
		assert.Equal(t, "NOT_FOUND", env.Error.Code)
	}
}
