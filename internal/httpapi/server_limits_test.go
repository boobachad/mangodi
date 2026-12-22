package httpapi_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
)

func TestRecoverMiddleware_RepanicsErrAbortHandlerAndLogsStack(t *testing.T) {
	t.Run("repanics http.ErrAbortHandler", func(t *testing.T) {
		var buf bytes.Buffer
		logger := telemetry.NewLogger(&buf)
		mw := httpapi.RecoverMiddleware(logger)

		h := mw(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
			panic(http.ErrAbortHandler)
		}))

		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/abort", http.NoBody)

		var recovered any
		func() {
			defer func() {
				recovered = recover()
			}()
			h.ServeHTTP(rec, req)
		}()

		require.Equal(t, http.ErrAbortHandler, recovered)
		require.Empty(t, rec.Body.String())
		require.Empty(t, buf.String())
	})

	t.Run("recovers regular panic with stack trace", func(t *testing.T) {
		var buf bytes.Buffer
		logger := telemetry.NewLogger(&buf)
		mw := httpapi.RecoverMiddleware(logger)

		h := mw(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
			panic("unexpected boom")
		}))

		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/boom", http.NoBody)
		h.ServeHTTP(rec, req)

		require.Equal(t, http.StatusInternalServerError, rec.Code)
		require.Contains(t, buf.String(), `"stack"`)
		require.Contains(t, buf.String(), "TestRecoverMiddleware_RepanicsErrAbortHandlerAndLogsStack")
	})
}
