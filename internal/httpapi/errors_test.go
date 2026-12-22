package httpapi_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humachi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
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

func TestRegisterErrorHandlersConcurrentAnd5xxMsg(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	var logBuf syncBuffer
	logger := telemetry.NewLogger(&logBuf)

	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			<-start
			httpapi.RegisterErrorHandlers(logger)
			err := huma.NewError(http.StatusInternalServerError, "secret db host leaked")
			assert.Equal(t, http.StatusInternalServerError, err.GetStatus())
			assert.Equal(t, "internal server error", err.Error())
			assert.NotContains(t, err.Error(), "secret db host leaked")
		})
	}
	close(start)
	wg.Wait()

	logs := logBuf.String()
	assert.Contains(t, logs, "secret db host leaked")
	assert.Contains(t, logs, "internal server error")

	req := httptest.NewRequestWithContext(
		telemetry.WithRequestID(t.Context(), "req-err-ctx-1"),
		http.MethodGet,
		"/boom",
		nil,
	)
	rec := httptest.NewRecorder()
	hctx := humachi.NewContext(&huma.Operation{Method: http.MethodGet, Path: "/boom"}, req, rec)

	se := huma.NewErrorWithContext(hctx, http.StatusInternalServerError, "upstream panic detail")
	assert.Equal(t, http.StatusInternalServerError, se.GetStatus())
	assert.Equal(t, "internal server error", se.Error())
	assert.NotContains(t, se.Error(), "upstream panic detail")

	logs = logBuf.String()
	assert.Contains(t, logs, "upstream panic detail")
	assert.Contains(t, logs, "req-err-ctx-1")

	var nilHCtx huma.Context
	require.NotPanics(t, func() {
		_ = huma.NewErrorWithContext(nilHCtx, http.StatusInternalServerError, "nil ctx boom")
	})
	assert.Contains(t, logBuf.String(), "nil ctx boom")
}
