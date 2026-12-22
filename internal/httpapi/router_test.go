package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
)

type testEchoInput struct {
	Body struct {
		Count int `json:"count" minimum:"1"`
	}
}

type testEchoOutput struct {
	Body struct {
		Count int `json:"count"`
	}
}

func TestRouterCoreEndpointsAndUniformErrorEnvelope(t *testing.T) {
	defer goleak.VerifyNone(t)

	var logBuf bytes.Buffer
	logger := telemetry.NewLogger(&logBuf)
	authSvc, err := auth.NewService("test_jwt_secret_at_least_32_bytes!")
	require.NoError(t, err)

	srv := httpapi.NewServer(httpapi.Deps{
		Logger: logger,
		Auth:   authSvc,
		HealthCheck: func(_ context.Context) error {
			return nil
		},
	})

	huma.Register(srv.API, huma.Operation{
		OperationID: "test-internal-err",
		Method:      http.MethodGet,
		Path:        "/api/test/boom",
	}, func(ctx context.Context, _ *struct{}) (*struct{}, error) {
		wrapped := domain.WrapAppError(
			http.StatusInternalServerError,
			domain.ErrCodeInternalError,
			"query failed",
			errors.New("sensitive db password leaked"),
		)
		return nil, httpapi.ToHumaError(ctx, logger, wrapped)
	})

	huma.Register(srv.API, huma.Operation{
		OperationID: "test-500-api-err",
		Method:      http.MethodGet,
		Path:        "/api/test/boom-api",
	}, func(ctx context.Context, _ *struct{}) (*struct{}, error) {
		raw := huma.ErrorWithHeaders(
			httpapi.NewAPIError(http.StatusInternalServerError, domain.ErrCodeInternalError, "raw sql secret"),
			http.Header{"X-Secret-Header": []string{"leak"}},
		)
		return nil, httpapi.ToHumaError(ctx, logger, raw)
	})

	huma.Register(srv.API, huma.Operation{
		OperationID: "test-rate-limit",
		Method:      http.MethodGet,
		Path:        "/api/test/ratelimit",
	}, func(ctx context.Context, _ *struct{}) (*struct{}, error) {
		hdrs := http.Header{
			"Retry-After":       []string{"42"},
			"X-Ratelimit-Limit": []string{"600"},
		}
		errWithHdrs := huma.ErrorWithHeaders(
			httpapi.NewAPIError(http.StatusTooManyRequests, domain.ErrCodeRateLimited, "too many requests"),
			hdrs,
		)
		return nil, httpapi.ToHumaError(ctx, logger, errWithHdrs)
	})

	huma.Register(srv.API, huma.Operation{
		OperationID: "test-echo",
		Method:      http.MethodPost,
		Path:        "/api/test/echo",
	}, func(_ context.Context, in *testEchoInput) (*testEchoOutput, error) {
		out := &testEchoOutput{}
		out.Body.Count = in.Body.Count
		return out, nil
	})

	srv.Router.Get("/api/test/panic", func(_ http.ResponseWriter, _ *http.Request) {
		panic("boom panic")
	})

	srv.Router.Get("/api/test/panic-flushed", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		panic("late flushed stream panic")
	})

	srv.Router.Get("/api/test/deadline", func(w http.ResponseWriter, r *http.Request) {
		if _, ok := r.Context().Deadline(); !ok {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	assert.NotContains(t, rec.Body.String(), "$schema")
	assert.JSONEq(t, `{"status":"ok"}`, rec.Body.String())

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusFound, rec.Code)
	assert.Equal(t, "/docs", rec.Header().Get("Location"))

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/docs", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Header().Get("Content-Type"), "text/html")

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/openapi.yaml", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "openapi:")

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/does-not-exist", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	assertErrorEnvelope(t, rec.Body.Bytes(), "NOT_FOUND")

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/healthz", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	assertErrorEnvelope(t, rec.Body.Bytes(), "METHOD_NOT_ALLOWED")

	logBuf.Reset()
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/test/boom", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	assert.NotContains(t, rec.Body.String(), "sensitive db password leaked")
	assert.Contains(t, logBuf.String(), "sensitive db password leaked")
	assertErrorEnvelope(t, rec.Body.Bytes(), "INTERNAL_ERROR")

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/test/boom-api", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Empty(t, rec.Header().Get("X-Secret-Header"))
	assert.NotContains(t, rec.Body.String(), "raw sql secret")
	assertErrorEnvelope(t, rec.Body.Bytes(), "INTERNAL_ERROR")
}

func assertErrorEnvelope(t *testing.T, body []byte, expectedCode string) {
	t.Helper()
	var env struct {
		Error struct {
			Code    string   `json:"code"`
			Message string   `json:"message"`
			Details []string `json:"details"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(body, &env))
	assert.Equal(t, expectedCode, env.Error.Code)
	assert.NotEmpty(t, env.Error.Message)
	assert.NotNil(t, env.Error.Details)
}
