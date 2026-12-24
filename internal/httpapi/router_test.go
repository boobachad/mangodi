package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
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

type testTrackInput struct {
	ID string `path:"id"`
}

func TestRouterCoreEndpointsAndUniformErrorEnvelope(t *testing.T) {
	defer goleak.VerifyNone(t)

	var logBuf bytes.Buffer
	logger := telemetry.NewLogger(&logBuf)
	authSvc, err := auth.NewService("test_jwt_secret_at_least_32_bytes!")
	require.NoError(t, err)

	srv := httpapi.NewServer(httpapi.Deps{
		Logger:  logger,
		Auth:    authSvc,
		Metrics: telemetry.NewMetrics(),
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

	huma.Register(srv.API, huma.Operation{
		OperationID: "test-track-err",
		Method:      http.MethodGet,
		Path:        "/api/orders/{id}/track",
	}, func(_ context.Context, _ *testTrackInput) (*struct{}, error) {
		return nil, httpapi.NewAPIError(http.StatusNotFound, domain.ErrCodeNotFound, "order not found")
	})

	srv.Router.Get("/api/test/panic", func(_ http.ResponseWriter, _ *http.Request) {
		panic("boom panic")
	})

	srv.Router.Get("/api/test/panic-flushed", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		panic("late flushed stream panic")
	})

	srv.Router.Get("/api/orders/a/b/track", func(w http.ResponseWriter, r *http.Request) {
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

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/test/ratelimit", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusTooManyRequests, rec.Code)
	assert.Equal(t, "42", rec.Header().Get("Retry-After"))
	assert.Equal(t, "600", rec.Header().Get("X-Ratelimit-Limit"))
	assertErrorEnvelope(t, rec.Body.Bytes(), "RATE_LIMITED")

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/test/echo", bytes.NewBufferString(`{invalid`))
	req.Header.Set("Content-Type", "application/json")
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.NotContains(t, rec.Body.String(), "$schema")
	assertErrorEnvelope(t, rec.Body.Bytes(), "BAD_REQUEST")

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/test/echo", bytes.NewBufferString(`{"count":1}`))
	req.Header.Set("Content-Type", "text/plain")
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusUnsupportedMediaType, rec.Code)
	assert.NotContains(t, rec.Body.String(), "$schema")
	assertErrorEnvelope(t, rec.Body.Bytes(), "BAD_REQUEST")

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/test/echo", bytes.NewBufferString(`{"count":0}`))
	req.Header.Set("Content-Type", "application/json")
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusUnprocessableEntity, rec.Code)
	assert.NotContains(t, rec.Body.String(), "$schema")
	assertErrorEnvelope(t, rec.Body.Bytes(), "VALIDATION_ERROR")

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/test/echo", bytes.NewBufferString(`{"count":5}`))
	req.Header.Set("Content-Type", "application/json")
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.NotContains(t, rec.Body.String(), "$schema")
	assert.JSONEq(t, `{"count":5}`, rec.Body.String())

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/orders/abc/track", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	assertErrorEnvelope(t, rec.Body.Bytes(), "NOT_FOUND")

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/orders/a/b/track", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))

	logBuf.Reset()
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/test/panic", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	reqID := rec.Header().Get("X-Request-ID")
	assert.NotEmpty(t, reqID)
	assert.Contains(t, logBuf.String(), reqID)

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/test/panic-flushed", nil)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Empty(t, rec.Body.String())

	overlongID := strings.Repeat("a", 200)
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil)
	req.Header.Set("X-Request-ID", overlongID)
	srv.Router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	gotID := rec.Header().Get("X-Request-ID")
	assert.NotEqual(t, overlongID, gotID)
	_, parseErr := uuid.Parse(gotID)
	assert.NoError(t, parseErr, "replaced X-Request-ID must be a valid UUID, got %q", gotID)
}

func TestForwardedProtoAndOriginVerify(t *testing.T) {
	defer goleak.VerifyNone(t)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/docs", nil)
	req.Header.Set("CloudFront-Forwarded-Proto", "https")
	req.Header.Set("X-Forwarded-Proto", "http")
	assert.Equal(t, "https", httpapi.PublicScheme(req))

	req2 := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/docs", nil)
	req2.Header.Set("X-Forwarded-Proto", "https")
	assert.Equal(t, "https", httpapi.PublicScheme(req2))

	authSvc, err := auth.NewService("test_jwt_secret_at_least_32_bytes!")
	require.NoError(t, err)
	srv := httpapi.NewServer(httpapi.Deps{
		Auth:               authSvc,
		Metrics:            telemetry.NewMetrics(),
		OriginVerifySecret: "secret_origin_token",
	})

	rec := httptest.NewRecorder()
	reqNonLoopback := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil)
	reqNonLoopback.RemoteAddr = "203.0.113.10:44321"
	srv.Router.ServeHTTP(rec, reqNonLoopback)
	assert.Equal(t, http.StatusForbidden, rec.Code)
	assertErrorEnvelope(t, rec.Body.Bytes(), "FORBIDDEN")

	for _, proxyHdr := range []struct {
		key string
		val string
	}{
		{key: "X-Forwarded-For", val: "198.51.100.7"},
		{key: "Forwarded", val: "for=198.51.100.7"},
		{key: "X-Real-IP", val: "198.51.100.7"},
		{key: "X-Forwarded-Host", val: "api.example.com"},
	} {
		rec = httptest.NewRecorder()
		reqProxied := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil)
		reqProxied.RemoteAddr = "127.0.0.1:54321"
		reqProxied.Header.Set(proxyHdr.key, proxyHdr.val)
		srv.Router.ServeHTTP(rec, reqProxied)
		assert.Equal(t, http.StatusForbidden, rec.Code, "header %s should block loopback bypass", proxyHdr.key)
		assertErrorEnvelope(t, rec.Body.Bytes(), "FORBIDDEN")
	}

	rec = httptest.NewRecorder()
	reqValid := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil)
	reqValid.RemoteAddr = "203.0.113.10:44321"
	reqValid.Header.Set("X-Origin-Verify", "secret_origin_token")
	srv.Router.ServeHTTP(rec, reqValid)
	assert.Equal(t, http.StatusOK, rec.Code)

	rec = httptest.NewRecorder()
	reqLoopback := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil)
	reqLoopback.RemoteAddr = "127.0.0.1:54321"
	srv.Router.ServeHTTP(rec, reqLoopback)
	assert.Equal(t, http.StatusOK, rec.Code)

	httpSrv := httpapi.NewHTTPServer(":8080", srv.Router)
	assert.Zero(t, httpSrv.WriteTimeout)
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
