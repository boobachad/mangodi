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
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
)

func TestHealthzFailureReturnsServiceUnavailableCode(t *testing.T) {
	authSvc, err := auth.NewService("test-secret-must-be-at-least-32-bytes!!")
	require.NoError(t, err)

	srv := httpapi.NewServer(httpapi.Deps{
		Logger: telemetry.NewLogger(&bytes.Buffer{}),
		Auth:   authSvc,
		HealthCheck: func(_ context.Context) error {
			return errors.New("postgres down")
		},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", http.NoBody)
	rec := httptest.NewRecorder()
	srv.Router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusServiceUnavailable, rec.Code)

	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
	require.Equal(t, "SERVICE_UNAVAILABLE", env.Error.Code)
}

func TestPayloadTooLargeReturnsPayloadTooLargeCode(t *testing.T) {
	authSvc, err := auth.NewService("test-secret-must-be-at-least-32-bytes!!")
	require.NoError(t, err)

	srv := httpapi.NewServer(httpapi.Deps{
		Logger: telemetry.NewLogger(&bytes.Buffer{}),
		Auth:   authSvc,
	})

	type echoIn struct {
		RawBody []byte
	}
	huma.Register(srv.API, huma.Operation{
		OperationID:  "test-small-body",
		Method:       http.MethodPost,
		Path:         "/api/test-limit",
		MaxBodyBytes: 16,
	}, func(_ context.Context, _ *echoIn) (*struct{}, error) {
		return &struct{}{}, nil
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/test-limit", bytes.NewReader(bytes.Repeat([]byte("a"), 32)))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.Router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)

	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
	require.Equal(t, "PAYLOAD_TOO_LARGE", env.Error.Code)
}
