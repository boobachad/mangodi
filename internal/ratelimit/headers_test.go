package ratelimit_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humachi"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/ratelimit"
	"github.com/boobachad/mangodi/internal/testutil"
)

func TestRateLimiter429DoesNotDuplicateHeaders(t *testing.T) {
	ctx := t.Context()
	rdb, err := db.NewRedisClient(testutil.RedisURL())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rdb.Close() })

	authSvc, err := auth.NewService("test-secret-key-at-least-32-bytes-long")
	require.NoError(t, err)

	actorID := uuid.New()
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, _ = rdb.Del(cleanCtx, ratelimit.Key(actorID.String(), ratelimit.GroupAPI)).Result()
	})

	token, err := authSvc.IssueToken(actorID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	lim := ratelimit.NewLimiter(rdb, ratelimit.Config{APIRPM: 1, Window: 10 * time.Second}, nil)
	r := chi.NewRouter()
	api := humachi.New(r, huma.DefaultConfig("test", "1.0.0"))
	api.UseMiddleware(lim.HumaMiddleware(api, authSvc))
	huma.Register(api, huma.Operation{
		OperationID: "ping",
		Method:      http.MethodGet,
		Path:        "/api/ping",
	}, func(_ context.Context, _ *struct{}) (*struct{}, error) {
		return &struct{}{}, nil
	})

	doReq := func() *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/ping", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec
	}

	first := doReq()
	require.Equal(t, http.StatusNoContent, first.Code)
	assert.Len(t, first.Header().Values("X-RateLimit-Limit"), 1)

	second := doReq()
	require.Equal(t, http.StatusTooManyRequests, second.Code)
	assert.Len(t, second.Header().Values("X-RateLimit-Limit"), 1, "429 must not emit duplicate X-RateLimit-Limit headers")
	assert.Len(t, second.Header().Values("X-RateLimit-Remaining"), 1)
	assert.Len(t, second.Header().Values("X-RateLimit-Reset"), 1)
	assert.Len(t, second.Header().Values("Retry-After"), 1)
}
