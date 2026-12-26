package ratelimit_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/ratelimit"
)

func TestRateLimitMiddlewarePropagatesVerifiedClaimsToContext(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupTestEnv(t)

	riderID := uuid.New()
	tok, err := env.authSvc.IssueToken(riderID, domain.RoleRider, time.Hour)
	require.NoError(t, err)

	runCheck := func(t *testing.T, client *redis.Client) {
		t.Helper()
		srv := httpapi.NewServer(httpapi.Deps{Auth: env.authSvc})
		limiter := ratelimit.NewLimiter(client, ratelimit.Config{APIRPM: 600, LocationRPM: 60, SupportRPM: 30}, nil)
		srv.API.UseMiddleware(limiter.HumaMiddleware(srv.API, env.authSvc))

		var gotClaims auth.Claims
		var gotOK bool
		huma.Register(srv.API, huma.Operation{
			OperationID: "test-claims-propagation",
			Method:      http.MethodPost,
			Path:        "/api/ping",
		}, func(ctx context.Context, _ *struct{}) (*struct{}, error) {
			gotClaims, gotOK = auth.ClaimsFromContext(ctx)
			return &struct{}{}, nil
		})

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/ping", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		srv.Router.ServeHTTP(rec, req)

		require.Equal(t, http.StatusNoContent, rec.Code)
		require.True(t, gotOK, "expected verified auth.Claims in request context after rate-limit middleware")
		assert.Equal(t, riderID, gotClaims.ActorID)
		assert.Equal(t, domain.RoleRider, gotClaims.Role)
	}

	t.Run("normal_path", func(t *testing.T) {
		runCheck(t, env.redis)
	})

	t.Run("fail_open_path", func(t *testing.T) {
		badRDB := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 50 * time.Millisecond, MaxRetries: 0})
		t.Cleanup(func() { _ = badRDB.Close() })
		runCheck(t, badRDB)
	})
}
