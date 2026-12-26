package support_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/support"
	"github.com/boobachad/mangodi/internal/telemetry"
)

func TestCircuitBreaker_Threshold3AndSuccessReset(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	synctest.Test(t, func(t *testing.T) {
		cb := support.NewCircuitBreaker(60 * time.Second)
		require.True(t, cb.Allow("groq"))

		cb.Trip("groq")
		require.True(t, cb.Allow("groq"), "1st failure must not open circuit")
		cb.Trip("groq")
		require.True(t, cb.Allow("groq"), "2nd failure must not open circuit")

		cb.RecordSuccess("groq")
		cb.Trip("groq")
		cb.Trip("groq")
		require.True(t, cb.Allow("groq"), "success must reset consecutive failure streak")

		cb.Trip("groq")
		require.False(t, cb.Allow("groq"), "3rd consecutive failure must open circuit")
		require.True(t, cb.Allow("bedrock"), "circuit breaker must stay isolated per provider")

		<-time.After(59 * time.Second)
		require.False(t, cb.Allow("groq"), "circuit must stay open at 59s")

		<-time.After(2 * time.Second)
		require.True(t, cb.Allow("groq"), "circuit must close after 60s")
	})
}

func TestHandler_HTTP429DoesNotTripCircuitBreaker(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	var calls atomic.Int32
	srvLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n <= 4 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate_limit_exceeded"}`))
			return
		}
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		msgs, _ := req["messages"].([]any)
		w.Header().Set("Content-Type", "application/json")
		if len(msgs) <= 2 {
			_, _ = w.Write([]byte(`{"model":"groq-test","choices":[{"message":{"role":"assistant","tool_calls":[{"id":"c1","type":"function","function":{"name":"get_order_state","arguments":"{}"}}]}}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"model":"groq-test","choices":[{"message":{"role":"assistant","content":"Your order is READY and waiting for a rider."}}]}`))
	}))
	defer srvLLM.Close()

	client := support.NewOpenAIClient(support.OpenAIConfig{
		Provider: support.ProviderGroq,
		Endpoint: srvLLM.URL,
		APIKey:   "test-key",
		Model:    "groq-test",
	}, nil)

	env := setupDBEnv(t)

	logger := telemetry.NewLogger(io.Discard)
	srv := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: env.authSvc, Metrics: env.metrics})
	support.NewHandler(env.pools.API, env.authSvc, stubLocator{}, []support.ChatClient{client}, env.metrics, logger).Register(srv.API)

	custID := seedUser(t, env, domain.RoleCustomer, "RateLimitCust")
	restID := seedRestaurant(t, env)
	orderID := uuid.New()
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, ready_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 25000, '[]'::jsonb, 26.9200, 75.7900, 3, clock_timestamp())
	`, orderID, custID, restID)
	require.NoError(t, err)

	tok, err := env.authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	postAsk := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/support/ask", bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Router.ServeHTTP(rec, req)
		return rec
	}

	for range 4 {
		rec := postAsk(`{"order_id":"` + orderID.String() + `","question":"Where is my order?"}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var out evalAskResp
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
		require.Equal(t, "deterministic", out.Provider)
	}
	require.Equal(t, int32(4), calls.Load())

	rec := postAsk(`{"order_id":"` + orderID.String() + `","question":"Where is my order?"}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var out evalAskResp
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
	require.Equal(t, "groq", out.Provider)
	require.Equal(t, int32(6), calls.Load())
}
