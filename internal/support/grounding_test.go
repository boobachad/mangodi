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
	"github.com/stretchr/testify/assert"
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

func TestHandler_DefaultOrderPrefersActiveOverNewerTerminal(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupDBEnv(t)

	logger := telemetry.NewLogger(io.Discard)
	srv := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: env.authSvc, Metrics: env.metrics})
	support.NewHandler(env.pools.API, env.authSvc, stubLocator{}, nil, env.metrics, logger).Register(srv.API)

	ctx := context.Background()
	custID := seedUser(t, env, domain.RoleCustomer, "ActiveOrderCust")
	restID := seedRestaurant(t, env)

	riderID := seedUser(t, env, domain.RoleRider, "DoneRider")
	_, err := env.pools.API.Exec(ctx, "INSERT INTO riders (id, capacity, active_orders) VALUES ($1, 2, 0)", riderID)
	require.NoError(t, err)

	activeOrderID := uuid.New()
	_, err = env.pools.API.Exec(ctx, `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, ready_at, created_at, updated_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 25000, '[]'::jsonb, 26.9200, 75.7900, 3, clock_timestamp() - INTERVAL '4 minutes', clock_timestamp() - INTERVAL '5 minutes', clock_timestamp() - INTERVAL '5 minutes')
	`, activeOrderID, custID, restID)
	require.NoError(t, err)

	deliveredOrderID := uuid.New()
	_, err = env.pools.API.Exec(ctx, `
		INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, ready_at, created_at, updated_at)
		VALUES ($1, $2, $3, $4, 'DELIVERED', 'PAID', 25000, '[]'::jsonb, 26.9200, 75.7900, 5, clock_timestamp() + INTERVAL '4 minutes', clock_timestamp() + INTERVAL '5 minutes', clock_timestamp() + INTERVAL '5 minutes')
	`, deliveredOrderID, custID, restID, riderID)
	require.NoError(t, err)

	tok, err := env.authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	postAsk := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/support/ask", bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Router.ServeHTTP(rec, req)
		return rec
	}

	rec := postAsk(`{"question":"Where is my food?"}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var body struct {
		OrderID string `json:"order_id"`
		Status  string `json:"status"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, activeOrderID.String(), body.OrderID, "must prefer active order over newer terminal order")
	require.Equal(t, string(domain.OrderStatusReady), body.Status)

	_, err = env.pools.API.Exec(ctx, "UPDATE orders SET status = 'CANCELLED' WHERE id = $1", activeOrderID)
	require.NoError(t, err)

	rec2 := postAsk(`{"question":"What happened to my last order?"}`)
	require.Equal(t, http.StatusOK, rec2.Code, rec2.Body.String())
	var body2 struct {
		OrderID string `json:"order_id"`
		Status  string `json:"status"`
	}
	require.NoError(t, json.Unmarshal(rec2.Body.Bytes(), &body2))
	require.Equal(t, deliveredOrderID.String(), body2.OrderID, "must fall back to newest overall when no active order exists")
	require.Equal(t, string(domain.OrderStatusDelivered), body2.Status)
}

func TestVerifyAnswer_NumericETAAndIsReadyChecks(t *testing.T) {
	snapAccepted := support.OrderSnapshot{
		OrderID:       uuid.New(),
		Status:        domain.OrderStatusAccepted,
		PaymentStatus: domain.PaymentStatusPaid,
		DelayReason:   domain.DelayReasonOnTrack,
		ETASeconds:    1200,
	}

	require.Error(t, support.VerifyAnswer("Your order is ready for pickup at the restaurant.", snapAccepted, "", ""))
	require.NoError(t, support.VerifyAnswer("Your order is not ready yet and should arrive in about 20 minutes.", snapAccepted, "", ""))

	require.Error(t, support.VerifyAnswer("Your order is being prepared and will arrive in 2 minutes.", snapAccepted, "", ""))
	require.Error(t, support.VerifyAnswer("Your order is being prepared and will arrive in 60 minutes.", snapAccepted, "", ""))
	require.NoError(t, support.VerifyAnswer("Your order is ACCEPTED and estimated delivery is 18-22 minutes.", snapAccepted, "", ""))
}

func TestOpenAIClient_ExtractsOptionalStructuredJSONAndKeepsPlainText(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	var turn2Body atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		msgs, _ := req["messages"].([]any)
		w.Header().Set("Content-Type", "application/json")
		if len(msgs) <= 2 {
			_, _ = w.Write([]byte(`{"model":"groq-test","choices":[{"message":{"role":"assistant","tool_calls":[{"id":"c1","type":"function","function":{"name":"get_order_state","arguments":"{}"}}]}}]}`))
			return
		}
		type msg struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		}
		type choice struct {
			Message msg `json:"message"`
		}
		type resp struct {
			Model   string   `json:"model"`
			Choices []choice `json:"choices"`
		}
		assert.NoError(t, json.NewEncoder(w).Encode(resp{
			Model:   "groq-test",
			Choices: []choice{{Message: msg{Role: "assistant", Content: turn2Body.Load().(string)}}},
		}))
	}))
	defer srv.Close()

	client := support.NewOpenAIClient(support.OpenAIConfig{
		Provider: support.ProviderGroq,
		Endpoint: srv.URL,
		APIKey:   "test-key",
		Model:    "groq-test",
	}, nil)
	bundle := support.NewToolBundle(support.OrderSnapshot{
		OrderID:     uuid.New(),
		Status:      domain.OrderStatusReady,
		DelayReason: domain.DelayReasonNoNearbyRiders,
		ETASeconds:  900,
	})

	turn2Body.Store(`{"answer":"Your order is READY while we find a nearby rider.","reported_status":"READY","reported_delay_reason":"NO_NEARBY_RIDERS"}`)
	res, err := client.Ask(context.Background(), "Status?", bundle)
	require.NoError(t, err)
	assert.Equal(t, "Your order is READY while we find a nearby rider.", res.Answer)
	assert.Equal(t, "READY", res.ReportedStatus)
	assert.Equal(t, "NO_NEARBY_RIDERS", res.ReportedDelayReason)

	turn2Body.Store("Your order is READY and we are finding a rider.")
	res2, err := client.Ask(context.Background(), "Status?", bundle)
	require.NoError(t, err)
	assert.Contains(t, res2.Answer, "READY")
	assert.Empty(t, res2.ReportedStatus)
	assert.Empty(t, res2.ReportedDelayReason)
}
