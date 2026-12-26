package support_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/support"
	"github.com/boobachad/mangodi/internal/telemetry"
)

func TestSupport_PreLLMIDORAndMissingOrderZeroLLMCalls(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupDBEnv(t)

	logger := telemetry.NewLogger(io.Discard)
	llm := &countingClient{name: "mock-llm"}

	srv := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: env.authSvc, Metrics: env.metrics})
	h := support.NewHandler(env.pools.API, env.authSvc, stubLocator{}, []support.ChatClient{llm}, env.metrics, logger)
	h.Register(srv.API)

	custA := seedUser(t, env, domain.RoleCustomer, "Alice")
	custB := seedUser(t, env, domain.RoleCustomer, "Bob")
	restID := seedRestaurant(t, env)

	orderID := uuid.New()
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq)
		VALUES ($1, $2, $3, 'PLACED', 'PENDING', 15000, '[]'::jsonb, 26.9200, 75.7900, 1)
	`, orderID, custA, restID)
	require.NoError(t, err)

	tokB, err := env.authSvc.IssueToken(custB, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	// Missing order -> 404 with 0 LLM calls.
	bodyMissing := `{"order_id":"` + uuid.NewString() + `","question":"Where is my food?"}`
	req1 := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/support/ask", bytes.NewBufferString(bodyMissing))
	req1.Header.Set("Authorization", "Bearer "+tokB)
	req1.Header.Set("Content-Type", "application/json")
	rec1 := httptest.NewRecorder()
	srv.Router.ServeHTTP(rec1, req1)
	require.Equal(t, http.StatusNotFound, rec1.Code)
	require.Equal(t, int64(0), llm.calls.Load(), "404 must short-circuit with 0 LLM calls")

	// IDOR: Customer B asking about Customer A's order -> 403 with 0 LLM calls.
	bodyIDOR := `{"order_id":"` + orderID.String() + `","question":"Where is my food?"}`
	req2 := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/support/ask", bytes.NewBufferString(bodyIDOR))
	req2.Header.Set("Authorization", "Bearer "+tokB)
	req2.Header.Set("Content-Type", "application/json")
	rec2 := httptest.NewRecorder()
	srv.Router.ServeHTTP(rec2, req2)
	require.Equal(t, http.StatusForbidden, rec2.Code)
	require.Equal(t, int64(0), llm.calls.Load(), "403 IDOR must short-circuit with 0 LLM calls")
}

func TestSupport_OrderResolutionAndDeterministicRenderer(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupDBEnv(t)

	logger := telemetry.NewLogger(io.Discard)
	srv := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: env.authSvc, Metrics: env.metrics})
	h := support.NewHandler(env.pools.API, env.authSvc, stubLocator{}, nil, env.metrics, logger)
	h.Register(srv.API)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	restID := seedRestaurant(t, env)

	olderOrder := uuid.New()
	recentOrder := uuid.New()
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, created_at, ready_at)
		VALUES
			($1, $3, $4, 'READY', 'PAID', 15000, '[]'::jsonb, 26.9200, 75.7900, 2, clock_timestamp() - INTERVAL '10 minutes', clock_timestamp() - INTERVAL '5 minutes'),
			($2, $3, $4, 'PLACED', 'PENDING', 20000, '[]'::jsonb, 26.9200, 75.7900, 1, clock_timestamp(), NULL)
	`, olderOrder, recentOrder, custID, restID)
	require.NoError(t, err)

	tok, err := env.authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	// UUID regex extracted from question resolves olderOrder.
	reqUUID := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/support/ask",
		bytes.NewBufferString(`{"message":"Status of order `+olderOrder.String()+` please?"}`))
	reqUUID.Header.Set("Authorization", "Bearer "+tok)
	reqUUID.Header.Set("Content-Type", "application/json")
	recUUID := httptest.NewRecorder()
	srv.Router.ServeHTTP(recUUID, reqUUID)
	require.Equal(t, http.StatusOK, recUUID.Code)

	var resp1 struct {
		OrderID     string   `json:"order_id"`
		Status      string   `json:"status"`
		DelayReason string   `json:"delay_reason"`
		Provider    string   `json:"provider"`
		Answer      string   `json:"answer"`
		Evidence    []string `json:"evidence"`
	}
	require.NoError(t, json.Unmarshal(recUUID.Body.Bytes(), &resp1))
	require.Equal(t, olderOrder.String(), resp1.OrderID)
	require.Equal(t, string(domain.OrderStatusReady), resp1.Status)
	require.Equal(t, string(domain.DelayReasonNoNearbyRiders), resp1.DelayReason)
	require.Equal(t, "deterministic", resp1.Provider)
	require.Contains(t, resp1.Answer, "Your order is READY at the restaurant, and we are currently searching for a nearby available rider.")
	require.Contains(t, resp1.Evidence, "status=READY")
	require.Contains(t, resp1.Evidence, "payment_status=PAID")
	require.Contains(t, resp1.Evidence, "delay_reason=NO_NEARBY_RIDERS")
	require.Contains(t, resp1.Evidence, "dispatch_offers_total=0,expired=0,pending=0")

	// Omitted order_id and no UUID in question -> resolves customer's most recent order.
	reqRecent := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/support/ask",
		bytes.NewBufferString(`{"query":"Why is my order delayed?"}`))
	reqRecent.Header.Set("Authorization", "Bearer "+tok)
	reqRecent.Header.Set("Content-Type", "application/json")
	recRecent := httptest.NewRecorder()
	srv.Router.ServeHTTP(recRecent, reqRecent)
	require.Equal(t, http.StatusOK, recRecent.Code)

	require.NoError(t, json.Unmarshal(recRecent.Body.Bytes(), &resp1))
	require.Equal(t, recentOrder.String(), resp1.OrderID)
	require.Equal(t, string(domain.DelayReasonPaymentPending), resp1.DelayReason)
}
