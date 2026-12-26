package support_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/support"
	"github.com/boobachad/mangodi/internal/telemetry"
)

type evalCaseResult struct {
	Index    int
	Name     string
	Passed   bool
	Provider string
	Status   int
	Reason   string
}

type evalActors struct {
	customerID   uuid.UUID
	customerTok  string
	otherCustID  uuid.UUID
	otherCustTok string
	restID       uuid.UUID
	riderID      uuid.UUID
}

type evalOrderSeed struct {
	orderID       uuid.UUID
	customerID    uuid.UUID
	restaurantID  uuid.UUID
	riderID       *uuid.UUID
	offerRiderID  uuid.UUID
	status        domain.OrderStatus
	paymentStatus domain.PaymentStatus
	createdAt     time.Time
	paidAt        *time.Time
	readyAt       *time.Time
	assignedAt    *time.Time
	pickedUpAt    *time.Time
	expiredOffers int
}

type evalMockConverse struct {
	mu     sync.Mutex
	inputs []*bedrockruntime.ConverseInput
	fn     func(turn int, in *bedrockruntime.ConverseInput) (*bedrockruntime.ConverseOutput, error)
}

func (m *evalMockConverse) Converse(_ context.Context, params *bedrockruntime.ConverseInput, _ ...func(*bedrockruntime.Options)) (*bedrockruntime.ConverseOutput, error) {
	m.mu.Lock()
	m.inputs = append(m.inputs, params)
	turn := len(m.inputs)
	m.mu.Unlock()
	return m.fn(turn, params)
}

func seedEvalActors(t *testing.T, env *testEnv) evalActors {
	t.Helper()
	ctx := t.Context()

	custID := uuid.New()
	otherCustID := uuid.New()
	restID := uuid.New()
	riderID := uuid.New()

	_, err := env.pools.API.Exec(ctx, `
		INSERT INTO users (id, role, name) VALUES
			($1, 'customer', 'Eval Customer'),
			($2, 'customer', 'Eval Other Customer'),
			($3, 'restaurant', 'Eval Restaurant'),
			($4, 'rider', 'Eval Rider')
	`, custID, otherCustID, restID, riderID)
	require.NoError(t, err)

	_, err = env.pools.API.Exec(ctx, `
		INSERT INTO restaurants (id, lat, lng, avg_prep_seconds) VALUES ($1, 12.9716, 77.5946, 600)
	`, restID)
	require.NoError(t, err)

	_, err = env.pools.API.Exec(ctx, `
		INSERT INTO riders (id, capacity, active_orders) VALUES ($1, 2, 0)
	`, riderID)
	require.NoError(t, err)

	custTok, err := env.authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)
	otherTok, err := env.authSvc.IssueToken(otherCustID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	return evalActors{
		customerID:   custID,
		customerTok:  custTok,
		otherCustID:  otherCustID,
		otherCustTok: otherTok,
		restID:       restID,
		riderID:      riderID,
	}
}

func seedEvalOrder(t *testing.T, env *testEnv, s evalOrderSeed) uuid.UUID {
	t.Helper()
	ctx := t.Context()
	if s.orderID == uuid.Nil {
		s.orderID = uuid.New()
	}
	if s.createdAt.IsZero() {
		s.createdAt = time.Now().UTC()
	}
	if s.readyAt == nil && (s.status == domain.OrderStatusReady || s.status == domain.OrderStatusPickedUp || s.status == domain.OrderStatusDelivered) {
		r := s.createdAt
		s.readyAt = &r
	}
	_, err := env.pools.API.Exec(ctx, `
		INSERT INTO orders (
			id, customer_id, restaurant_id, rider_id, status, payment_status,
			total_scaled, items, dropoff_lat, dropoff_lng, event_seq,
			created_at, paid_at, ready_at, assigned_at, picked_up_at
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			25000, '[]'::jsonb, 12.9816, 77.6046, 1,
			$7, $8, $9, $10, $11
		)
	`, s.orderID, s.customerID, s.restaurantID, s.riderID, string(s.status), string(s.paymentStatus),
		s.createdAt, s.paidAt, s.readyAt, s.assignedAt, s.pickedUpAt)
	require.NoError(t, err)

	for i := range s.expiredOffers {
		riderForOffer := s.offerRiderID
		if riderForOffer == uuid.Nil && s.riderID != nil {
			riderForOffer = *s.riderID
		}
		_, err = env.pools.API.Exec(ctx, `
			INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at, responded_at, created_at)
			VALUES ($1, $2, $3, $4, 'EXPIRED', false, clock_timestamp() - INTERVAL '60 seconds', clock_timestamp() - INTERVAL '30 seconds', clock_timestamp() - INTERVAL '90 seconds')
		`, uuid.New(), s.orderID, riderForOffer, i+1)
		require.NoError(t, err)
	}
	return s.orderID
}

type evalAskResp struct {
	OrderID     string   `json:"order_id"`
	Status      string   `json:"status"`
	DelayReason string   `json:"delay_reason"`
	ETASeconds  int      `json:"eta_seconds"`
	Answer      string   `json:"answer"`
	Provider    string   `json:"provider"`
	Evidence    []string `json:"evidence"`
}

func callSupportAsk(t *testing.T, env *testEnv, providers []support.ChatClient, metrics *telemetry.Metrics, tok string, payload map[string]any) (*httptest.ResponseRecorder, evalAskResp) {
	t.Helper()
	logger := telemetry.NewLogger(&bytes.Buffer{})
	srv := httpapi.NewServer(httpapi.Deps{
		Logger:  logger,
		Auth:    env.authSvc,
		Metrics: metrics,
	})
	support.NewHandler(env.pools.API, env.authSvc, stubLocator{}, providers, metrics, logger).Register(srv.API)

	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/support/ask", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+tok)

	rec := httptest.NewRecorder()
	srv.Router.ServeHTTP(rec, req)

	var out evalAskResp
	if rec.Code == http.StatusOK {
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
	}
	return rec, out
}
