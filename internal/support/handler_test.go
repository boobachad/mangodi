package support_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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

type staleRiderLocator struct{}

func (staleRiderLocator) FindNearbyOnline(_ context.Context, _, _, _ float64) ([]domain.NearbyRider, error) {
	return nil, nil
}

func (staleRiderLocator) GetRiderLocation(_ context.Context, _ uuid.UUID) (*domain.Coords, error) {
	return nil, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "rider location stale")
}

func (staleRiderLocator) IsRiderOnline(_ context.Context, _ uuid.UUID) (bool, error) {
	return false, nil
}

func (staleRiderLocator) CountOnlineRiders(_ context.Context) (int64, error) {
	return 0, nil
}

func TestSupportRejectsOversizedQuestionAndSurfacesOfferPendingAndStaleRider(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupDBEnv(t)

	actors := seedEvalActors(t, env)
	now := time.Now().UTC()
	readyAt := now.Add(-1 * time.Minute)

	// Order with 1 active PENDING offer (0 expired) -> delay_reason must be OFFER_PENDING.
	pendingOrder := seedEvalOrder(t, env, evalOrderSeed{
		customerID:    actors.customerID,
		restaurantID:  actors.restID,
		status:        domain.OrderStatusReady,
		paymentStatus: domain.PaymentStatusPaid,
		readyAt:       &readyAt,
	})
	_, err := env.pools.API.Exec(t.Context(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() + INTERVAL '30 seconds')
	`, uuid.New(), pendingOrder, actors.riderID)
	require.NoError(t, err)

	// Oversized question (> 1024 bytes) returns 422.
	recBig, _ := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
		"order_id": pendingOrder.String(),
		"question": strings.Repeat("q", 1025),
	})
	assert.Equal(t, http.StatusUnprocessableEntity, recBig.Code, "question > 1024 bytes must be rejected with 422: %s", recBig.Body.String())
	var errEnv struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(recBig.Body.Bytes(), &errEnv))
	assert.Equal(t, string(domain.ErrCodeValidationError), errEnv.Error.Code)

	// Pending offer classifies as OFFER_PENDING.
	recPend, outPend := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
		"order_id": pendingOrder.String(),
		"question": "Why is no rider assigned yet?",
	})
	require.Equal(t, http.StatusOK, recPend.Code)
	assert.Equal(t, "OFFER_PENDING", outPend.DelayReason)

	// Assigned PICKED_UP rider with stale/missing GPS -> evidence surfaces rider_location_stale=true.
	pickedAt := now.Add(-2 * time.Minute)
	staleOrder := seedEvalOrder(t, env, evalOrderSeed{
		customerID:    actors.customerID,
		restaurantID:  actors.restID,
		riderID:       &actors.riderID,
		status:        domain.OrderStatusPickedUp,
		paymentStatus: domain.PaymentStatusPaid,
		pickedUpAt:    &pickedAt,
	})

	logger := telemetry.NewLogger(&bytes.Buffer{})
	metrics := telemetry.NewMetrics()
	srv := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: env.authSvc, Metrics: metrics})
	support.NewHandler(env.pools.API, env.authSvc, staleRiderLocator{}, nil, metrics, logger).Register(srv.API)

	raw, err := json.Marshal(map[string]any{
		"order_id": staleOrder.String(),
		"question": "Where is my rider right now?",
	})
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/support/ask", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+actors.customerTok)
	recStale := httptest.NewRecorder()
	srv.Router.ServeHTTP(recStale, req)
	require.Equal(t, http.StatusOK, recStale.Code)

	var outStale evalAskResp
	require.NoError(t, json.Unmarshal(recStale.Body.Bytes(), &outStale))
	assert.Contains(t, outStale.Evidence, "rider_location_stale=true")
}
