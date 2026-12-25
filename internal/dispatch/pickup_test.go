package dispatch_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/dispatch"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
)

type restaurantQueryCounter struct {
	hits atomic.Int32
}

func (c *restaurantQueryCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "FROM restaurants") {
		c.hits.Add(1)
	}
	return ctx
}

func (c *restaurantQueryCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestAcceptOffer_ReusesPickupWithoutExtraRestaurantQuery(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	tracer := &restaurantQueryCounter{}
	cfg, err := pgxpool.ParseConfig(testutil.DBURL())
	require.NoError(t, err)
	cfg.ConnConfig.Tracer = tracer
	tracedPool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(tracedPool.Close)

	pub := &recordingPublisher{}
	logger := telemetry.NewLogger(&strings.Builder{})
	srv := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: env.authSvc, Metrics: env.metrics})
	h := dispatch.NewHandler(tracedPool, env.redis, env.authSvc, env.locator, pub, env.metrics, logger)
	h.SetRiverClient(env.riverClient)
	h.Register(srv.API)

	custID := seedUser(t, env, domain.RoleCustomer, "c1")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)
	riderID := seedRider(t, env, 2, 0, 26.9124, 75.7873, true)

	orderID := seedReadyOrder(t, env, custID, restID, 26.9350, 75.7873)
	offerID := uuid.New()
	_, err = env.pools.API.Exec(t.Context(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', clock_timestamp() + INTERVAL '30 seconds')
	`, offerID, orderID, riderID)
	require.NoError(t, err)

	tok, err := env.authSvc.IssueToken(riderID, domain.RoleRider, time.Hour)
	require.NoError(t, err)

	tracer.hits.Store(0)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
		"/api/riders/"+riderID.String()+"/offers/"+offerID.String()+"/accept", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	srv.Router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	var body struct {
		Status  string    `json:"status"`
		OfferID uuid.UUID `json:"offer_id"`
		OrderID uuid.UUID `json:"order_id"`
		RiderID uuid.UUID `json:"rider_id"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Equal(t, "ACCEPTED", body.Status)
	assert.Equal(t, offerID, body.OfferID)
	assert.Equal(t, orderID, body.OrderID)
	assert.Equal(t, riderID, body.RiderID)

	assert.Equal(t, int32(0), tracer.hits.Load(), "publishRiderAssigned must reuse pickup without querying restaurants again")

	// Verify persisted DB state and published RIDER_ASSIGNED ETA (Jaipur coords -> 708s).
	var offerStatus string
	var assignedRider uuid.UUID
	var activeOrders int
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT status FROM dispatch_offers WHERE id = $1`, offerID).Scan(&offerStatus))
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT rider_id FROM orders WHERE id = $1`, orderID).Scan(&assignedRider))
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT active_orders FROM riders WHERE id = $1`, riderID).Scan(&activeOrders))
	assert.Equal(t, "ACCEPTED", offerStatus)
	assert.Equal(t, riderID, assignedRider)
	assert.Equal(t, 1, activeOrders)

	events := pub.list()
	require.Len(t, events, 1)
	assert.Equal(t, "RIDER_ASSIGNED", events[0].EventType)
	assert.Equal(t, 708, events[0].ETASeconds)
}
