package orders_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/orders"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
)

type spyPublisher struct {
	mu     sync.Mutex
	events []domain.TrackEvent
}

func (s *spyPublisher) PublishTrackEvent(_ context.Context, ev domain.TrackEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
	return nil
}

type testEnv struct {
	pools        *db.Pools
	lockConn     *pgx.Conn
	riverClient  *river.Client[pgx.Tx]
	authSvc      *auth.Service
	srv          *httpapi.Server
	pub          *spyPublisher
	customerID   uuid.UUID
	customerTok  string
	restaurantID uuid.UUID
	restTok      string
	riderID      uuid.UUID
	riderTok     string
	adminID      uuid.UUID
	adminTok     string
}

func setupOrdersTestEnv(t *testing.T) *testEnv {
	t.Helper()

	dbURL := testutil.DBURL()
	ctx := t.Context()
	lockConn := testutil.AcquireDBLock(t, dbURL)

	pools, err := db.NewPools(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pools.Close)

	require.NoError(t, db.Migrate(ctx, pools, db.FindMigrationsDir()))
	truncateTables(t, pools)

	riverClient, err := river.NewClient(riverpgxv5.New(pools.River), &river.Config{})
	require.NoError(t, err)

	authSvc, err := auth.NewService("test-orders-jwt-secret-32-bytes!!!!")
	require.NoError(t, err)

	logger := telemetry.NewLogger(&bytes.Buffer{})
	srv := httpapi.NewServer(httpapi.Deps{
		Logger: logger,
		Auth:   authSvc,
	})

	pub := &spyPublisher{}
	h := orders.NewHandler(orders.Deps{
		Pool:        pools.API,
		RiverClient: riverClient,
		Auth:        authSvc,
		Publisher:   pub,
		Logger:      logger,
	})
	h.Register(srv.API)

	env := &testEnv{
		pools:        pools,
		lockConn:     lockConn,
		riverClient:  riverClient,
		authSvc:      authSvc,
		srv:          srv,
		pub:          pub,
		customerID:   uuid.New(),
		restaurantID: uuid.New(),
		riderID:      uuid.New(),
		adminID:      uuid.New(),
	}

	seedActor(t, pools, env.customerID, domain.RoleCustomer, "cust-1")
	seedActor(t, pools, env.restaurantID, domain.RoleRestaurant, "rest-1")
	seedActor(t, pools, env.riderID, domain.RoleRider, "rider-1")
	seedActor(t, pools, env.adminID, domain.RoleAdmin, "admin-1")

	_, err = pools.API.Exec(ctx, `INSERT INTO restaurants (id, lat, lng, avg_prep_seconds) VALUES ($1, $2, $3, $4)`,
		env.restaurantID, 12.9716, 77.5946, 600)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `INSERT INTO riders (id, capacity, active_orders) VALUES ($1, 2, 0)`, env.riderID)
	require.NoError(t, err)

	env.customerTok, err = authSvc.IssueToken(env.customerID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)
	env.restTok, err = authSvc.IssueToken(env.restaurantID, domain.RoleRestaurant, time.Hour)
	require.NoError(t, err)
	env.riderTok, err = authSvc.IssueToken(env.riderID, domain.RoleRider, time.Hour)
	require.NoError(t, err)
	env.adminTok, err = authSvc.IssueToken(env.adminID, domain.RoleAdmin, time.Hour)
	require.NoError(t, err)

	return env
}

func truncateTables(t *testing.T, pools *db.Pools) {
	t.Helper()
	_, err := pools.API.Exec(t.Context(), `
		TRUNCATE dispatch_offers, order_events, payment_events, idempotency_keys, orders, riders, restaurants, users RESTART IDENTITY CASCADE;
		DO $$ BEGIN IF to_regclass('public.river_job') IS NOT NULL THEN TRUNCATE river_job RESTART IDENTITY CASCADE; END IF; END $$;
	`)
	require.NoError(t, err)
}

func seedActor(t *testing.T, pools *db.Pools, id uuid.UUID, role domain.Role, name string) {
	t.Helper()
	_, err := pools.API.Exec(t.Context(), `INSERT INTO users (id, role, name) VALUES ($1, $2, $3)`, id, string(role), name)
	require.NoError(t, err)
}

func (e *testEnv) doJSON(t *testing.T, method, path, token, idemKey, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), method, path, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	e.srv.Router.ServeHTTP(rec, req)
	return rec
}

func TestCreateOrderAliasesNumericTotalAndValidation(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupOrdersTestEnv(t)

	body := `{
		"restaurant_id": "` + env.restaurantID.String() + `",
		"items": [{"item_id": "dosa", "quantity": 2, "unit_price": 125.25}],
		"delivery_location": {"lat": 12.98, "lng": 77.60}
	}`
	rec := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-alias-1", body)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))

	dec := json.NewDecoder(bytes.NewReader(rec.Body.Bytes()))
	dec.UseNumber()
	var resp map[string]any
	require.NoError(t, dec.Decode(&resp))
	assert.Equal(t, "PLACED", resp["status"])
	assert.Equal(t, "PENDING", resp["payment_status"])
	num, ok := resp["total"].(json.Number)
	require.True(t, ok, "total must be serialized as a JSON number, got %T", resp["total"])
	assert.Equal(t, "250.5", num.String())

	idStr, ok := resp["id"].(string)
	require.True(t, ok)
	orderID, err := uuid.Parse(idStr)
	require.NoError(t, err)

	var totalScaled int64
	var eventSeq int
	err = env.pools.API.QueryRow(t.Context(), `SELECT total_scaled, event_seq FROM orders WHERE id = $1`, orderID).Scan(&totalScaled, &eventSeq)
	require.NoError(t, err)
	assert.Equal(t, int64(25050), totalScaled)
	assert.Equal(t, 1, eventSeq)

	recEmpty := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-empty-items",
		`{"restaurant_id":"`+env.restaurantID.String()+`","items":[],"total":100}`)
	assert.Equal(t, http.StatusUnprocessableEntity, recEmpty.Code)
	assertOrderErrCode(t, recEmpty.Body.Bytes(), domain.ErrCodeValidationError)

	recMismatch := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-total-mismatch",
		`{"restaurant_id":"`+env.restaurantID.String()+`","items":[{"name":"idli","qty":2,"price":50}],"total":99}`)
	assert.Equal(t, http.StatusUnprocessableEntity, recMismatch.Code)
	assertOrderErrCode(t, recMismatch.Body.Bytes(), domain.ErrCodeValidationError)

	recMin := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-minimal-1",
		`{"restaurant_id":"`+env.restaurantID.String()+`","total":150}`)
	require.Equal(t, http.StatusCreated, recMin.Code, recMin.Body.String())

	recZero := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-zero",
		`{"restaurant_id":"`+env.restaurantID.String()+`","total":0}`)
	assert.Equal(t, http.StatusUnprocessableEntity, recZero.Code)
	assertOrderErrCode(t, recZero.Body.Bytes(), domain.ErrCodeValidationError)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func assertOrderErrCode(t *testing.T, body []byte, wantCode domain.ErrorCode) {
	t.Helper()
	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(body, &env), "response body must be JSON error envelope: %s", string(body))
	assert.Equal(t, string(wantCode), env.Error.Code)
}
