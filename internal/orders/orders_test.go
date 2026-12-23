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
	"github.com/boobachad/mangodi/internal/jobs"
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

func (s *spyPublisher) snapshot() []domain.TrackEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]domain.TrackEvent, len(s.events))
	copy(cp, s.events)
	return cp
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

func TestCreateOrder20WayIdempotencyRace(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupOrdersTestEnv(t)

	body := `{"restaurant_id":"` + env.restaurantID.String() + `","items":[{"name":"biryani","qty":1,"price":320}],"dropoff":{"lat":12.98,"lng":77.60}}`
	const workers = 20
	start := make(chan struct{})
	codes := make([]int, workers)
	ids := make([]string, workers)

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(idx int) {
			defer wg.Done()
			<-start
			rec := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "race-idem-key-1", body)
			codes[idx] = rec.Code
			var out struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(rec.Body.Bytes(), &out)
			ids[idx] = out.ID
		}(i)
	}
	close(start)
	wg.Wait()

	require.NotEmpty(t, ids[0])
	for i := range workers {
		assert.Equal(t, http.StatusCreated, codes[i])
		assert.Equal(t, ids[0], ids[i])
	}

	var orderCount int
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM orders WHERE customer_id = $1`, env.customerID).Scan(&orderCount))
	assert.Equal(t, 1, orderCount)

	diffBody := `{"restaurant_id":"` + env.restaurantID.String() + `","items":[{"name":"biryani","qty":2,"price":320}],"dropoff":{"lat":12.98,"lng":77.60}}`
	recDiff := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "race-idem-key-1", diffBody)
	assert.Equal(t, http.StatusUnprocessableEntity, recDiff.Code)
	assertOrderErrCode(t, recDiff.Body.Bytes(), domain.ErrCodeIdempotencyMismatch)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestOrderLifecycleGuardsAndUnassignedCancelOfferCleanup(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupOrdersTestEnv(t)

	rec := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-lc-1",
		`{"restaurant_id":"`+env.restaurantID.String()+`","items":[{"name":"thali","qty":1,"price":200}],"dropoff":{"lat":12.98,"lng":77.60}}`)
	require.Equal(t, http.StatusCreated, rec.Code)
	var created struct {
		ID uuid.UUID `json:"id"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))

	recUnpaid := env.doJSON(t, http.MethodPost, "/api/orders/"+created.ID.String()+"/status", env.restTok, "", `{"status":"accepted"}`)
	assert.Equal(t, http.StatusConflict, recUnpaid.Code)
	assertOrderErrCode(t, recUnpaid.Body.Bytes(), domain.ErrCodePaymentRequired)

	_, err := env.pools.API.Exec(t.Context(), `UPDATE orders SET payment_status = 'PAID', paid_at = clock_timestamp() WHERE id = $1`, created.ID)
	require.NoError(t, err)

	recAcc := env.doJSON(t, http.MethodPost, "/api/orders/"+created.ID.String()+"/status", env.restTok, "", `{"status":"ACCEPTED"}`)
	require.Equal(t, http.StatusOK, recAcc.Code, recAcc.Body.String())

	recReady := env.doJSON(t, http.MethodPost, "/api/orders/"+created.ID.String()+"/status", env.restTok, "", `{"status":"READY"}`)
	require.Equal(t, http.StatusOK, recReady.Code, recReady.Body.String())

	var riverCount int
	err = env.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM river_job WHERE kind = $1`, jobs.DispatchOrderArgs{}.Kind()).Scan(&riverCount)
	require.NoError(t, err)
	assert.Equal(t, 1, riverCount)

	recPickupAdmin := env.doJSON(t, http.MethodPost, "/api/orders/"+created.ID.String()+"/status", env.adminTok, "", `{"status":"PICKED_UP"}`)
	assert.Equal(t, http.StatusConflict, recPickupAdmin.Code)
	assertOrderErrCode(t, recPickupAdmin.Body.Bytes(), domain.ErrCodeInvalidStateTransition)

	offerID := uuid.New()
	_, err = env.pools.API.Exec(t.Context(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', clock_timestamp() + INTERVAL '30 seconds')
	`, offerID, created.ID, env.riderID)
	require.NoError(t, err)

	recCancel := env.doJSON(t, http.MethodPost, "/api/orders/"+created.ID.String()+"/status", env.restTok, "", `{"status":"CANCELLED"}`)
	require.Equal(t, http.StatusOK, recCancel.Code, recCancel.Body.String())

	var offerStatus string
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT status FROM dispatch_offers WHERE id = $1`, offerID).Scan(&offerStatus))
	assert.Equal(t, "EXPIRED", offerStatus)

	var cancelledStatus, cancelledPay string
	var cancelledSeq int
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT status, payment_status, event_seq FROM orders WHERE id = $1`, created.ID,
	).Scan(&cancelledStatus, &cancelledPay, &cancelledSeq))
	assert.Equal(t, "CANCELLED", cancelledStatus)
	assert.Equal(t, "REFUND_REQUIRED", cancelledPay)
	assert.Equal(t, 4, cancelledSeq)

	events := env.pub.snapshot()
	require.Len(t, events, 3)
	wantTypes := []string{"ORDER_ACCEPTED", "ORDER_READY", "ORDER_CANCELLED"}
	for i, ev := range events {
		assert.Equal(t, domain.TrackEventKindStateEvent, ev.Kind)
		assert.Equal(t, created.ID, ev.OrderID)
		assert.Equal(t, wantTypes[i], ev.EventType)
	}

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestGetOrderRBACAndDeliveredDecrementsActiveOrders(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupOrdersTestEnv(t)

	otherCustomerID := uuid.New()
	seedActor(t, env.pools, otherCustomerID, domain.RoleCustomer, "cust-2")
	otherCustTok, err := env.authSvc.IssueToken(otherCustomerID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	rec := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-deliv-1",
		`{"restaurant_id":"`+env.restaurantID.String()+`","items":[{"name":"paneer","qty":1,"price":250}],"dropoff":{"lat":12.98,"lng":77.60}}`)
	require.Equal(t, http.StatusCreated, rec.Code)
	var created struct {
		ID uuid.UUID `json:"id"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))

	recForb := env.doJSON(t, http.MethodGet, "/api/orders/"+created.ID.String(), otherCustTok, "", "")
	assert.Equal(t, http.StatusForbidden, recForb.Code)
	assertOrderErrCode(t, recForb.Body.Bytes(), domain.ErrCodeForbidden)

	recGet := env.doJSON(t, http.MethodGet, "/api/orders/"+created.ID.String(), env.customerTok, "", "")
	require.Equal(t, http.StatusOK, recGet.Code)
	assert.Contains(t, recGet.Body.String(), `"total":250`)

	_, err = env.pools.API.Exec(t.Context(), `
		UPDATE orders SET payment_status = 'PAID', status = 'READY', rider_id = $2, ready_at = clock_timestamp(), assigned_at = clock_timestamp() WHERE id = $1
	`, created.ID, env.riderID)
	require.NoError(t, err)
	_, err = env.pools.API.Exec(t.Context(), `UPDATE riders SET active_orders = 1 WHERE id = $1`, env.riderID)
	require.NoError(t, err)

	recPick := env.doJSON(t, http.MethodPost, "/api/orders/"+created.ID.String()+"/status", env.riderTok, "", `{"status":"PICKED_UP"}`)
	require.Equal(t, http.StatusOK, recPick.Code, recPick.Body.String())

	recCantCancel := env.doJSON(t, http.MethodPost, "/api/orders/"+created.ID.String()+"/status", env.adminTok, "", `{"status":"CANCELLED"}`)
	assert.Equal(t, http.StatusConflict, recCantCancel.Code)
	assertOrderErrCode(t, recCantCancel.Body.Bytes(), domain.ErrCodeInvalidStateTransition)

	recDeliv := env.doJSON(t, http.MethodPost, "/api/orders/"+created.ID.String()+"/status", env.riderTok, "", `{"status":"DELIVERED"}`)
	require.Equal(t, http.StatusOK, recDeliv.Code, recDeliv.Body.String())

	var activeOrders int
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT active_orders FROM riders WHERE id = $1`, env.riderID).Scan(&activeOrders))
	assert.Equal(t, 0, activeOrders)

	var delivStatus string
	var pickedUpAt, deliveredAt *time.Time
	var delivSeq int
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT status, picked_up_at, delivered_at, event_seq FROM orders WHERE id = $1`, created.ID,
	).Scan(&delivStatus, &pickedUpAt, &deliveredAt, &delivSeq))
	assert.Equal(t, "DELIVERED", delivStatus)
	assert.NotNil(t, pickedUpAt)
	assert.NotNil(t, deliveredAt)
	assert.Equal(t, 3, delivSeq)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
