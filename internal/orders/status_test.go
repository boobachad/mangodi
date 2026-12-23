package orders_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/orders"
	"github.com/boobachad/mangodi/internal/telemetry"
)

func TestStatusTransitionAuthzCheckedBeforeState(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupOrdersTestEnv(t)

	foreignCustTok, err := env.authSvc.IssueToken(uuid.New(), domain.RoleCustomer, time.Hour)
	require.NoError(t, err)
	foreignRestTok, err := env.authSvc.IssueToken(uuid.New(), domain.RoleRestaurant, time.Hour)
	require.NoError(t, err)
	foreignRiderTok, err := env.authSvc.IssueToken(uuid.New(), domain.RoleRider, time.Hour)
	require.NoError(t, err)

	recCreate := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-authz-1",
		`{"restaurant_id":"`+env.restaurantID.String()+`","total":180}`)
	require.Equal(t, http.StatusCreated, recCreate.Code, recCreate.Body.String())
	var created orders.OrderDetail
	require.NoError(t, json.Unmarshal(recCreate.Body.Bytes(), &created))
	statusURL := "/api/orders/" + created.ID.String() + "/status"

	rec := env.doJSON(t, http.MethodPost, statusURL, foreignRiderTok, "", `{"status":"PICKED_UP"}`)
	assert.Equal(t, http.StatusForbidden, rec.Code, "unassigned PLACED pickup by rider must be 403: %s", rec.Body.String())
	assertOrderErrCode(t, rec.Body.Bytes(), domain.ErrCodeForbidden)
	rec = env.doJSON(t, http.MethodPost, statusURL, foreignRiderTok, "", `{"status":"DELIVERED"}`)
	assert.Equal(t, http.StatusForbidden, rec.Code, "unassigned PLACED deliver by rider must be 403: %s", rec.Body.String())
	assertOrderErrCode(t, rec.Body.Bytes(), domain.ErrCodeForbidden)

	_, err = env.pools.API.Exec(t.Context(), `UPDATE orders SET payment_status = 'PAID', paid_at = clock_timestamp() WHERE id = $1`, created.ID)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, env.doJSON(t, http.MethodPost, statusURL, env.restTok, "", `{"status":"ACCEPTED"}`).Code)
	require.Equal(t, http.StatusOK, env.doJSON(t, http.MethodPost, statusURL, env.restTok, "", `{"status":"READY"}`).Code)

	rec = env.doJSON(t, http.MethodPost, statusURL, env.riderTok, "", `{"status":"PICKED_UP"}`)
	assert.Equal(t, http.StatusConflict, rec.Code)
	assertOrderErrCode(t, rec.Body.Bytes(), domain.ErrCodeInvalidStateTransition)
	rec = env.doJSON(t, http.MethodPost, statusURL, env.adminTok, "", `{"status":"PICKED_UP"}`)
	assert.Equal(t, http.StatusConflict, rec.Code)
	assertOrderErrCode(t, rec.Body.Bytes(), domain.ErrCodeInvalidStateTransition)

	_, err = env.pools.API.Exec(t.Context(), `UPDATE orders SET rider_id = $1 WHERE id = $2`, env.riderID, created.ID)
	require.NoError(t, err)
	_, err = env.pools.API.Exec(t.Context(), `UPDATE riders SET active_orders = 1 WHERE id = $1`, env.riderID)
	require.NoError(t, err)

	rec = env.doJSON(t, http.MethodPost, statusURL, foreignRiderTok, "", `{"status":"DELIVERED"}`)
	assert.Equal(t, http.StatusForbidden, rec.Code, "assigned READY deliver by foreign rider must be 403: %s", rec.Body.String())
	assertOrderErrCode(t, rec.Body.Bytes(), domain.ErrCodeForbidden)

	require.Equal(t, http.StatusOK, env.doJSON(t, http.MethodPost, statusURL, env.riderTok, "", `{"status":"PICKED_UP"}`).Code)

	rec = env.doJSON(t, http.MethodPost, statusURL, foreignRiderTok, "", `{"status":"PICKED_UP"}`)
	assert.Equal(t, http.StatusForbidden, rec.Code, "PICKED_UP pickup by foreign rider must be 403: %s", rec.Body.String())
	assertOrderErrCode(t, rec.Body.Bytes(), domain.ErrCodeForbidden)

	for name, tok := range map[string]string{
		"foreign_customer":   foreignCustTok,
		"foreign_restaurant": foreignRestTok,
		"assigned_rider":     env.riderTok,
		"foreign_rider":      foreignRiderTok,
	} {
		recCancel := env.doJSON(t, http.MethodPost, statusURL, tok, "", `{"status":"CANCELLED"}`)
		assert.Equal(t, http.StatusForbidden, recCancel.Code, "%s cancel on PICKED_UP must be 403: %s", name, recCancel.Body.String())
		assertOrderErrCode(t, recCancel.Body.Bytes(), domain.ErrCodeForbidden)
	}

	for _, tok := range []string{env.customerTok, env.restTok, env.adminTok} {
		rec = env.doJSON(t, http.MethodPost, statusURL, tok, "", `{"status":"CANCELLED"}`)
		assert.Equal(t, http.StatusConflict, rec.Code)
		assertOrderErrCode(t, rec.Body.Bytes(), domain.ErrCodeInvalidStateTransition)
	}

	require.Equal(t, http.StatusOK, env.doJSON(t, http.MethodPost, statusURL, env.riderTok, "", `{"status":"DELIVERED"}`).Code)

	rec = env.doJSON(t, http.MethodPost, statusURL, foreignRiderTok, "", `{"status":"PICKED_UP"}`)
	assert.Equal(t, http.StatusForbidden, rec.Code, "DELIVERED pickup by foreign rider must be 403: %s", rec.Body.String())
	assertOrderErrCode(t, rec.Body.Bytes(), domain.ErrCodeForbidden)
	rec = env.doJSON(t, http.MethodPost, statusURL, foreignRiderTok, "", `{"status":"DELIVERED"}`)
	assert.Equal(t, http.StatusForbidden, rec.Code, "DELIVERED deliver by foreign rider must be 403: %s", rec.Body.String())
	assertOrderErrCode(t, rec.Body.Bytes(), domain.ErrCodeForbidden)

	for _, tok := range []string{foreignCustTok, foreignRestTok, env.riderTok} {
		rec = env.doJSON(t, http.MethodPost, statusURL, tok, "", `{"status":"CANCELLED"}`)
		assert.Equal(t, http.StatusForbidden, rec.Code)
		assertOrderErrCode(t, rec.Body.Bytes(), domain.ErrCodeForbidden)
	}

	rec = env.doJSON(t, http.MethodPost, statusURL, env.riderTok, "", `{"status":"DELIVERED"}`)
	assert.Equal(t, http.StatusConflict, rec.Code)
	assertOrderErrCode(t, rec.Body.Bytes(), domain.ErrCodeInvalidStateTransition)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

type countingRiderLocator struct {
	getCalls atomic.Int32
	coords   domain.Coords
}

func (c *countingRiderLocator) FindNearbyOnline(_ context.Context, _, _, _ float64) ([]domain.NearbyRider, error) {
	return nil, nil
}

func (c *countingRiderLocator) GetRiderLocation(_ context.Context, _ uuid.UUID) (*domain.Coords, error) {
	c.getCalls.Add(1)
	cp := c.coords
	return &cp, nil
}

func (c *countingRiderLocator) IsRiderOnline(_ context.Context, _ uuid.UUID) (bool, error) {
	return true, nil
}

func (c *countingRiderLocator) CountOnlineRiders(_ context.Context) (int64, error) {
	return 1, nil
}

func TestReleaseRiderOnOrderCloseFailsWhenActiveOrdersZero(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupOrdersTestEnv(t)

	recCreate := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-active-zero",
		`{"restaurant_id":"`+env.restaurantID.String()+`","total":210}`)
	require.Equal(t, http.StatusCreated, recCreate.Code, recCreate.Body.String())
	var created orders.OrderDetail
	require.NoError(t, json.Unmarshal(recCreate.Body.Bytes(), &created))

	_, err := env.pools.API.Exec(t.Context(),
		`UPDATE orders SET status = 'PICKED_UP', payment_status = 'PAID', paid_at = clock_timestamp(), ready_at = clock_timestamp(), assigned_at = clock_timestamp(), picked_up_at = clock_timestamp(), rider_id = $2 WHERE id = $1`,
		created.ID, env.riderID)
	require.NoError(t, err)
	_, err = env.pools.API.Exec(t.Context(), `UPDATE riders SET active_orders = 0 WHERE id = $1`, env.riderID)
	require.NoError(t, err)

	rec := env.doJSON(t, http.MethodPost, "/api/orders/"+created.ID.String()+"/status", env.riderTok, "", `{"status":"DELIVERED"}`)
	assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())

	var dbStatus string
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT status FROM orders WHERE id = $1`, created.ID).Scan(&dbStatus))
	assert.Equal(t, string(domain.OrderStatusPickedUp), dbStatus, "failed active_orders decrement must roll back status update")
	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestPickupReusesPrefetchedRiderLocation(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupOrdersTestEnv(t)

	locator := &countingRiderLocator{coords: domain.Coords{Lat: 26.9150, Lng: 75.7900}}
	pub := &spyPublisher{}
	logger := telemetry.NewLogger(&bytes.Buffer{})
	srv := httpapi.NewServer(httpapi.Deps{
		Logger: logger,
		Auth:   env.authSvc,
	})
	orders.NewHandler(orders.Deps{
		Pool:         env.pools.API,
		RiverClient:  env.riverClient,
		Auth:         env.authSvc,
		Publisher:    pub,
		RiderLocator: locator,
		Logger:       logger,
	}).Register(srv.API)

	recCreate := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-pickup-reuse",
		`{"restaurant_id":"`+env.restaurantID.String()+`","total":240}`)
	require.Equal(t, http.StatusCreated, recCreate.Code, recCreate.Body.String())
	var created orders.OrderDetail
	require.NoError(t, json.Unmarshal(recCreate.Body.Bytes(), &created))

	_, err := env.pools.API.Exec(t.Context(),
		`UPDATE orders SET status = 'READY', payment_status = 'PAID', paid_at = clock_timestamp(), ready_at = clock_timestamp(), assigned_at = clock_timestamp(), rider_id = $2 WHERE id = $1`,
		created.ID, env.riderID)
	require.NoError(t, err)
	_, err = env.pools.API.Exec(t.Context(), `UPDATE riders SET active_orders = 1 WHERE id = $1`, env.riderID)
	require.NoError(t, err)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/orders/"+created.ID.String()+"/status", bytes.NewBufferString(`{"status":"PICKED_UP"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+env.riderTok)
	rec := httptest.NewRecorder()
	srv.Router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	assert.Equal(t, int32(1), locator.getCalls.Load(), "PICKED_UP must prefetch rider location once and reuse it for response and event publish")
	events := pub.snapshot()
	require.Len(t, events, 1)
	require.NotNil(t, events[0].RiderLocation)
	assert.InDelta(t, 26.9150, events[0].RiderLocation.Lat, 1e-6)
	assert.InDelta(t, 75.7900, events[0].RiderLocation.Lng, 1e-6)
	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
