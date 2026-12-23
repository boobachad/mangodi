package orders_test

import (
	"encoding/json"
	"net/http"
	"runtime/pprof"
	"testing"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestCreateOrderCamelCaseAndFlatDeliveryCoordAliases(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupOrdersTestEnv(t)

	bodyCamel := `{
		"restaurantId": "` + env.restaurantID.String() + `",
		"customerId": "` + env.customerID.String() + `",
		"items": [{"name": "dosa", "qty": 1, "price": 150}],
		"deliveryLocation": {"lat": 12.985, "lng": 77.605}
	}`
	recCamel := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-camel-1", bodyCamel)
	require.Equal(t, http.StatusCreated, recCamel.Code, recCamel.Body.String())

	var created1 struct {
		ID uuid.UUID `json:"id"`
	}
	require.NoError(t, json.Unmarshal(recCamel.Body.Bytes(), &created1))
	var lat1, lng1 float64
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT dropoff_lat, dropoff_lng FROM orders WHERE id = $1`, created1.ID).Scan(&lat1, &lng1))
	assert.InDelta(t, 12.985, lat1, 1e-6)
	assert.InDelta(t, 77.605, lng1, 1e-6)

	bodyFlat := `{
		"restaurantId": "` + env.restaurantID.String() + `",
		"items": [{"name": "idli", "qty": 2, "price": 60}],
		"delivery_lat": 12.982,
		"delivery_lng": 77.602
	}`
	recFlat := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-flat-1", bodyFlat)
	require.Equal(t, http.StatusCreated, recFlat.Code, recFlat.Body.String())

	var created2 struct {
		ID uuid.UUID `json:"id"`
	}
	require.NoError(t, json.Unmarshal(recFlat.Body.Bytes(), &created2))
	var lat2, lng2 float64
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT dropoff_lat, dropoff_lng FROM orders WHERE id = $1`, created2.ID).Scan(&lat2, &lng2))
	assert.InDelta(t, 12.982, lat2, 1e-6)
	assert.InDelta(t, 77.602, lng2, 1e-6)

	bodyConflictRest := `{
		"restaurant_id": "` + env.restaurantID.String() + `",
		"restaurantId": "` + uuid.NewString() + `",
		"total": 100
	}`
	recConflictRest := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-conflict-rest", bodyConflictRest)
	assert.Equal(t, http.StatusUnprocessableEntity, recConflictRest.Code, recConflictRest.Body.String())
	assertOrderErrCode(t, recConflictRest.Body.Bytes(), domain.ErrCodeValidationError)

	bodyConflictDrop := `{
		"restaurant_id": "` + env.restaurantID.String() + `",
		"total": 100,
		"dropoff": {"lat": 12.98, "lng": 77.60},
		"deliveryLocation": {"lat": 12.99, "lng": 77.61}
	}`
	recConflictDrop := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-conflict-drop", bodyConflictDrop)
	assert.Equal(t, http.StatusUnprocessableEntity, recConflictDrop.Code, recConflictDrop.Body.String())
	assertOrderErrCode(t, recConflictDrop.Body.Bytes(), domain.ErrCodeValidationError)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
