package orders_test

import (
	"net/http"
	"runtime/pprof"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestCreateOrderRejectsTrailingJSONAndNonCustomerID(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupOrdersTestEnv(t)

	trailing := `{"restaurant_id":"` + env.restaurantID.String() + `","total":150}{"extra":true}`
	recTrail := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-trail-1", trailing)
	assert.Equal(t, http.StatusBadRequest, recTrail.Code, "trailing JSON must be rejected: %s", recTrail.Body.String())

	nonCustBody := `{"restaurant_id":"` + env.restaurantID.String() + `","customer_id":"` + env.riderID.String() + `","total":150}`
	recRole := env.doJSON(t, http.MethodPost, "/api/orders", env.adminTok, "idem-admin-noncust-1", nonCustBody)
	assert.Equal(t, http.StatusUnprocessableEntity, recRole.Code, "admin customer_id with non-customer role must be rejected: %s", recRole.Body.String())

	var count int
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM orders`).Scan(&count))
	assert.Equal(t, 0, count)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
