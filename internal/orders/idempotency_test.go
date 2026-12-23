package orders_test

import (
	"encoding/json"
	"net/http"
	"runtime/pprof"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/orders"
)

func TestCancelPaidOrderMarksRefundRequired(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupOrdersTestEnv(t)

	recCreate := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-paid-cancel",
		`{"restaurant_id":"`+env.restaurantID.String()+`","total":240}`)
	require.Equal(t, http.StatusCreated, recCreate.Code, recCreate.Body.String())
	var created orders.OrderDetail
	require.NoError(t, json.Unmarshal(recCreate.Body.Bytes(), &created))

	_, err := env.pools.API.Exec(t.Context(),
		`UPDATE orders SET payment_status = 'PAID', paid_at = clock_timestamp() WHERE id = $1`, created.ID)
	require.NoError(t, err)

	statusURL := "/api/orders/" + created.ID.String() + "/status"
	recCancel := env.doJSON(t, http.MethodPost, statusURL, env.customerTok, "", `{"status":"CANCELLED"}`)
	require.Equal(t, http.StatusOK, recCancel.Code, recCancel.Body.String())

	var cancelled orders.OrderDetail
	require.NoError(t, json.Unmarshal(recCancel.Body.Bytes(), &cancelled))
	assert.Equal(t, domain.OrderStatusCancelled, cancelled.Status)
	assert.Equal(t, domain.PaymentStatus("REFUND_REQUIRED"), cancelled.PaymentStatus)

	var dbPayStatus string
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT payment_status FROM orders WHERE id = $1`, created.ID).Scan(&dbPayStatus))
	assert.Equal(t, "REFUND_REQUIRED", dbPayStatus)

	var refundMeta string
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT COALESCE(metadata->>'refund_required', '') FROM order_events WHERE order_id = $1 AND event_type = 'ORDER_CANCELLED'`,
		created.ID).Scan(&refundMeta))
	assert.Equal(t, "true", refundMeta, "ORDER_CANCELLED on PAID order must record refund_required metadata")

	recCreate2 := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, "idem-unpaid-cancel",
		`{"restaurant_id":"`+env.restaurantID.String()+`","total":150}`)
	require.Equal(t, http.StatusCreated, recCreate2.Code, recCreate2.Body.String())
	var created2 orders.OrderDetail
	require.NoError(t, json.Unmarshal(recCreate2.Body.Bytes(), &created2))

	recCancel2 := env.doJSON(t, http.MethodPost, "/api/orders/"+created2.ID.String()+"/status", env.customerTok, "", `{"status":"CANCELLED"}`)
	require.Equal(t, http.StatusOK, recCancel2.Code, recCancel2.Body.String())

	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT payment_status FROM orders WHERE id = $1`, created2.ID).Scan(&dbPayStatus))
	assert.Equal(t, "PENDING", dbPayStatus)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
