package payments_test

import (
	"encoding/json"
	"net/http"
	"runtime/pprof"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestWebhookPaymentSucceededAfterCancelMarksRefundRequired(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupPaymentsTestEnv(t)

	_, err := env.pools.API.Exec(t.Context(), `
		UPDATE orders SET status = 'CANCELLED', updated_at = clock_timestamp(), event_seq = event_seq + 1
		WHERE id = $1
	`, env.orderID)
	require.NoError(t, err)

	now := time.Now().Unix()
	payload1 := []byte(`{"id":"evt_late_pay_1","type":"payment.succeeded","data":{"order_id":"` + env.orderID.String() + `","amount":250.5}}`)
	rec1 := env.postWebhook(t, signWebhook(testWebhookSecret, now, payload1), payload1)
	require.Equal(t, http.StatusOK, rec1.Code, rec1.Body.String())

	var payStatus string
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT payment_status FROM orders WHERE id = $1`, env.orderID).Scan(&payStatus))
	assert.Equal(t, "REFUND_REQUIRED", payStatus)

	var eventCount int
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT COUNT(*) FROM order_events WHERE order_id = $1 AND event_type = 'PAYMENT_RECEIVED_AFTER_CANCEL'`,
		env.orderID).Scan(&eventCount))
	assert.Equal(t, 1, eventCount)

	payload2 := []byte(`{"id":"evt_late_pay_2","type":"payment.succeeded","data":{"order_id":"` + env.orderID.String() + `","amount":250.5}}`)
	rec2 := env.postWebhook(t, signWebhook(testWebhookSecret, now, payload2), payload2)
	require.Equal(t, http.StatusOK, rec2.Code, rec2.Body.String())
	var body2 map[string]bool
	require.NoError(t, json.Unmarshal(rec2.Body.Bytes(), &body2))
	assert.True(t, body2["received"])
	assert.True(t, body2["duplicate"])

	var peCount int
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT COUNT(*) FROM payment_events WHERE order_id = $1 AND event_type = 'payment.succeeded'`,
		env.orderID).Scan(&peCount))
	assert.Equal(t, 1, peCount)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
