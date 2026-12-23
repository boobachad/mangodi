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

func TestWebhookRejectsWrongAmountOnSecondEventIDForPaidOrder(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupPaymentsTestEnv(t)

	now := time.Now().Unix()

	payload1 := []byte(`{"id":"evt_paid_1","type":"payment.succeeded","data":{"order_id":"` + env.orderID.String() + `","amount":250.5}}`)
	rec1 := env.postWebhook(t, signWebhook(testWebhookSecret, now, payload1), payload1)
	require.Equal(t, http.StatusOK, rec1.Code, "first valid payment must succeed: %s", rec1.Body.String())

	payload2 := []byte(`{"id":"evt_wrong_amt_2","type":"payment.succeeded","data":{"order_id":"` + env.orderID.String() + `","amount":999.99}}`)
	rec2 := env.postWebhook(t, signWebhook(testWebhookSecret, now, payload2), payload2)
	require.Equal(t, http.StatusUnprocessableEntity, rec2.Code, "new event_id with wrong amount must return 422: %s", rec2.Body.String())
	assert.Contains(t, rec2.Body.String(), "VALIDATION_ERROR")

	rec3 := env.postWebhook(t, signWebhook(testWebhookSecret, now, payload1), payload1)
	require.Equal(t, http.StatusOK, rec3.Code, "exact event_id replay must return 200: %s", rec3.Body.String())
	var out struct {
		Received  bool `json:"received"`
		Duplicate bool `json:"duplicate"`
	}
	require.NoError(t, json.Unmarshal(rec3.Body.Bytes(), &out))
	assert.True(t, out.Received)
	assert.True(t, out.Duplicate)

	var count int
	err := env.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM payment_events WHERE order_id = $1`, env.orderID).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
