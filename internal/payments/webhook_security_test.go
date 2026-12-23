package payments_test

import (
	"encoding/json"
	"net/http"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestWebhookOversizedBodyReturnsPayloadTooLargeCode(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupPaymentsTestEnv(t)

	now := time.Now().Unix()
	oversized := []byte(`{"id":"evt_big","type":"payment.succeeded","pad":"` + strings.Repeat("x", 65*1024) + `"}`)
	rec := env.postWebhook(t, signWebhook(testWebhookSecret, now, oversized), oversized)

	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())

	var errEnv struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errEnv))
	assert.Equal(t, "PAYLOAD_TOO_LARGE", errEnv.Error.Code)
	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestWebhookControlCharEventIDPersistsValidJSONB(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupPaymentsTestEnv(t)

	now := time.Now().Unix()
	payload := []byte(`{"id":"evt_ctrl_\u0007_\u001b","type":"payment.succeeded","data":{"order_id":"` + env.orderID.String() + `","amount":250.5}}`)
	rec := env.postWebhook(t, signWebhook(testWebhookSecret, now, payload), payload)

	require.Equal(t, http.StatusOK, rec.Code, "control-char event_id must not fail JSONB insert: %s", rec.Body.String())

	var payStatus string
	var metaEventID string
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `
		SELECT o.payment_status, e.metadata->>'event_id'
		FROM orders o
		JOIN order_events e ON e.order_id = o.id AND e.event_type = 'PAYMENT_SUCCEEDED'
		WHERE o.id = $1
	`, env.orderID).Scan(&payStatus, &metaEventID))
	assert.Equal(t, "PAID", payStatus)
	assert.Equal(t, "evt_ctrl_\a_\x1b", metaEventID)
	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
