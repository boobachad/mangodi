package payments_test

import (
	"net/http"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
)

func TestWebhookRejectsTrailingJSONAndOversizedEventFields(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupPaymentsTestEnv(t)

	now := time.Now().Unix()

	trailing := []byte(`{"id":"evt_trail_1","type":"payment.succeeded","data":{"order_id":"` + env.orderID.String() + `","amount":250.5}}{"junk":1}`)
	recTrail := env.postWebhook(t, signWebhook(testWebhookSecret, now, trailing), trailing)
	assert.Equal(t, http.StatusBadRequest, recTrail.Code, "trailing JSON must be rejected: %s", recTrail.Body.String())
	assertPayErrCode(t, recTrail.Body.Bytes(), domain.ErrCodeBadRequest)

	longID := []byte(`{"id":"` + strings.Repeat("e", 256) + `","type":"payment.succeeded","data":{"order_id":"` + env.orderID.String() + `","amount":250.5}}`)
	recLongID := env.postWebhook(t, signWebhook(testWebhookSecret, now, longID), longID)
	assert.Equal(t, http.StatusUnprocessableEntity, recLongID.Code, "oversized event_id must be rejected: %s", recLongID.Body.String())
	assertPayErrCode(t, recLongID.Body.Bytes(), domain.ErrCodeValidationError)

	longType := []byte(`{"id":"evt_long_type","type":"` + strings.Repeat("t", 65) + `","data":{"order_id":"` + env.orderID.String() + `","amount":250.5}}`)
	recLongType := env.postWebhook(t, signWebhook(testWebhookSecret, now, longType), longType)
	assert.Equal(t, http.StatusUnprocessableEntity, recLongType.Code, "oversized event_type must be rejected: %s", recLongType.Body.String())
	assertPayErrCode(t, recLongType.Body.Bytes(), domain.ErrCodeValidationError)

	var payStatus string
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT payment_status FROM orders WHERE id = $1`, env.orderID).Scan(&payStatus))
	assert.Equal(t, "PENDING", payStatus)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
