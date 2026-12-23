package payments_test

import (
	"fmt"
	"math"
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

func TestWebhookOverflowDuplicateTimestampAnd64KBCap(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupPaymentsTestEnv(t)

	now := time.Now().Unix()
	payload := []byte(`{"id":"evt_edge_1","type":"payment.succeeded","data":{"order_id":"` + env.orderID.String() + `","amount":250.5}}`)

	overflowTS := now - math.MinInt64
	recOverflow := env.postWebhook(t, signWebhook(testWebhookSecret, overflowTS, payload), payload)
	assert.Equal(t, http.StatusUnauthorized, recOverflow.Code, "int64 overflow timestamp must be rejected: %s", recOverflow.Body.String())
	assertPayErrCode(t, recOverflow.Body.Bytes(), domain.ErrCodeUnauthorized)

	freshSig := signWebhook(testWebhookSecret, now, payload)
	dupTSHeader := fmt.Sprintf("t=%d,%s", now-3600, freshSig)
	recDupTS := env.postWebhook(t, dupTSHeader, payload)
	assert.Equal(t, http.StatusUnauthorized, recDupTS.Code, "duplicate t= must be rejected: %s", recDupTS.Body.String())
	assertPayErrCode(t, recDupTS.Body.Bytes(), domain.ErrCodeUnauthorized)

	plusSig := strings.Replace(freshSig, "t=", "t=+", 1)
	recPlus := env.postWebhook(t, plusSig, payload)
	assert.Equal(t, http.StatusUnauthorized, recPlus.Code, "non-digit t= must be rejected: %s", recPlus.Body.String())
	assertPayErrCode(t, recPlus.Body.Bytes(), domain.ErrCodeUnauthorized)

	oversized := []byte(`{"id":"evt_big","type":"payment.succeeded","pad":"` + strings.Repeat("a", 65*1024) + `","data":{"order_id":"` + env.orderID.String() + `","amount":250.5}}`)
	recBig := env.postWebhook(t, signWebhook(testWebhookSecret, now, oversized), oversized)
	assert.Equal(t, http.StatusRequestEntityTooLarge, recBig.Code, "payload > 64KB must be rejected with 413: %s", recBig.Body.String())
	assertPayErrCode(t, recBig.Body.Bytes(), domain.ErrCodePayloadTooLarge)

	var payStatus string
	require.NoError(t, env.pools.API.QueryRow(t.Context(),
		`SELECT payment_status FROM orders WHERE id = $1`, env.orderID).Scan(&payStatus))
	assert.Equal(t, "PENDING", payStatus)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
