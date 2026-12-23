package payments_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
)

func TestWebhookRejectsExcessV1Signatures(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupPaymentsTestEnv(t)

	rawBody := []byte(fmt.Sprintf(
		`{"id":"evt_v1_cap_1","type":"payment.succeeded","data":{"order_id":"%s","amount":250.5}}`,
		env.orderID.String(),
	))
	ts := time.Now().Unix()
	validSig := strings.TrimPrefix(signWebhook(testWebhookSecret, ts, rawBody), fmt.Sprintf("t=%d,v1=", ts))

	buildHeader := func(dummyCount int) string {
		parts := []string{fmt.Sprintf("t=%d", ts)}
		for range dummyCount {
			parts = append(parts, "v1=deadbeef")
		}
		parts = append(parts, "v1="+validSig)
		return strings.Join(parts, ",")
	}

	req9 := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/payments/webhook", bytes.NewReader(rawBody))
	req9.Header.Set("Content-Type", "application/json")
	req9.Header.Set("X-Signature", buildHeader(8))
	rec9 := httptest.NewRecorder()
	env.srv.Router.ServeHTTP(rec9, req9)

	require.Equal(t, http.StatusUnauthorized, rec9.Code)
	var errEnv struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(rec9.Body.Bytes(), &errEnv))
	assert.Equal(t, string(domain.ErrCodeUnauthorized), errEnv.Error.Code)

	var payStatus string
	var evtCount int
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT payment_status FROM orders WHERE id = $1`, env.orderID).Scan(&payStatus))
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM payment_events WHERE order_id = $1`, env.orderID).Scan(&evtCount))
	assert.Equal(t, "PENDING", payStatus)
	assert.Equal(t, 0, evtCount)

	req8 := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/payments/webhook", bytes.NewReader(rawBody))
	req8.Header.Set("Content-Type", "application/json")
	req8.Header.Set("X-Signature", buildHeader(7))
	rec8 := httptest.NewRecorder()
	env.srv.Router.ServeHTTP(rec8, req8)

	require.Equal(t, http.StatusOK, rec8.Code)
	assert.JSONEq(t, `{"received":true,"duplicate":false}`, rec8.Body.String())

	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT payment_status FROM orders WHERE id = $1`, env.orderID).Scan(&payStatus))
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM payment_events WHERE order_id = $1`, env.orderID).Scan(&evtCount))
	assert.Equal(t, "PAID", payStatus)
	assert.Equal(t, 1, evtCount)
}
