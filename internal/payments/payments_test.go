package payments_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/payments"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
)

const (
	testWebhookSecret = "whsec_test_webhook_secret"
)

type spyPublisher struct {
	mu     sync.Mutex
	events []domain.TrackEvent
}

func (s *spyPublisher) PublishTrackEvent(_ context.Context, ev domain.TrackEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
	return nil
}

func (s *spyPublisher) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

func signWebhook(secret string, ts int64, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = fmt.Fprintf(mac, "%d.", ts)
	_, _ = mac.Write(body)
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

type paymentTestEnv struct {
	pools    *db.Pools
	lockConn *pgx.Conn
	srv      *httpapi.Server
	pub      *spyPublisher
	orderID  uuid.UUID
}

func setupPaymentsTestEnv(t *testing.T) *paymentTestEnv {
	t.Helper()

	dbURL := testutil.DBURL()
	ctx := t.Context()
	lockConn := testutil.AcquireDBLock(t, dbURL)

	pools, err := db.NewPools(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pools.Close)

	require.NoError(t, db.Migrate(ctx, pools, db.FindMigrationsDir()))
	_, err = pools.API.Exec(ctx, `
		TRUNCATE dispatch_offers, order_events, payment_events, idempotency_keys, orders, riders, restaurants, users RESTART IDENTITY CASCADE;
	`)
	require.NoError(t, err)

	authSvc, err := auth.NewService("test-payments-jwt-secret-32-bytes!!")
	require.NoError(t, err)
	logger := telemetry.NewLogger(&bytes.Buffer{})
	srv := httpapi.NewServer(httpapi.Deps{
		Logger: logger,
		Auth:   authSvc,
	})

	pub := &spyPublisher{}
	h := payments.NewHandler(payments.Deps{
		Pool:          pools.API,
		WebhookSecret: testWebhookSecret,
		Publisher:     pub,
		Logger:        logger,
	})
	h.Register(srv.API)

	custID := uuid.New()
	restID := uuid.New()
	orderID := uuid.New()
	_, err = pools.API.Exec(ctx, `INSERT INTO users (id, role, name) VALUES ($1, 'customer', 'c1'), ($2, 'restaurant', 'r1')`, custID, restID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `INSERT INTO restaurants (id, lat, lng, avg_prep_seconds) VALUES ($1, 12.9716, 77.5946, 600)`, restID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq)
		VALUES ($1, $2, $3, 'PLACED', 'PENDING', 25050, '[]'::jsonb, 12.98, 77.60, 1)
	`, orderID, custID, restID)
	require.NoError(t, err)

	return &paymentTestEnv{
		pools:    pools,
		lockConn: lockConn,
		srv:      srv,
		pub:      pub,
		orderID:  orderID,
	}
}

func (e *paymentTestEnv) postWebhook(t *testing.T, sig string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/payments/webhook", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if sig != "" {
		req.Header.Set("X-Signature", sig)
	}
	e.srv.Router.ServeHTTP(rec, req)
	return rec
}

func assertPayErrCode(t *testing.T, body []byte, wantCode domain.ErrorCode) {
	t.Helper()
	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(body, &env), "response body must be JSON error envelope: %s", string(body))
	assert.Equal(t, string(wantCode), env.Error.Code)
}

func TestWebhookSignatureBeforeJSONAndStaleReplay(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupPaymentsTestEnv(t)

	malformed := []byte(`{"id": "evt_1", broken json`)
	recForged := env.postWebhook(t, fmt.Sprintf("t=%d,v1=deadbeef", time.Now().Unix()), malformed)
	assert.Equal(t, http.StatusUnauthorized, recForged.Code)
	assertPayErrCode(t, recForged.Body.Bytes(), domain.ErrCodeUnauthorized)

	staleTS := time.Now().Unix() - 305
	payload := []byte(`{"id":"evt_stale","type":"payment.succeeded","data":{"order_id":"` + env.orderID.String() + `","amount":250.5}}`)
	recStale := env.postWebhook(t, signWebhook(testWebhookSecret, staleTS, payload), payload)
	assert.Equal(t, http.StatusUnauthorized, recStale.Code)
	assertPayErrCode(t, recStale.Body.Bytes(), domain.ErrCodeWebhookTimestampExpired)

	futureTS := time.Now().Unix() + 305
	recFuture := env.postWebhook(t, signWebhook(testWebhookSecret, futureTS, payload), payload)
	assert.Equal(t, http.StatusUnauthorized, recFuture.Code)
	assertPayErrCode(t, recFuture.Body.Bytes(), domain.ErrCodeWebhookTimestampExpired)

	var payStatus string
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT payment_status FROM orders WHERE id = $1`, env.orderID).Scan(&payStatus))
	assert.Equal(t, "PENDING", payStatus)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}

func TestWebhookMissingOrder404AmountMatchAndIdempotentInbox(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupPaymentsTestEnv(t)
	now := time.Now().Unix()

	missingBody := []byte(`{"id":"evt_missing","type":"payment.succeeded","data":{"order_id":"` + uuid.NewString() + `","amount":250.5}}`)
	recMissing := env.postWebhook(t, signWebhook(testWebhookSecret, now, missingBody), missingBody)
	assert.Equal(t, http.StatusNotFound, recMissing.Code, recMissing.Body.String())
	assertPayErrCode(t, recMissing.Body.Bytes(), domain.ErrCodeNotFound)

	badAmtBody := []byte(`{"id":"evt_bad_amt","type":"payment.succeeded","data":{"order_id":"` + env.orderID.String() + `","amount":250.0}}`)
	recBadAmt := env.postWebhook(t, signWebhook(testWebhookSecret, now, badAmtBody), badAmtBody)
	assert.Equal(t, http.StatusUnprocessableEntity, recBadAmt.Code, recBadAmt.Body.String())

	var evtCount int
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM payment_events WHERE event_id = 'evt_bad_amt'`).Scan(&evtCount))
	assert.Equal(t, 0, evtCount)

	validBody := []byte(`{"id":"evt_ok_1","type":"payment.succeeded","data":{"order_id":"` + env.orderID.String() + `","amount":250.50}}`)
	validSig := signWebhook(testWebhookSecret, now, validBody)
	multiSig := "v1=not-hex, " + validSig
	recOK := env.postWebhook(t, multiSig, validBody)
	require.Equal(t, http.StatusOK, recOK.Code, recOK.Body.String())
	assert.JSONEq(t, `{"received":true,"duplicate":false}`, recOK.Body.String())

	var payStatus string
	var eventSeq int
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT payment_status, event_seq FROM orders WHERE id = $1`, env.orderID).Scan(&payStatus, &eventSeq))
	assert.Equal(t, "PAID", payStatus)
	assert.Equal(t, 2, eventSeq)
	assert.Equal(t, 1, env.pub.count())

	recDup := env.postWebhook(t, validSig, validBody)
	require.Equal(t, http.StatusOK, recDup.Code)
	assert.JSONEq(t, `{"received":true,"duplicate":true}`, recDup.Body.String())

	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT event_seq FROM orders WHERE id = $1`, env.orderID).Scan(&eventSeq))
	assert.Equal(t, 2, eventSeq)
	assert.Equal(t, 1, env.pub.count())

	failedBody := []byte(`{"id":"evt_late_fail","type":"payment.failed","data":{"order_id":"` + env.orderID.String() + `","amount":250.5}}`)
	recFail := env.postWebhook(t, signWebhook(testWebhookSecret, now, failedBody), failedBody)
	require.Equal(t, http.StatusOK, recFail.Code)
	require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT payment_status FROM orders WHERE id = $1`, env.orderID).Scan(&payStatus))
	assert.Equal(t, "PAID", payStatus)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
