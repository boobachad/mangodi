package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"
)

func (s *simulator) fireOrder(ctx, sseCtx context.Context, idx int, sseWG *sync.WaitGroup) {
	custIdx := idx % len(s.actors.Customers)
	restIdx := idx % len(s.actors.Restaurants)
	cust := s.actors.Customers[custIdx]
	rest := s.actors.Restaurants[restIdx]

	amount := 150 + (idx%5)*25
	runID := s.runID
	if runID == "" {
		runID = strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	idemKey := fmt.Sprintf("sim-order-%s-%d", runID, idx)
	orderPayload := map[string]any{
		"restaurant_id": rest.ID,
		"items":         []map[string]any{{"name": "meal", "qty": 1, "price": amount}},
		"total":         amount,
		"dropoff":       map[string]float64{"lat": 12.9816 + float64(idx%10)*0.0005, "lng": 77.6046 + float64(idx%10)*0.0005},
	}
	code, raw, err := s.createOrderWithOptionalDoubleCreate(ctx, idx, cust.Token, idemKey, orderPayload)
	if err != nil || code != http.StatusCreated {
		s.ordersCreatedFailed.Add(1)
		return
	}

	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &created); err != nil || created.ID == "" {
		s.ordersCreatedFailed.Add(1)
		return
	}

	rec := &orderRecord{
		ID:            created.ID,
		CustomerIdx:   custIdx,
		RestaurantIdx: restIdx,
		WantSSE:       idx < 20,
		WantRace:      idx >= 20 && idx < 25,
		WantLate:      idx >= 25 && idx < 28,
	}
	s.mu.Lock()
	s.ordersByID[created.ID] = rec
	s.mu.Unlock()

	// Open 20 live SSE listeners verifying location_tick delivery.
	if rec.WantSSE {
		sseWG.Add(1)
		go func(orderID, token string) {
			defer sseWG.Done()
			s.listenSSE(sseCtx, orderID, token)
		}(created.ID, cust.Token)
	}

	// Inject forged & stale webhooks on a sample of orders (assert all 401).
	if idx%30 == 0 {
		forgedBody := []byte(fmt.Sprintf(`{"id":"evt-forged-%s-%d","type":"payment.succeeded","data":{"order_id":"%s","amount":%d}}`, runID, idx, created.ID, amount))
		s.forgedTotal.Add(1)
		fCode, _, _ := s.doJSON(ctx, http.MethodPost, "/api/payments/webhook", "", map[string]string{
			"X-Signature": fmt.Sprintf("t=%d,v1=0000000000000000000000000000000000000000000000000000000000000000", time.Now().Unix()),
		}, forgedBody)
		if fCode == http.StatusUnauthorized {
			s.forged401.Add(1)
		}

		staleBody := []byte(fmt.Sprintf(`{"id":"evt-stale-%s-%d","type":"payment.succeeded","data":{"order_id":"%s","amount":%d}}`, runID, idx, created.ID, amount))
		s.staleTotal.Add(1)
		staleSig := signHMAC(s.webhookSecret, time.Now().Unix()-400, staleBody)
		sCode, _, _ := s.doJSON(ctx, http.MethodPost, "/api/payments/webhook", "", map[string]string{
			"X-Signature": staleSig,
		}, staleBody)
		if sCode == http.StatusUnauthorized {
			s.stale401.Add(1)
		}
	}

	// Send signed valid payment.succeeded webhook.
	whBody := []byte(fmt.Sprintf(`{"id":"evt-sim-%s-%d","type":"payment.succeeded","data":{"order_id":"%s","amount":%d}}`, runID, idx, created.ID, amount))
	sig := signHMAC(s.webhookSecret, time.Now().Unix(), whBody)
	wCode, _, _ := s.doJSON(ctx, http.MethodPost, "/api/payments/webhook", "", map[string]string{"X-Signature": sig}, whBody)
	if wCode != http.StatusOK {
		return
	}

	// Fire duplicate signed webhook on every 10th order.
	if idx%10 == 0 {
		s.duplicateWebhookTotal.Add(1)
		dCode, _, _ := s.doJSON(ctx, http.MethodPost, "/api/payments/webhook", "", map[string]string{"X-Signature": sig}, whBody)
		if dCode == http.StatusOK {
			s.duplicateWebhookOK.Add(1)
		}
	}

	// Advance PLACED -> ACCEPTED -> READY.
	_, _, _ = s.doJSON(ctx, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", created.ID), rest.Token, nil, map[string]string{"status": "ACCEPTED"})
	_, _, _ = s.doJSON(ctx, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", created.ID), rest.Token, nil, map[string]string{"status": "READY"})

	// Exercise /api/support/ask on every 15th order (20 queries across distinct customers).
	if idx%15 == 0 {
		s.supportTotal.Add(1)
		qCode, _, _ := s.doJSON(ctx, http.MethodPost, "/api/support/ask", cust.Token, nil, map[string]any{
			"order_id": created.ID,
			"question": "What is the status of my order?",
		})
		if qCode == http.StatusOK {
			s.supportOK.Add(1)
		}
	}
}

func (s *simulator) createOrderWithOptionalDoubleCreate(
	ctx context.Context,
	idx int,
	token, idemKey string,
	payload map[string]any,
) (int, []byte, error) {
	if idx == 0 || idx%25 != 0 {
		return s.doJSON(ctx, http.MethodPost, "/api/orders", token, map[string]string{"Idempotency-Key": idemKey}, payload)
	}
	s.doubleCreateTotal.Add(1)
	start := make(chan struct{})
	var (
		wg           sync.WaitGroup
		code1, code2 int
		raw1, raw2   []byte
		err1, err2   error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		code1, raw1, err1 = s.doJSON(ctx, http.MethodPost, "/api/orders", token, map[string]string{"Idempotency-Key": idemKey}, payload)
	}()
	go func() {
		defer wg.Done()
		<-start
		code2, raw2, err2 = s.doJSON(ctx, http.MethodPost, "/api/orders", token, map[string]string{"Idempotency-Key": idemKey}, payload)
	}()
	close(start)
	wg.Wait()

	var o1, o2 struct {
		ID string `json:"id"`
	}
	if err1 == nil && err2 == nil && code1 == http.StatusCreated && code2 == http.StatusCreated &&
		json.Unmarshal(raw1, &o1) == nil && json.Unmarshal(raw2, &o2) == nil && o1.ID != "" && o1.ID == o2.ID {
		s.doubleCreateOK.Add(1)
	}
	return code1, raw1, err1
}

func signHMAC(secret string, ts int64, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strconv.FormatInt(ts, 10)))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}
