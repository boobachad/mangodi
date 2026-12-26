package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func (s *simulator) checkExitGate(numOrders, stuckOrders int, metricsSnap evalMetricsSnapshot, mErr error) error {
	s.mu.Lock()
	createdOrders := len(s.ordersByID)
	s.mu.Unlock()

	var failures []string
	if s.ordersCreatedFailed.Load() != 0 {
		failures = append(failures, fmt.Sprintf("orders_created_failed=%d (want 0)", s.ordersCreatedFailed.Load()))
	}
	if createdOrders != numOrders {
		failures = append(failures, fmt.Sprintf("orders_created=%d (want %d)", createdOrders, numOrders))
	}
	if s.doubleAssignments.Load() != 0 {
		failures = append(failures, fmt.Sprintf("double_assignments=%d (want 0)", s.doubleAssignments.Load()))
	}
	if s.capacityViolations.Load() != 0 {
		failures = append(failures, fmt.Sprintf("capacity_violations=%d (want 0)", s.capacityViolations.Load()))
	}
	if stuckOrders != 0 {
		failures = append(failures, fmt.Sprintf("stuck_orders=%d (want 0)", stuckOrders))
	}
	if s.http5xx.Load() != 0 {
		failures = append(failures, fmt.Sprintf("http_5xx=%d (want 0)", s.http5xx.Load()))
	}
	if s.sseLocationTicks.Load() <= 0 {
		failures = append(failures, "sse_location_ticks=0 (want > 0)")
	}
	if s.forgedTotal.Load() == 0 || s.forged401.Load() != s.forgedTotal.Load() {
		failures = append(failures, fmt.Sprintf("forged_webhooks_401=%d/%d (want all 401)", s.forged401.Load(), s.forgedTotal.Load()))
	}
	if s.staleTotal.Load() == 0 || s.stale401.Load() != s.staleTotal.Load() {
		failures = append(failures, fmt.Sprintf("stale_webhooks_401=%d/%d (want all 401)", s.stale401.Load(), s.staleTotal.Load()))
	}
	if s.lateAcceptTotal.Load() == 0 || s.lateAccept409.Load() != s.lateAcceptTotal.Load() {
		failures = append(failures, fmt.Sprintf("late_accepts_409=%d/%d (want all 409)", s.lateAccept409.Load(), s.lateAcceptTotal.Load()))
	}
	if mErr != nil {
		failures = append(failures, fmt.Sprintf("eval_metrics_unavailable: %v", mErr))
	} else if metricsSnap.OffersExpired < s.lateAcceptTotal.Load() {
		failures = append(failures, fmt.Sprintf("offers_expired=%d (want >= %d for genuine timeout expiry)", metricsSnap.OffersExpired, s.lateAcceptTotal.Load()))
	}
	if s.duplicateWebhookTotal.Load() == 0 || s.duplicateWebhookOK.Load() != s.duplicateWebhookTotal.Load() {
		failures = append(failures, fmt.Sprintf("duplicate_webhooks_ok=%d/%d (want all 200)", s.duplicateWebhookOK.Load(), s.duplicateWebhookTotal.Load()))
	}
	if s.supportTotal.Load() == 0 || s.supportOK.Load() != s.supportTotal.Load() {
		failures = append(failures, fmt.Sprintf("support_queries_ok=%d/%d (want all 200)", s.supportOK.Load(), s.supportTotal.Load()))
	}
	if s.hijackTotal.Load() > 0 && s.hijack403.Load() != s.hijackTotal.Load() {
		failures = append(failures, fmt.Sprintf("hijack_403=%d/%d (want all 403)", s.hijack403.Load(), s.hijackTotal.Load()))
	}
	if s.doubleCreateTotal.Load() > 0 && s.doubleCreateOK.Load() != s.doubleCreateTotal.Load() {
		failures = append(failures, fmt.Sprintf("double_create_ok=%d/%d (want all matching)", s.doubleCreateOK.Load(), s.doubleCreateTotal.Load()))
	}
	if s.sseWireViolations.Load() != 0 {
		failures = append(failures, fmt.Sprintf("sse_wire_violations=%d (want 0)", s.sseWireViolations.Load()))
	}
	if mErr == nil && metricsSnap.ActiveSSEStreams != 0 {
		failures = append(failures, fmt.Sprintf("active_sse_streams=%d (want 0)", metricsSnap.ActiveSSEStreams))
	}
	if mErr == nil && s.initialGoroutines > 0 {
		baseNonIdle := s.initialGoroutines - int(s.initialIdleHTTPConns)
		currNonIdle := metricsSnap.Goroutines - int(metricsSnap.IdleHTTPConns)
		if delta := currNonIdle - baseNonIdle; delta > 30 {
			failures = append(failures, fmt.Sprintf("goroutine_delta=%d (want <= 30; raw=%d idle=%d base_non_idle=%d)", delta, metricsSnap.Goroutines, metricsSnap.IdleHTTPConns, baseNonIdle))
		}
	}
	if len(failures) > 0 {
		return errors.New(strings.Join(failures, "; "))
	}
	return nil
}

func verifyDirectSQLInvariants(ctx context.Context, databaseURL string) error {
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	var doubleAssigned, capViolations, orphanedPending int
	if err := conn.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT order_id FROM dispatch_offers WHERE status = 'ACCEPTED' GROUP BY order_id HAVING COUNT(*) > 1
		) dup
	`).Scan(&doubleAssigned); err != nil {
		return fmt.Errorf("query double_assignments: %w", err)
	}
	if err := conn.QueryRow(ctx, `
		SELECT COUNT(*) FROM riders WHERE active_orders > capacity OR active_orders < 0
	`).Scan(&capViolations); err != nil {
		return fmt.Errorf("query capacity_violations: %w", err)
	}
	if err := conn.QueryRow(ctx, `
		SELECT COUNT(*) FROM dispatch_offers d JOIN orders o ON o.id = d.order_id
		WHERE d.status = 'PENDING' AND o.status IN ('DELIVERED', 'CANCELLED')
	`).Scan(&orphanedPending); err != nil {
		return fmt.Errorf("query orphaned_pending: %w", err)
	}
	if doubleAssigned > 0 || capViolations > 0 || orphanedPending > 0 {
		return fmt.Errorf("double_assignments=%d capacity_violations=%d orphaned_pending=%d", doubleAssigned, capViolations, orphanedPending)
	}
	return nil
}

func (s *simulator) countStuckOrders(ctx context.Context) int {
	s.mu.Lock()
	recs := make([]*orderRecord, 0, len(s.ordersByID))
	for _, r := range s.ordersByID {
		recs = append(recs, r)
	}
	s.mu.Unlock()

	stuck := 0
	for _, rec := range recs {
		cust := s.actors.Customers[rec.CustomerIdx]
		code, raw, err := s.doJSON(ctx, http.MethodGet, "/api/orders/"+rec.ID, cust.Token, nil, nil)
		if err != nil || code != http.StatusOK {
			stuck++
			continue
		}
		var out struct {
			Status string `json:"status"`
		}
		if json.Unmarshal(raw, &out) != nil || out.Status != "DELIVERED" {
			stuck++
		}
	}
	return stuck
}

func (s *simulator) fetchSettledMetrics(ctx context.Context, maxWait time.Duration) (evalMetricsSnapshot, error) {
	snap, err := s.fetchMetrics(ctx)
	if err != nil || snap.ActiveSSEStreams == 0 || maxWait <= 0 {
		return snap, err
	}
	deadline := time.Now().Add(maxWait)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return snap, ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
		next, nextErr := s.fetchMetrics(ctx)
		if nextErr != nil {
			return snap, nextErr
		}
		snap = next
		if snap.ActiveSSEStreams == 0 {
			return snap, nil
		}
	}
	return snap, nil
}

func (s *simulator) fetchMetrics(ctx context.Context) (evalMetricsSnapshot, error) {
	code, raw, err := s.doJSON(ctx, http.MethodGet, "/api/eval/metrics", "", nil, nil)
	if err != nil {
		return evalMetricsSnapshot{}, err
	}
	if code != http.StatusOK {
		return evalMetricsSnapshot{}, fmt.Errorf("status %d", code)
	}
	var snap evalMetricsSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return evalMetricsSnapshot{}, err
	}
	return snap, nil
}
