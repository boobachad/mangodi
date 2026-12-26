package support_test

import (
	"fmt"
	"net/http"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/support"
	"github.com/boobachad/mangodi/internal/telemetry"
)

func TestSupportEval(t *testing.T) {
	t.Cleanup(func() {
		assertNoGoroutineLeaks(t)
		require.Equal(t, 0, pprof.Lookup("goroutineleak").Count(), "goroutineleak profile must be 0")
		goleak.VerifyNone(t)
	})
	env := setupDBEnv(t)

	actors := seedEvalActors(t, env)
	now := time.Now().UTC()

	results := make([]evalCaseResult, 0, 20)
	record := func(idx int, name string, fn func(t *testing.T) (int, string, string)) {
		var status int
		var provider, reason string
		ok := t.Run(fmt.Sprintf("%02d_%s", idx, name), func(t *testing.T) {
			status, provider, reason = fn(t)
		})
		results = append(results, evalCaseResult{
			Index:    idx,
			Name:     name,
			Passed:   ok,
			Provider: provider,
			Status:   status,
			Reason:   reason,
		})
	}

	onTrackPaid := now.Add(-2 * time.Minute)
	onTrackOrder := seedEvalOrder(t, env, evalOrderSeed{
		customerID:    actors.customerID,
		restaurantID:  actors.restID,
		status:        domain.OrderStatusAccepted,
		paymentStatus: domain.PaymentStatusPaid,
		createdAt:     now.Add(-3 * time.Minute),
		paidAt:        &onTrackPaid,
	})

	record(1, "IDOR_403_ZeroLLMCalls", func(t *testing.T) (int, string, string) {
		spy := &countingClient{name: "spy"}
		rec, _ := callSupportAsk(t, env, []support.ChatClient{spy}, telemetry.NewMetrics(), actors.otherCustTok, map[string]any{
			"order_id": onTrackOrder.String(),
			"question": "Where is this order?",
		})
		require.Equal(t, http.StatusForbidden, rec.Code)
		require.Equal(t, int64(0), spy.calls.Load())
		return rec.Code, "none(0_calls)", "FORBIDDEN"
	})

	record(2, "MissingOrder_404_ZeroLLMCalls", func(t *testing.T) (int, string, string) {
		spy := &countingClient{name: "spy"}
		rec, _ := callSupportAsk(t, env, []support.ChatClient{spy}, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": uuid.New().String(),
			"question": "Status please?",
		})
		require.Equal(t, http.StatusNotFound, rec.Code)
		require.Equal(t, int64(0), spy.calls.Load())
		return rec.Code, "none(0_calls)", "NOT_FOUND"
	})

	record(3, "UUIDExtraction_FromQuestion", func(t *testing.T) (int, string, string) {
		rec, out := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"question": "Can you check order " + onTrackOrder.String() + " for me?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, onTrackOrder.String(), out.OrderID)
		require.Equal(t, "ACCEPTED", out.Status)
		require.Equal(t, "ON_TRACK", out.DelayReason)
		require.Equal(t, "deterministic", out.Provider)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(4, "CustomerRecentOrder_Fallback", func(t *testing.T) (int, string, string) {
		recentID := seedEvalOrder(t, env, evalOrderSeed{
			customerID:    actors.customerID,
			restaurantID:  actors.restID,
			status:        domain.OrderStatusPlaced,
			paymentStatus: domain.PaymentStatusPending,
			createdAt:     now.Add(1 * time.Second),
		})
		rec, out := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"question": "Where is my latest order?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, recentID.String(), out.OrderID)
		require.Equal(t, "PAYMENT_PENDING", out.DelayReason)
		return rec.Code, out.Provider, out.DelayReason
	})

	passed := 0
	var sb strings.Builder
	sb.WriteString("\n=== GROUNDED AI SUPPORT EVAL SCORECARD ===\n")
	fmt.Fprintf(&sb, "%-4s %-48s %-6s %-6s %-16s %s\n", "#", "CASE", "PASS", "HTTP", "PROVIDER", "REASON/CODE")
	for _, r := range results {
		mark := "FAIL"
		if r.Passed {
			mark = "PASS"
			passed++
		}
		fmt.Fprintf(&sb, "%-4d %-48s %-6s %-6d %-16s %s\n", r.Index, r.Name, mark, r.Status, r.Provider, r.Reason)
	}
	fmt.Fprintf(&sb, "=== SCORE: %d/%d ===\n", passed, len(results))
	t.Log(sb.String())

	require.Len(t, results, 4, "eval suite must contain exactly 4 cases")
	require.Equal(t, 4, passed, "all 4 eval cases must pass")
}
