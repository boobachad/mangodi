package support

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/boobachad/mangodi/internal/domain"
)

const (
	ProviderDeterministic = "deterministic"

	defaultCircuitOpenDuration     = 60 * time.Second
	defaultCircuitFailureThreshold = 3
	llmRequestTimeout              = 8 * time.Second
	maxProviderErrorBytes          = 512
	maxTurn1ToolCalls              = 3
)

var etaMinutesRe = regexp.MustCompile(`\b(\d+)\s*(?:-\s*(\d+)\s*)?(?:min|mins|minute|minutes)\b`)

// RateLimitError represents an upstream HTTP 429 / throttling error that should fail over
// without tripping the provider's availability circuit breaker.
type RateLimitError struct {
	Provider   string
	StatusCode int
	Body       string
}

func (e *RateLimitError) Error() string {
	return fmt.Sprintf("%s rate limited (status %d): %s", e.Provider, e.StatusCode, e.Body)
}

func truncateErrorText(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	return s[:maxBytes]
}

func IsRateLimitError(err error) bool {
	_, ok := errors.AsType[*RateLimitError](err)
	return ok
}

type OrderSnapshot struct {
	OrderID            uuid.UUID            `json:"order_id"`
	Status             domain.OrderStatus   `json:"status"`
	PaymentStatus      domain.PaymentStatus `json:"payment_status"`
	DelayReason        domain.DelayReason   `json:"delay_reason"`
	ETASeconds         int                  `json:"eta_seconds"`
	HasRider           bool                 `json:"has_rider"`
	OfferCount         int                  `json:"offer_count"`
	ExpiredOfferCount  int                  `json:"expired_offer_count"`
	PendingOfferCount  int                  `json:"pending_offer_count"`
	AvgPrepSeconds     int                  `json:"avg_prep_seconds"`
	RiderLocation      *domain.Coords       `json:"rider_location,omitempty"`
	RiderLocationStale bool                 `json:"rider_location_stale,omitempty"`
}

type LLMResult struct {
	Answer              string
	ReportedStatus      string
	ReportedDelayReason string
	Provider            string
	Model               string
}

type ChatClient interface {
	Name() string
	Ask(ctx context.Context, question string, tools *ToolBundle) (LLMResult, error)
}

type ToolBundle struct {
	snap OrderSnapshot
}

func NewToolBundle(snap OrderSnapshot) *ToolBundle {
	return &ToolBundle{snap: snap}
}

func (b *ToolBundle) Execute(name string) string {
	var payload any
	switch name {
	case "get_order_state":
		payload = map[string]any{
			"order_id":       b.snap.OrderID.String(),
			"status":         b.snap.Status,
			"payment_status": b.snap.PaymentStatus,
			"delay_reason":   b.snap.DelayReason,
			"has_rider":      b.snap.HasRider,
		}
	case "get_dispatch_telemetry":
		payload = map[string]any{
			"has_rider":           b.snap.HasRider,
			"offer_count":         b.snap.OfferCount,
			"expired_offer_count": b.snap.ExpiredOfferCount,
			"pending_offer_count": b.snap.PendingOfferCount,
			"delay_reason":        b.snap.DelayReason,
		}
	case "get_rider_eta":
		payload = map[string]any{
			"eta_seconds":          b.snap.ETASeconds,
			"has_rider":            b.snap.HasRider,
			"rider_location":       b.snap.RiderLocation,
			"rider_location_stale": b.snap.RiderLocationStale,
		}
	default:
		payload = map[string]string{"error": "unknown tool"}
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return `{}`
	}
	return string(raw)
}

type CircuitBreaker struct {
	mu        sync.Mutex
	openFor   time.Duration
	threshold int
	failures  map[string]int
	openTill  map[string]time.Time
}

func NewCircuitBreaker(openFor time.Duration) *CircuitBreaker {
	if openFor <= 0 {
		openFor = defaultCircuitOpenDuration
	}
	return &CircuitBreaker{
		openFor:   openFor,
		threshold: defaultCircuitFailureThreshold,
		failures:  make(map[string]int),
		openTill:  make(map[string]time.Time),
	}
}

func (cb *CircuitBreaker) Allow(provider string) bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	until, ok := cb.openTill[provider]
	if !ok {
		return true
	}
	if !time.Now().Before(until) {
		delete(cb.openTill, provider)
		delete(cb.failures, provider)
		return true
	}
	return false
}

func (cb *CircuitBreaker) Trip(provider string) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.failures[provider]++
	if cb.failures[provider] >= cb.threshold {
		cb.openTill[provider] = time.Now().Add(cb.openFor)
		delete(cb.failures, provider)
	}
}

func (cb *CircuitBreaker) RecordSuccess(provider string) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	delete(cb.failures, provider)
}

func VerifyAnswer(answer string, snap OrderSnapshot, reportedStatus, reportedDelayReason string) error {
	trimmed := strings.TrimSpace(answer)
	if trimmed == "" {
		return errors.New("empty llm answer")
	}
	if reportedStatus != "" && !strings.EqualFold(strings.TrimSpace(reportedStatus), string(snap.Status)) {
		return fmt.Errorf("reported_status %q contradicts authoritative %q", reportedStatus, snap.Status)
	}
	if reportedDelayReason != "" && !strings.EqualFold(strings.TrimSpace(reportedDelayReason), string(snap.DelayReason)) {
		return fmt.Errorf("reported_delay_reason %q contradicts authoritative %q", reportedDelayReason, snap.DelayReason)
	}
	return checkProseContradictions(strings.ToLower(trimmed), snap)
}

func checkProseContradictions(lower string, snap OrderSnapshot) error {
	if snap.Status != domain.OrderStatusDelivered &&
		hasAffirmativePhrase(lower, []string{"already delivered", "already been delivered", "has been delivered", "was delivered", "is delivered"}) {
		return errors.New("answer claims order is delivered")
	}
	if snap.Status != domain.OrderStatusCancelled && hasUnnegatedTerm(lower, []string{"cancelled", "canceled"}) {
		return errors.New("answer claims order is cancelled")
	}
	if snap.Status != domain.OrderStatusPickedUp && snap.Status != domain.OrderStatusDelivered &&
		hasAffirmativePhrase(lower, []string{"already picked up", "has been picked up", "was picked up"}) {
		return errors.New("answer claims order is picked up")
	}
	if snap.PaymentStatus != domain.PaymentStatusPaid &&
		hasAffirmativePhrase(lower, []string{"already paid", "has been paid", "payment received"}) {
		return errors.New("answer claims unpaid order is paid")
	}
	if isPreReadyStatus(snap.Status) &&
		hasAffirmativePhrase(lower, []string{"is ready", "order is ready", "ready for pickup"}) {
		return errors.New("answer claims pre-ready order is ready")
	}
	return checkNumericETAConsistency(lower, snap)
}

func isPreReadyStatus(status domain.OrderStatus) bool {
	return status == domain.OrderStatusPlaced || status == domain.OrderStatusAccepted
}

func checkNumericETAConsistency(lower string, snap OrderSnapshot) error {
	if snap.ETASeconds <= 0 ||
		snap.Status == domain.OrderStatusDelivered ||
		snap.Status == domain.OrderStatusCancelled {
		return nil
	}
	authMin := max((snap.ETASeconds+59)/60, 1)
	tol := max(5, authMin/2)
	for _, m := range etaMinutesRe.FindAllStringSubmatch(lower, -1) {
		lo, err := strconv.Atoi(m[1])
		if err != nil {
			continue
		}
		hi := lo
		if m[2] != "" {
			if parsedHi, hiErr := strconv.Atoi(m[2]); hiErr == nil && parsedHi >= lo {
				hi = parsedHi
			}
		}
		if authMin < lo-tol || authMin > hi+tol {
			return fmt.Errorf("answer ETA (%d-%d min) contradicts authoritative %d min", lo, hi, authMin)
		}
	}
	return nil
}

func hasAffirmativePhrase(text string, phrases []string) bool {
	return hasUnnegatedTerm(text, phrases)
}

func hasUnnegatedTerm(text string, terms []string) bool {
	for _, term := range terms {
		start := 0
		for {
			rel := strings.Index(text[start:], term)
			if rel < 0 {
				break
			}
			pos := start + rel
			if !isPrecededByNegation(text[:pos]) {
				return true
			}
			start = pos + len(term)
		}
	}
	return false
}

func isPrecededByNegation(prefix string) bool {
	tail := strings.TrimSpace(prefix)
	negations := []string{"not", "not yet", "not been", "hasn't", "hasn't been", "haven't", "haven't been", "never", "isn't", "wasn't", "won't be", "without"}
	for _, neg := range negations {
		before, ok := strings.CutSuffix(tail, neg)
		if !ok {
			continue
		}
		if before == "" || !isWordChar(before[len(before)-1]) {
			return true
		}
	}
	return false
}

func isWordChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

func RenderDeterministicAnswer(snap OrderSnapshot) string {
	etaMin := max((snap.ETASeconds+59)/60, 1)
	switch snap.DelayReason {
	case domain.DelayReasonCancelled:
		return "Your order is CANCELLED and is no longer active."
	case domain.DelayReasonPaymentPending:
		return "Your order is currently PLACED and waiting for payment confirmation before the kitchen starts preparing it."
	case domain.DelayReasonKitchenPrepOverdue:
		return fmt.Sprintf("Your order is ACCEPTED and taking longer than expected in kitchen preparation. Estimated delivery is about %d minutes.", etaMin)
	case domain.DelayReasonOfferPending:
		return fmt.Sprintf("Your order is READY at the restaurant and a rider offer is currently pending acceptance. Estimated delivery is about %d minutes.", etaMin)
	case domain.DelayReasonRiderOfferTimeout:
		return fmt.Sprintf("Your order is READY at the restaurant. Earlier rider offers timed out, and we are actively assigning the next available rider. Estimated delivery is about %d minutes.", etaMin)
	case domain.DelayReasonNoNearbyRiders:
		return fmt.Sprintf("Your order is READY at the restaurant, and we are currently searching for a nearby available rider. Estimated delivery is about %d minutes.", etaMin)
	case domain.DelayReasonTransitDelay:
		return fmt.Sprintf("Your order is %s with an assigned rider, though transit is taking longer than expected. Estimated delivery is about %d minutes.", snap.Status, etaMin)
	case domain.DelayReasonOnTrack:
		if snap.Status == domain.OrderStatusDelivered {
			return "Your order has been DELIVERED."
		}
		return fmt.Sprintf("Your order is %s and on track. Estimated delivery is about %d minutes.", snap.Status, etaMin)
	}
	return fmt.Sprintf("Your order is currently %s. Estimated delivery is about %d minutes.", snap.Status, etaMin)
}

func supportSystemPrompt() string {
	return "You are Tomato delivery support. Use only the provided read-only tool outputs. Never invent status, ETA, or reasons. Keep answers concise (1-2 sentences)."
}
