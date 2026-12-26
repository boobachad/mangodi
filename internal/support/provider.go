package support

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/boobachad/mangodi/internal/domain"
)

const (
	ProviderDeterministic      = "deterministic"
	defaultCircuitOpenDuration = 60 * time.Second
	llmRequestTimeout          = 8 * time.Second
)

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
	mu       sync.Mutex
	openFor  time.Duration
	openTill map[string]time.Time
}

func NewCircuitBreaker(openFor time.Duration) *CircuitBreaker {
	if openFor <= 0 {
		openFor = defaultCircuitOpenDuration
	}
	return &CircuitBreaker{
		openFor:  openFor,
		openTill: make(map[string]time.Time),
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
		return true
	}
	return false
}

func (cb *CircuitBreaker) Trip(provider string) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.openTill[provider] = time.Now().Add(cb.openFor)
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
	lower := strings.ToLower(trimmed)
	if snap.Status != domain.OrderStatusDelivered && strings.Contains(lower, "delivered") {
		return errors.New("answer claims order is delivered")
	}
	if snap.Status != domain.OrderStatusCancelled && (strings.Contains(lower, "cancelled") || strings.Contains(lower, "canceled")) {
		return errors.New("answer claims order is cancelled")
	}
	return nil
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
