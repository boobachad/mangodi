package support

import (
	"fmt"
	"time"

	"github.com/boobachad/mangodi/internal/domain"
)

const (
	defaultAvgPrepSeconds   = 600
	expectedPickupWindowSec = 420
	transitDelayBufferSec   = 300
	minExpectedTransitSec   = 600
)

type DelayInput struct {
	Status                 domain.OrderStatus
	PaymentStatus          domain.PaymentStatus
	HasRider               bool
	OfferCount             int
	ExpiredOfferCount      int
	PendingOfferCount      int
	AvgPrepSeconds         int
	ExpectedTransitSeconds int
	CreatedAt              time.Time
	PaidAt                 *time.Time
	ReadyAt                *time.Time
	AssignedAt             *time.Time
	PickedUpAt             *time.Time
	PromisedDeliveryAt     *time.Time
	Now                    time.Time
}

func ClassifyDelayReason(in DelayInput) domain.DelayReason {
	now := in.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}

	switch in.Status {
	case domain.OrderStatusCancelled:
		return domain.DelayReasonCancelled
	case domain.OrderStatusPlaced:
		if in.PaymentStatus != domain.PaymentStatusPaid {
			return domain.DelayReasonPaymentPending
		}
	case domain.OrderStatusAccepted:
		if isKitchenOverdue(in, now) {
			return domain.DelayReasonKitchenPrepOverdue
		}
	case domain.OrderStatusReady:
		return classifyReadyDelay(in, now)
	case domain.OrderStatusPickedUp:
		if in.HasRider && isTransitDelayed(in, now) {
			return domain.DelayReasonTransitDelay
		}
	case domain.OrderStatusDelivered:
		return domain.DelayReasonOnTrack
	}
	return domain.DelayReasonOnTrack
}

func classifyReadyDelay(in DelayInput, now time.Time) domain.DelayReason {
	if !in.HasRider {
		if in.ExpiredOfferCount >= 1 {
			return domain.DelayReasonRiderOfferTimeout
		}
		if in.PendingOfferCount >= 1 {
			return domain.DelayReasonOfferPending
		}
		if in.OfferCount == 0 {
			return domain.DelayReasonNoNearbyRiders
		}
		return domain.DelayReasonOnTrack
	}
	if isTransitDelayed(in, now) {
		return domain.DelayReasonTransitDelay
	}
	return domain.DelayReasonOnTrack
}

func isKitchenOverdue(in DelayInput, now time.Time) bool {
	prepWindow := in.AvgPrepSeconds
	if prepWindow <= 0 {
		prepWindow = defaultAvgPrepSeconds
	}
	start := in.CreatedAt
	if in.PaidAt != nil {
		start = *in.PaidAt
	}
	if start.IsZero() {
		return false
	}
	return now.Sub(start) > time.Duration(prepWindow)*time.Second
}

func isTransitDelayed(in DelayInput, now time.Time) bool {
	if in.Status == domain.OrderStatusReady {
		if in.AssignedAt == nil {
			return false
		}
		return now.Sub(*in.AssignedAt) > expectedPickupWindowSec*time.Second
	}
	if in.PromisedDeliveryAt != nil {
		return now.After(in.PromisedDeliveryAt.Add(transitDelayBufferSec * time.Second))
	}
	if in.PickedUpAt == nil {
		return false
	}
	expected := max(in.ExpectedTransitSeconds+transitDelayBufferSec, minExpectedTransitSec)
	return now.Sub(*in.PickedUpAt) > time.Duration(expected)*time.Second
}

func BuildEvidence(snap OrderSnapshot) []string {
	ev := make([]string, 0, 6)
	ev = append(ev,
		fmt.Sprintf("status=%s", snap.Status),
		fmt.Sprintf("payment_status=%s", snap.PaymentStatus),
		fmt.Sprintf("delay_reason=%s", snap.DelayReason),
		fmt.Sprintf("eta_seconds=%d", snap.ETASeconds),
	)
	if snap.HasRider {
		ev = append(ev, "rider_assigned=true")
		if snap.RiderLocationStale {
			ev = append(ev, "rider_location_stale=true")
		}
	} else {
		ev = append(ev, fmt.Sprintf("dispatch_offers_total=%d,expired=%d,pending=%d", snap.OfferCount, snap.ExpiredOfferCount, snap.PendingOfferCount))
	}
	return ev
}
