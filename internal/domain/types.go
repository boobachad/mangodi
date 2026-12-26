package domain

import "math"

type Role string

const (
	RoleCustomer   Role = "customer"
	RoleRestaurant Role = "restaurant"
	RoleRider      Role = "rider"
	RoleAdmin      Role = "admin"
)

func (r Role) Valid() bool {
	switch r {
	case RoleCustomer, RoleRestaurant, RoleRider, RoleAdmin:
		return true
	}
	return false
}

type OrderStatus string

const (
	OrderStatusPlaced    OrderStatus = "PLACED"
	OrderStatusAccepted  OrderStatus = "ACCEPTED"
	OrderStatusReady     OrderStatus = "READY"
	OrderStatusPickedUp  OrderStatus = "PICKED_UP"
	OrderStatusDelivered OrderStatus = "DELIVERED"
	OrderStatusCancelled OrderStatus = "CANCELLED"
)

func (s OrderStatus) Valid() bool {
	switch s {
	case OrderStatusPlaced,
		OrderStatusAccepted,
		OrderStatusReady,
		OrderStatusPickedUp,
		OrderStatusDelivered,
		OrderStatusCancelled:
		return true
	}
	return false
}

func (s OrderStatus) IsTerminal() bool {
	return s == OrderStatusDelivered || s == OrderStatusCancelled
}

type Coords struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

func ValidCoords(lat, lng float64) bool {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lng) || math.IsInf(lng, 0) {
		return false
	}
	return lat >= -90 && lat <= 90 && lng >= -180 && lng <= 180
}

type PaymentStatus string

const (
	PaymentStatusPending        PaymentStatus = "PENDING"
	PaymentStatusPaid           PaymentStatus = "PAID"
	PaymentStatusFailed         PaymentStatus = "FAILED"
	PaymentStatusRefundRequired PaymentStatus = "REFUND_REQUIRED"
)

func (p PaymentStatus) Valid() bool {
	switch p {
	case PaymentStatusPending, PaymentStatusPaid, PaymentStatusFailed, PaymentStatusRefundRequired:
		return true
	}
	return false
}

type OfferStatus string

const (
	OfferStatusPending  OfferStatus = "PENDING"
	OfferStatusAccepted OfferStatus = "ACCEPTED"
	OfferStatusExpired  OfferStatus = "EXPIRED"
	OfferStatusRejected OfferStatus = "REJECTED"
)

func (o OfferStatus) Valid() bool {
	switch o {
	case OfferStatusPending, OfferStatusAccepted, OfferStatusExpired, OfferStatusRejected:
		return true
	}
	return false
}

type DelayReason string

const (
	DelayReasonOnTrack            DelayReason = "ON_TRACK"
	DelayReasonPaymentPending     DelayReason = "PAYMENT_PENDING"
	DelayReasonKitchenPrepOverdue DelayReason = "KITCHEN_PREP_OVERDUE"
	DelayReasonNoNearbyRiders     DelayReason = "NO_NEARBY_RIDERS"
	DelayReasonOfferPending       DelayReason = "OFFER_PENDING"
	DelayReasonRiderOfferTimeout  DelayReason = "RIDER_OFFER_TIMEOUT"
	DelayReasonTransitDelay       DelayReason = "TRANSIT_DELAY"
	DelayReasonCancelled          DelayReason = "CANCELLED"
)

type TrackEventKind string

const (
	TrackEventKindSnapshot     TrackEventKind = "snapshot"
	TrackEventKindStateEvent   TrackEventKind = "state_event"
	TrackEventKindLocationTick TrackEventKind = "location_tick"
)
