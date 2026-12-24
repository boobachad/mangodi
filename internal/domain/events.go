package domain

import (
	"context"
	"time"

	"github.com/google/uuid"
)

const (
	RedisKeyRidersGeo            = "riders:geo"
	RedisKeyRidersSeen           = "riders:seen"
	RedisKeyRidersClientTS       = "riders:client_ts"
	RedisChannelOrderTrackPrefix = "order:track:"
)

func OrderTrackChannel(orderID uuid.UUID) string {
	return RedisChannelOrderTrackPrefix + orderID.String()
}

type TrackEvent struct {
	Kind          TrackEventKind `json:"kind"`
	OrderSeq      int            `json:"order_seq"`
	OrderID       uuid.UUID      `json:"order_id"`
	Status        OrderStatus    `json:"status"`
	RiderLocation *Coords        `json:"rider_location,omitempty"`
	ETASeconds    int            `json:"eta_seconds"`
	EventType     string         `json:"event_type,omitempty"`
	OccurredAt    time.Time      `json:"occurred_at"`
}

type NearbyRider struct {
	RiderID    uuid.UUID
	DistanceKM float64
	Coords     *Coords
}

type RiderLocator interface {
	FindNearbyOnline(ctx context.Context, lat, lng, radiusKM float64) ([]NearbyRider, error)
	GetRiderLocation(ctx context.Context, riderID uuid.UUID) (*Coords, error)
	IsRiderOnline(ctx context.Context, riderID uuid.UUID) (bool, error)
	CountOnlineRiders(ctx context.Context) (int64, error)
}

type EventPublisher interface {
	PublishTrackEvent(ctx context.Context, ev TrackEvent) error
}
