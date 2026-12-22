package domain

import (
	"math"
	"time"
)

const (
	defaultAvgPrepSeconds = 600
	earthRadiusKM         = 6371.0
	urbanSpeedKMH         = 20.0
	roadCircuityFactor    = 1.3
	handoverBufferSeconds = 120
	avgFirstMileSeconds   = 300
)

func HaversineKM(a, b Coords) float64 {
	lat1 := a.Lat * math.Pi / 180.0
	lat2 := b.Lat * math.Pi / 180.0
	dLat := (b.Lat - a.Lat) * math.Pi / 180.0
	dLng := (b.Lng - a.Lng) * math.Pi / 180.0

	sinDLat := math.Sin(dLat / 2.0)
	sinDLng := math.Sin(dLng / 2.0)
	h := sinDLat*sinDLat + math.Cos(lat1)*math.Cos(lat2)*sinDLng*sinDLng
	if h > 1.0 {
		h = 1.0
	}
	return 2.0 * earthRadiusKM * math.Asin(math.Sqrt(h))
}

// TravelSeconds estimates urban travel time at 20 km/h with 1.3x road circuity.
func TravelSeconds(distKM float64) int {
	if distKM <= 0 || math.IsNaN(distKM) || math.IsInf(distKM, 0) {
		return 0
	}
	return int(math.Round((distKM * roadCircuityFactor / urbanSpeedKMH) * 3600.0))
}

type ETAInput struct {
	Status               OrderStatus
	HasRider             bool
	RemainingPrepSeconds int
	Restaurant           Coords
	Dropoff              Coords
	Rider                *Coords
}

func CalculateETA(in ETAInput) int {
	prep := max(in.RemainingPrepSeconds, 0)
	lastMileFromRest := TravelSeconds(HaversineKM(in.Restaurant, in.Dropoff))

	switch in.Status {
	case OrderStatusPlaced, OrderStatusAccepted:
		return prep + avgFirstMileSeconds + handoverBufferSeconds + lastMileFromRest
	case OrderStatusReady:
		if !in.HasRider {
			return avgFirstMileSeconds + handoverBufferSeconds + lastMileFromRest
		}
		firstMile := avgFirstMileSeconds
		if in.Rider != nil {
			firstMile = TravelSeconds(HaversineKM(*in.Rider, in.Restaurant))
		}
		return max(prep, firstMile) + handoverBufferSeconds + lastMileFromRest
	case OrderStatusPickedUp:
		if in.Rider != nil {
			return TravelSeconds(HaversineKM(*in.Rider, in.Dropoff))
		}
		return lastMileFromRest
	case OrderStatusDelivered, OrderStatusCancelled:
		return 0
	}
	return 0
}

// RemainingPrepSeconds anchors kitchen prep on createdAt for PLACED/ACCEPTED orders,
// falling back to 600s when avgPrepSeconds is non-positive.
func RemainingPrepSeconds(status OrderStatus, avgPrepSeconds int, createdAt, now time.Time) int {
	if status != OrderStatusPlaced && status != OrderStatusAccepted {
		return 0
	}
	if avgPrepSeconds <= 0 {
		avgPrepSeconds = defaultAvgPrepSeconds
	}
	return max(avgPrepSeconds-int(now.Sub(createdAt).Seconds()), 0)
}
