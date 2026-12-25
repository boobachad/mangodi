package domain

import (
	"math"
	"time"

	"github.com/google/uuid"
)

const (
	defaultAvgPrepSeconds  = 600
	earthRadiusKM          = 6371.0
	urbanSpeedKMH          = 20.0
	roadCircuityFactor     = 1.3
	handoverBufferSeconds  = 120
	avgFirstMileSeconds    = 300
	BatchMaxPickupDistKM   = 1.0
	BatchMaxDetourSeconds  = 300
	BatchMaxDetourFraction = 0.25

	RouteStopTypePickup  = "PICKUP"
	RouteStopTypeDropoff = "DROPOFF"
)

type RouteStop struct {
	OrderID uuid.UUID `json:"order_id"`
	Type    string    `json:"type"`
	Lat     float64   `json:"lat"`
	Lng     float64   `json:"lng"`
}

type BatchRoutePlan struct {
	Stops             []RouteStop
	DetourO1Seconds   int
	DetourO2Seconds   int
	TotalRouteSeconds int
}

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

// TravelSeconds computes deterministic travel time in seconds at 20 km/h with 1.3x road circuity.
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

// PlanTwoOrderBatch evaluates all 4 feasible 2-order sequences (P1->P2->D1->D2, P1->P2->D2->D1,
// P2->P1->D1->D2, P2->P1->D2->D1), bounding detour (<= 300s and <= 25%) on BOTH O1 and O2.
func PlanTwoOrderBatch(
	riderLoc *Coords,
	o1ID uuid.UUID, p1, d1 Coords,
	o2ID uuid.UUID, p2, d2 Coords,
) (BatchRoutePlan, bool) {
	if HaversineKM(p1, p2) > BatchMaxPickupDistKM {
		return BatchRoutePlan{}, false
	}

	sP1 := RouteStop{OrderID: o1ID, Type: RouteStopTypePickup, Lat: p1.Lat, Lng: p1.Lng}
	sD1 := RouteStop{OrderID: o1ID, Type: RouteStopTypeDropoff, Lat: d1.Lat, Lng: d1.Lng}
	sP2 := RouteStop{OrderID: o2ID, Type: RouteStopTypePickup, Lat: p2.Lat, Lng: p2.Lng}
	sD2 := RouteStop{OrderID: o2ID, Type: RouteStopTypeDropoff, Lat: d2.Lat, Lng: d2.Lng}

	solo1 := soloRouteSeconds(riderLoc, p1, d1)
	solo2 := soloRouteSeconds(riderLoc, p2, d2)

	sequences := [][]RouteStop{
		{sP1, sP2, sD1, sD2},
		{sP1, sP2, sD2, sD1},
		{sP2, sP1, sD1, sD2},
		{sP2, sP1, sD2, sD1},
	}

	var best BatchRoutePlan
	found := false
	for _, seq := range sequences {
		eta1, eta2, total := simulateSequence(riderLoc, seq, o1ID, o2ID)
		detour1 := max(eta1-solo1, 0)
		detour2 := max(eta2-solo2, 0)
		if !withinDetourBounds(detour1, solo1) || !withinDetourBounds(detour2, solo2) {
			continue
		}
		cand := BatchRoutePlan{
			Stops:             seq,
			DetourO1Seconds:   detour1,
			DetourO2Seconds:   detour2,
			TotalRouteSeconds: total,
		}
		if !found || isBetterPlan(cand, best) {
			best = cand
			found = true
		}
	}
	return best, found
}

// CalculateBatchedETA computes privacy-isolated ETA for targetOrderID along stops.
// Returns solo CalculateETA when stops are empty, order is terminal, or target dropoff is absent.
func CalculateBatchedETA(in ETAInput, stops []RouteStop, targetOrderID uuid.UUID) int {
	if in.Status == OrderStatusDelivered || in.Status == OrderStatusCancelled {
		return 0
	}
	if len(stops) == 0 || !in.HasRider || (in.Status != OrderStatusReady && in.Status != OrderStatusPickedUp) {
		return CalculateETA(in)
	}

	cur := in.Restaurant
	if in.Rider != nil {
		cur = *in.Rider
	}

	elapsed := 0
	for _, stop := range stops {
		dst := Coords{Lat: stop.Lat, Lng: stop.Lng}
		elapsed += TravelSeconds(HaversineKM(cur, dst))
		if stop.Type == RouteStopTypePickup {
			elapsed += handoverBufferSeconds
		}
		cur = dst
		if stop.Type == RouteStopTypeDropoff && stop.OrderID == targetOrderID {
			return elapsed
		}
	}
	return CalculateETA(in)
}

func soloRouteSeconds(riderLoc *Coords, pickup, dropoff Coords) int {
	firstMile := 0
	if riderLoc != nil {
		firstMile = TravelSeconds(HaversineKM(*riderLoc, pickup))
	}
	return firstMile + handoverBufferSeconds + TravelSeconds(HaversineKM(pickup, dropoff))
}

func simulateSequence(riderLoc *Coords, stops []RouteStop, o1ID, o2ID uuid.UUID) (int, int, int) {
	cur := Coords{Lat: stops[0].Lat, Lng: stops[0].Lng}
	if riderLoc != nil {
		cur = *riderLoc
	}
	var eta1, eta2, elapsed int
	for _, stop := range stops {
		dst := Coords{Lat: stop.Lat, Lng: stop.Lng}
		elapsed += TravelSeconds(HaversineKM(cur, dst))
		if stop.Type == RouteStopTypePickup {
			elapsed += handoverBufferSeconds
		}
		cur = dst
		if stop.Type == RouteStopTypeDropoff {
			if stop.OrderID == o1ID {
				eta1 = elapsed
			}
			if stop.OrderID == o2ID {
				eta2 = elapsed
			}
		}
	}
	return eta1, eta2, elapsed
}

func withinDetourBounds(detourSec, soloSec int) bool {
	if detourSec > BatchMaxDetourSeconds {
		return false
	}
	return float64(detourSec) <= BatchMaxDetourFraction*float64(max(soloSec, 1))
}

func isBetterPlan(a, b BatchRoutePlan) bool {
	sumA := a.DetourO1Seconds + a.DetourO2Seconds
	sumB := b.DetourO1Seconds + b.DetourO2Seconds
	if sumA != sumB {
		return sumA < sumB
	}
	return a.TotalRouteSeconds < b.TotalRouteSeconds
}

// RemainingPrepSeconds returns remaining kitchen prep seconds anchored on createdAt
// for PLACED/ACCEPTED orders, clamping non-positive avgPrepSeconds to defaultAvgPrepSeconds (600s).
func RemainingPrepSeconds(status OrderStatus, avgPrepSeconds int, createdAt, now time.Time) int {
	if status != OrderStatusPlaced && status != OrderStatusAccepted {
		return 0
	}
	if avgPrepSeconds <= 0 {
		avgPrepSeconds = defaultAvgPrepSeconds
	}
	return max(avgPrepSeconds-int(now.Sub(createdAt).Seconds()), 0)
}
