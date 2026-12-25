package domain_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/domain"
)

func TestPlanTwoOrderBatchEvaluatesAllFourSequencesAndBoundsDetour(t *testing.T) {
	o1 := uuid.New()
	o2 := uuid.New()
	// Two restaurants 150m apart; dropoffs in same north corridor.
	rider := &domain.Coords{Lat: 26.9120, Lng: 75.7873}
	p1 := domain.Coords{Lat: 26.9124, Lng: 75.7873}
	p2 := domain.Coords{Lat: 26.9137, Lng: 75.7873}
	d1 := domain.Coords{Lat: 26.9350, Lng: 75.7873}
	d2 := domain.Coords{Lat: 26.9365, Lng: 75.7873}

	plan, ok := domain.PlanTwoOrderBatch(rider, o1, p1, d1, o2, p2, d2)
	require.True(t, ok, "corridor orders within 1km pickup and tight detour should batch")
	require.Len(t, plan.Stops, 4)
	assert.Equal(t, o1, plan.Stops[0].OrderID)
	assert.Equal(t, domain.RouteStopTypePickup, plan.Stops[0].Type)
	assert.Equal(t, o2, plan.Stops[1].OrderID)
	assert.Equal(t, domain.RouteStopTypePickup, plan.Stops[1].Type)
	assert.Equal(t, o1, plan.Stops[2].OrderID)
	assert.Equal(t, domain.RouteStopTypeDropoff, plan.Stops[2].Type)
	assert.Equal(t, o2, plan.Stops[3].OrderID)
	assert.Equal(t, domain.RouteStopTypeDropoff, plan.Stops[3].Type)
	assert.Equal(t, 120, plan.DetourO1Seconds)
	assert.Equal(t, 120, plan.DetourO2Seconds)
	assert.Equal(t, 877, plan.TotalRouteSeconds)
	assert.LessOrEqual(t, plan.DetourO1Seconds, 300)
	assert.LessOrEqual(t, plan.DetourO2Seconds, 300)

	// Opposite direction dropoffs (>300s / >25% detour) must be rejected.
	d2South := domain.Coords{Lat: 26.8850, Lng: 75.7873}
	_, ok = domain.PlanTwoOrderBatch(rider, o1, p1, d1, o2, p2, d2South)
	assert.False(t, ok, "opposite-direction dropoffs exceeding detour bounds must be rejected")

	// Far pickup (>1km) must be rejected.
	p2Far := domain.Coords{Lat: 26.9250, Lng: 75.7873}
	_, ok = domain.PlanTwoOrderBatch(rider, o1, p1, d1, o2, p2Far, d2)
	assert.False(t, ok, "pickups > 1.0 km apart must be rejected")
}

func TestCalculateBatchedETAIsolatesPerOrderStops(t *testing.T) {
	o1 := uuid.New()
	o2 := uuid.New()
	rider := &domain.Coords{Lat: 26.9120, Lng: 75.7873}
	p1 := domain.Coords{Lat: 26.9124, Lng: 75.7873}
	p2 := domain.Coords{Lat: 26.9137, Lng: 75.7873}
	d1 := domain.Coords{Lat: 26.9300, Lng: 75.7873}
	d2 := domain.Coords{Lat: 26.9400, Lng: 75.7873}

	stops := []domain.RouteStop{
		{OrderID: o1, Type: domain.RouteStopTypePickup, Lat: p1.Lat, Lng: p1.Lng},
		{OrderID: o2, Type: domain.RouteStopTypePickup, Lat: p2.Lat, Lng: p2.Lng},
		{OrderID: o1, Type: domain.RouteStopTypeDropoff, Lat: d1.Lat, Lng: d1.Lng},
		{OrderID: o2, Type: domain.RouteStopTypeDropoff, Lat: d2.Lat, Lng: d2.Lng},
	}

	etaO1 := domain.CalculateBatchedETA(domain.ETAInput{
		Status:     domain.OrderStatusReady,
		HasRider:   true,
		Restaurant: p1,
		Dropoff:    d1,
		Rider:      rider,
	}, stops, o1)

	etaO2 := domain.CalculateBatchedETA(domain.ETAInput{
		Status:     domain.OrderStatusReady,
		HasRider:   true,
		Restaurant: p2,
		Dropoff:    d2,
		Rider:      rider,
	}, stops, o2)

	assert.Equal(t, 708, etaO1)
	assert.Equal(t, 968, etaO2)

	// Empty stops falls back to solo route math (588s without extra pickup handover).
	assert.Equal(t, 588, domain.CalculateBatchedETA(domain.ETAInput{
		Status:     domain.OrderStatusReady,
		HasRider:   true,
		Restaurant: p1,
		Dropoff:    d1,
		Rider:      rider,
	}, nil, o1))
}

func TestPlanTwoOrderBatchIncludesHandoverBufferParityWithBatchedETA(t *testing.T) {
	o1 := uuid.New()
	o2 := uuid.New()
	// Corridor ~4 km long so solo route > 800s and +120s handover detour is well within <= 300s and <= 25%.
	rider := &domain.Coords{Lat: 26.9120, Lng: 75.7873}
	p1 := domain.Coords{Lat: 26.9124, Lng: 75.7873}
	p2 := domain.Coords{Lat: 26.9130, Lng: 75.7873}
	d1 := domain.Coords{Lat: 26.9480, Lng: 75.7873}
	d2 := domain.Coords{Lat: 26.9500, Lng: 75.7873}

	plan, ok := domain.PlanTwoOrderBatch(rider, o1, p1, d1, o2, p2, d2)
	require.True(t, ok, "corridor orders should batch")
	require.Len(t, plan.Stops, 4)
	assert.Equal(t, o1, plan.Stops[0].OrderID)
	assert.Equal(t, domain.RouteStopTypePickup, plan.Stops[0].Type)
	assert.Equal(t, o2, plan.Stops[1].OrderID)
	assert.Equal(t, domain.RouteStopTypePickup, plan.Stops[1].Type)
	assert.Equal(t, o1, plan.Stops[2].OrderID)
	assert.Equal(t, domain.RouteStopTypeDropoff, plan.Stops[2].Type)
	assert.Equal(t, o2, plan.Stops[3].OrderID)
	assert.Equal(t, domain.RouteStopTypeDropoff, plan.Stops[3].Type)

	batchedO1 := domain.CalculateBatchedETA(domain.ETAInput{
		Status:     domain.OrderStatusReady,
		HasRider:   true,
		Restaurant: p1,
		Dropoff:    d1,
		Rider:      rider,
	}, plan.Stops, o1)
	batchedO2 := domain.CalculateBatchedETA(domain.ETAInput{
		Status:     domain.OrderStatusReady,
		HasRider:   true,
		Restaurant: p2,
		Dropoff:    d2,
		Rider:      rider,
	}, plan.Stops, o2)

	assert.Equal(t, 121, plan.DetourO1Seconds, "PlanTwoOrderBatch detour for O1 must equal golden 121s")
	assert.Equal(t, 120, plan.DetourO2Seconds, "PlanTwoOrderBatch detour for O2 must equal golden 120s")
	assert.Equal(t, 1229, plan.TotalRouteSeconds)
	assert.Equal(t, 1177, batchedO1)
	assert.Equal(t, 1229, batchedO2)
}
