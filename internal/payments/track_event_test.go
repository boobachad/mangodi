package payments

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"

	"github.com/boobachad/mangodi/internal/domain"
)

type spyLocator struct {
	calls int
	loc   *domain.Coords
}

func (s *spyLocator) GetRiderLocation(_ context.Context, _ uuid.UUID) (*domain.Coords, error) {
	s.calls++
	return s.loc, nil
}

func (s *spyLocator) FindNearbyOnline(_ context.Context, _, _, _ float64) ([]domain.NearbyRider, error) {
	return nil, nil
}

func (s *spyLocator) IsRiderOnline(_ context.Context, _ uuid.UUID) (bool, error) {
	return true, nil
}

func (s *spyLocator) CountOnlineRiders(_ context.Context) (int64, error) {
	return 1, nil
}

func TestBuildTrackEventUsesInjectedClockAndLocatorPostCommit(t *testing.T) {
	t.Parallel()

	fixedNow := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	riderID := uuid.New()
	loc := &spyLocator{loc: &domain.Coords{Lat: 12.97, Lng: 77.59}}

	h := &Handler{
		deps: Deps{
			RiderLocator: loc,
			Now:          func() time.Time { return fixedNow },
		},
	}

	ev := h.buildTrackEvent(t.Context(), pendingTrackEvent{
		orderID:    uuid.New(),
		seq:        3,
		status:     domain.OrderStatusReady,
		eventType:  "PAYMENT_SUCCEEDED",
		riderID:    &riderID,
		restCoords: domain.Coords{Lat: 12.97, Lng: 77.59},
		dropoff:    domain.Coords{Lat: 12.98, Lng: 77.60},
		avgPrep:    10,
		createdAt:  fixedNow.Add(-2 * time.Minute),
	})

	assert.Equal(t, 1, loc.calls)
	assert.Equal(t, fixedNow, ev.OccurredAt)
	assert.NotNil(t, ev.RiderLocation)
	assert.InDelta(t, 12.97, ev.RiderLocation.Lat, 1e-6)
}
