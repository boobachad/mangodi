package dispatch

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/testutil"
)

type stubZoneLocator struct {
	riders []domain.NearbyRider
}

func (s *stubZoneLocator) GetRiderLocation(_ context.Context, _ uuid.UUID) (*domain.Coords, error) {
	return &domain.Coords{}, nil
}

func (s *stubZoneLocator) FindNearbyOnline(_ context.Context, _, _, _ float64) ([]domain.NearbyRider, error) {
	return s.riders, nil
}

func (s *stubZoneLocator) FindNearbyOnlineNoPrune(_ context.Context, _, _, _ float64) ([]domain.NearbyRider, error) {
	return s.riders, nil
}

func (s *stubZoneLocator) IsRiderOnline(_ context.Context, _ uuid.UUID) (bool, error) {
	return true, nil
}

func (s *stubZoneLocator) CountOnlineRiders(_ context.Context) (int64, error) {
	return int64(len(s.riders)), nil
}

func TestLoadRedisCooldownsLogsWarningOnError(t *testing.T) {
	t.Parallel()

	// Closed Redis client guarantees MGet returns an error deterministically.
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	_ = rdb.Close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	got := loadRedisCooldowns(t.Context(), rdb, []uuid.UUID{uuid.New()}, logger)
	assert.Empty(t, got)
	assert.Contains(t, logBuf.String(), "redis cooldown mget failed")
}

func TestComputeZoneSupplySlotsWithLoggerLogsWarningOnCapacityError(t *testing.T) {
	ctx := t.Context()
	pools, err := db.NewPools(ctx, testutil.DBURL())
	require.NoError(t, err)
	t.Cleanup(pools.Close)

	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	loc := &stubZoneLocator{
		riders: []domain.NearbyRider{
			{RiderID: uuid.New(), DistanceKM: 0.5},
			{RiderID: uuid.New(), DistanceKM: 1.0},
		},
	}

	z := zoneForCoords(domain.Coords{Lat: 12.97, Lng: 77.59})
	supply := computeZoneSupplySlotsWithLogger(cancelledCtx, pools.River, loc, map[zoneCell]int{z: 1}, logger)
	assert.Equal(t, 2, supply[z], "on capacity load error, supply must fall back to nearby rider count")
	assert.Contains(t, logBuf.String(), "load rider capacities failed; falling back to rider count")
}
