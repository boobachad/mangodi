package dispatch

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/testutil"
)

type staticZoneLocator struct {
	byZone map[zoneCell][]domain.NearbyRider
}

func (l staticZoneLocator) FindNearbyOnline(_ context.Context, lat, lng, _ float64) ([]domain.NearbyRider, error) {
	return l.byZone[zoneForCoords(domain.Coords{Lat: lat, Lng: lng})], nil
}

func (l staticZoneLocator) IsRiderOnline(_ context.Context, _ uuid.UUID) (bool, error) {
	return true, nil
}

func (l staticZoneLocator) GetRiderLocation(_ context.Context, _ uuid.UUID) (*domain.Coords, error) {
	return nil, domain.ErrCodeNotFound
}

func (l staticZoneLocator) CountOnlineRiders(_ context.Context) (int64, error) {
	return 0, nil
}

func TestComputeZoneSupplySlotsBatchesSingleQuery(t *testing.T) {
	ctx := t.Context()
	dbURL := testutil.DBURL()
	testutil.AcquireDBLock(t, dbURL)

	pools, err := db.NewPools(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pools.Close)
	require.NoError(t, db.Migrate(ctx, pools, db.FindMigrationsDir()))

	r1 := uuid.New()
	r2 := uuid.New()
	r3 := uuid.New()
	for _, seed := range []struct {
		id     uuid.UUID
		capVal int
		active int
	}{
		{r1, 2, 0}, // 2 free slots
		{r2, 2, 1}, // 1 free slot (shared across overlapping zones)
		{r3, 1, 1}, // 0 free slots
	} {
		_, err = pools.API.Exec(ctx, `INSERT INTO users (id, role, name) VALUES ($1, 'rider', 'Rider')`, seed.id)
		require.NoError(t, err)
		_, err = pools.API.Exec(ctx, `INSERT INTO riders (id, capacity, active_orders) VALUES ($1, $2, $3)`, seed.id, seed.capVal, seed.active)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		cleanupCtx := context.WithoutCancel(ctx)
		for _, id := range []uuid.UUID{r1, r2, r3} {
			_, _ = pools.API.Exec(cleanupCtx, `DELETE FROM riders WHERE id = $1`, id)
			_, _ = pools.API.Exec(cleanupCtx, `DELETE FROM users WHERE id = $1`, id)
		}
	})

	z1 := zoneCell{latBucket: 2690, lngBucket: 7578}
	z2 := zoneCell{latBucket: 2691, lngBucket: 7578}
	z3 := zoneCell{latBucket: 2692, lngBucket: 7578}
	zEmpty := zoneCell{latBucket: 2700, lngBucket: 7590}

	loc := staticZoneLocator{
		byZone: map[zoneCell][]domain.NearbyRider{
			z1:     {{RiderID: r1, DistanceKM: 0.2}, {RiderID: r2, DistanceKM: 0.8}},
			z2:     {{RiderID: r2, DistanceKM: 0.3}, {RiderID: r3, DistanceKM: 0.9}},
			z3:     {{RiderID: r1, DistanceKM: 0.4}, {RiderID: r2, DistanceKM: 0.5}, {RiderID: r3, DistanceKM: 0.6}},
			zEmpty: nil,
		},
	}

	// Empty nearby set across zones must perform 0 DB acquires.
	beforeEmpty := pools.River.Stat().AcquireCount()
	emptySupply := computeZoneSupplySlots(ctx, pools.River, loc, map[zoneCell]int{zEmpty: 1})
	assert.Equal(t, int64(0), pools.River.Stat().AcquireCount()-beforeEmpty)
	assert.Equal(t, map[zoneCell]int{zEmpty: 0}, emptySupply)

	// Three overlapping zones + one empty zone must perform exactly 1 DB acquire and keep exact per-zone totals.
	demand := map[zoneCell]int{z1: 2, z2: 1, z3: 3, zEmpty: 1}
	before := pools.River.Stat().AcquireCount()
	supply := computeZoneSupplySlots(ctx, pools.River, loc, demand)
	assert.Equal(t, int64(1), pools.River.Stat().AcquireCount()-before, "computeZoneSupplySlots must batch all zones into one DB query")
	assert.Equal(t, map[zoneCell]int{
		z1:     3, // r1(2) + r2(1)
		z2:     1, // r2(1) + r3(0)
		z3:     3, // r1(2) + r2(1) + r3(0)
		zEmpty: 0,
	}, supply)
}
