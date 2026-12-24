package locations_test

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
)

func TestPruneStaleRiders_BoundaryMatchesIsOnline(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupLocationsTestEnv(t)
	ctx := t.Context()

	riderID := uuid.New()
	srvNow, err := env.redis.Time(ctx).Result()
	require.NoError(t, err)

	// Exact 60-second boundary: seen == srv_now - 60.
	// IsRiderOnline treats seen < cutoff as offline and seen == cutoff as online,
	// so PruneStaleRiders must not prune a rider at exact cutoff.
	boundaryScore := float64(srvNow.Unix() - 60)
	require.NoError(t, env.redis.GeoAdd(ctx, domain.RedisKeyRidersGeo, &redis.GeoLocation{
		Name:      riderID.String(),
		Longitude: 77.5946,
		Latitude:  12.9716,
	}).Err())
	require.NoError(t, env.redis.ZAdd(ctx, domain.RedisKeyRidersSeen, redis.Z{
		Score:  boundaryScore,
		Member: riderID.String(),
	}).Err())

	online, err := env.svc.IsRiderOnline(ctx, riderID)
	require.NoError(t, err)
	require.True(t, online, "rider at exact 60s boundary should be online")

	pruned, err := env.svc.PruneStaleRiders(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(0), pruned, "rider at exact 60s boundary must not be pruned while IsRiderOnline is true")

	onlineAfter, err := env.svc.IsRiderOnline(ctx, riderID)
	require.NoError(t, err)
	require.True(t, onlineAfter, "rider should remain online after PruneStaleRiders")
}

func TestPruneStaleRiders_ChunkedMultiBatch(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupLocationsTestEnv(t)
	ctx := t.Context()

	srvNow, err := env.redis.Time(ctx).Result()
	require.NoError(t, err)

	staleScore := float64(srvNow.Unix() - 120)
	const totalStale = 525

	pipe := env.redis.Pipeline()
	for i := range totalStale {
		id := uuid.New().String()
		pipe.GeoAdd(ctx, domain.RedisKeyRidersGeo, &redis.GeoLocation{
			Name:      id,
			Longitude: 77.5946 + float64(i%10)*0.0001,
			Latitude:  12.9716 + float64(i/10)*0.0001,
		})
		pipe.ZAdd(ctx, domain.RedisKeyRidersSeen, redis.Z{
			Score:  staleScore,
			Member: id,
		})
		pipe.HSet(ctx, domain.RedisKeyRidersClientTS, id, fmt.Sprintf("%d", srvNow.Unix()-120))
	}
	_, err = pipe.Exec(ctx)
	require.NoError(t, err)

	pruned, err := env.svc.PruneStaleRiders(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(totalStale), pruned)

	remSeen, err := env.redis.ZCard(ctx, domain.RedisKeyRidersSeen).Result()
	require.NoError(t, err)
	require.Equal(t, int64(0), remSeen)

	remGeo, err := env.redis.ZCard(ctx, domain.RedisKeyRidersGeo).Result()
	require.NoError(t, err)
	require.Equal(t, int64(0), remGeo)

	remTS, err := env.redis.HLen(ctx, domain.RedisKeyRidersClientTS).Result()
	require.NoError(t, err)
	require.Equal(t, int64(0), remTS)
}
