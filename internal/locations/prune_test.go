package locations_test

import (
	"context"
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/locations"
	"github.com/boobachad/mangodi/internal/testutil"
)

func TestFindNearbyOnlineNoPruneRejectsInvalidCoords(t *testing.T) {
	t.Parallel()

	svc := locations.NewService(nil, nil, nil, nil)
	invalid := [][2]float64{
		{math.NaN(), 77.6},
		{12.9, math.Inf(1)},
		{91.0, 77.6},
		{12.9, -181.0},
	}
	for _, tc := range invalid {
		got, err := svc.FindNearbyOnlineNoPrune(t.Context(), tc[0], tc[1], 5)
		var appErr *domain.AppError
		require.ErrorAs(t, err, &appErr)
		assert.Equal(t, http.StatusUnprocessableEntity, appErr.Status)
		assert.Equal(t, domain.ErrCodeValidationError, appErr.Code)
		assert.Empty(t, got)
	}
}

func TestPruneStaleRidersRemovesStaleAcrossAllKeysAndPreservesFresh(t *testing.T) {
	ctx := t.Context()
	rdb, err := db.NewRedisClient(testutil.RedisURL())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rdb.Close() })

	stale1 := uuid.New()
	stale2 := uuid.New()
	stale3 := uuid.New()
	fresh := uuid.New()
	allIDs := []string{stale1.String(), stale2.String(), stale3.String(), fresh.String()}
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = rdb.ZRem(cleanCtx, domain.RedisKeyRidersSeen, allIDs).Result()
		_, _ = rdb.ZRem(cleanCtx, domain.RedisKeyRidersGeo, allIDs).Result()
		_, _ = rdb.HDel(cleanCtx, domain.RedisKeyRidersClientTS, allIDs...).Result()
	})

	oldScore := float64(time.Now().Add(-10 * time.Minute).Unix())
	freshScore := float64(time.Now().Unix())
	require.NoError(t, rdb.ZAdd(ctx, domain.RedisKeyRidersSeen,
		redis.Z{Score: oldScore - 2, Member: stale1.String()},
		redis.Z{Score: oldScore - 1, Member: stale2.String()},
		redis.Z{Score: oldScore, Member: stale3.String()},
		redis.Z{Score: freshScore, Member: fresh.String()},
	).Err())
	require.NoError(t, rdb.GeoAdd(ctx, domain.RedisKeyRidersGeo,
		&redis.GeoLocation{Name: stale1.String(), Longitude: 77.59, Latitude: 12.97},
		&redis.GeoLocation{Name: fresh.String(), Longitude: 77.60, Latitude: 12.98},
	).Err())
	require.NoError(t, rdb.HSet(ctx, domain.RedisKeyRidersClientTS,
		stale1.String(), "1000",
		fresh.String(), "2000",
	).Err())

	svc := locations.NewService(nil, rdb, nil, nil)
	pruned, err := svc.PruneStaleRiders(ctx)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, pruned, int64(3))

	// Fresh rider must remain across all 3 Redis keys.
	_, err = rdb.ZScore(ctx, domain.RedisKeyRidersSeen, fresh.String()).Result()
	require.NoError(t, err)
	val, err := rdb.HGet(ctx, domain.RedisKeyRidersClientTS, fresh.String()).Result()
	require.NoError(t, err)
	assert.Equal(t, "2000", val)

	// Stale rider must be removed from seen, geo, and client_ts.
	_, err = rdb.ZScore(ctx, domain.RedisKeyRidersSeen, stale1.String()).Result()
	require.ErrorIs(t, err, redis.Nil)
	_, err = rdb.ZScore(ctx, domain.RedisKeyRidersGeo, stale1.String()).Result()
	require.ErrorIs(t, err, redis.Nil)
	_, err = rdb.HGet(ctx, domain.RedisKeyRidersClientTS, stale1.String()).Result()
	require.ErrorIs(t, err, redis.Nil)
}
