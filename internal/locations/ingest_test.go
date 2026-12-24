package locations_test

import (
	"net/http"
	"runtime/pprof"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
)

func TestUpdateLocationRejectsPolarLatitudeWith422(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupLocationsTestEnv(t)

	// Polar latitudes beyond Redis Web Mercator limit (±85.05112878) must return 422, not 503.
	for _, body := range []string{
		`{"lat":89.0,"lng":77.2}`,
		`{"lat":-86.0,"lng":77.2}`,
		`{"lat":85.05112879,"lng":77.2}`,
	} {
		rec := env.postLoc(t, body)
		assert.Equal(t, http.StatusUnprocessableEntity, rec.Code, "polar lat %s must return 422: %s", body, rec.Body.String())
		assertLocErrCode(t, rec.Body.Bytes(), domain.ErrCodeValidationError)
	}

	riderKey := env.riderID.String()
	_, seenErr := env.redis.ZScore(t.Context(), domain.RedisKeyRidersSeen, riderKey).Result()
	require.ErrorIs(t, seenErr, redis.Nil)
	_, geoErr := env.redis.ZScore(t.Context(), domain.RedisKeyRidersGeo, riderKey).Result()
	require.ErrorIs(t, geoErr, redis.Nil)
	exists, tsErr := env.redis.HExists(t.Context(), domain.RedisKeyRidersClientTS, riderKey).Result()
	require.NoError(t, tsErr)
	assert.False(t, exists)

	accepted, err := env.svc.IngestLocation(t.Context(), env.riderID, domain.Coords{Lat: 89.0, Lng: 77.2}, false, 0)
	require.ErrorIs(t, err, domain.ErrCodeValidationError)
	assert.False(t, accepted)

	for _, body := range []string{
		`{"lat":85.05112878,"lng":77.2}`,
		`{"lat":-85.05112878,"lng":77.2}`,
	} {
		rec := env.postLoc(t, body)
		assert.Equal(t, http.StatusOK, rec.Code, "boundary valid lat %s must succeed: %s", body, rec.Body.String())
	}
	loc, locErr := env.svc.GetRiderLocation(t.Context(), env.riderID)
	require.NoError(t, locErr)
	require.NotNil(t, loc)
	assert.InDelta(t, -85.05112878, loc.Lat, 1e-4)
	_, seenErr = env.redis.ZScore(t.Context(), domain.RedisKeyRidersSeen, riderKey).Result()
	require.NoError(t, seenErr)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
