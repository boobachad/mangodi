package locations_test

import (
	"fmt"
	"net/http"
	"runtime/pprof"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestUpdateLocationRejectsFutureTimestamp(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupLocationsTestEnv(t)

	future := time.Now().UTC().Add(120 * time.Second)
	futurePayloads := []string{
		fmt.Sprintf(`{"lat":12.9716,"lng":77.5946,"timestamp":%d}`, future.Unix()),
		fmt.Sprintf(`{"lat":12.9716,"lng":77.5946,"timestamp":%d}`, future.UnixMilli()),
		fmt.Sprintf(`{"lat":12.9716,"lng":77.5946,"timestamp":%q}`, future.Format(time.RFC3339)),
	}
	for _, body := range futurePayloads {
		rec := env.postLoc(t, body)
		require.Equal(t, http.StatusUnprocessableEntity, rec.Code, "future timestamp %s must return 422: %s", body, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "VALIDATION_ERROR")
	}

	// A valid current ping must succeed and persist coordinates in Redis (watermark not poisoned).
	validBody := fmt.Sprintf(`{"lat":12.9750,"lng":77.6010,"timestamp":%d}`, time.Now().UTC().UnixMilli())
	rec := env.postLoc(t, validBody)
	require.Equal(t, http.StatusOK, rec.Code, "valid ping after rejected future ping must succeed: %s", rec.Body.String())
	assert.Contains(t, rec.Body.String(), `"accepted":true`)

	coords, err := env.svc.GetRiderLocation(t.Context(), env.riderID)
	require.NoError(t, err)
	require.NotNil(t, coords)
	assert.InDelta(t, 12.9750, coords.Lat, 0.001)
	assert.InDelta(t, 77.6010, coords.Lng, 0.001)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
