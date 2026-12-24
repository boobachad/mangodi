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

func TestFindNearbyOnlinePopulatesCoords(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupLocationsTestEnv(t)

	body := fmt.Sprintf(`{"lat":26.9150,"lng":75.7890,"timestamp":%d}`, time.Now().UTC().UnixMilli())
	rec := env.postLoc(t, body)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	nearby, err := env.svc.FindNearbyOnline(t.Context(), 26.9124, 75.7873, 3.0)
	require.NoError(t, err)
	require.Len(t, nearby, 1)
	require.Equal(t, env.riderID, nearby[0].RiderID)
	require.NotNil(t, nearby[0].Coords, "GeoSearchLocation must populate NearbyRider.Coords via WithCoord: true")
	assert.InDelta(t, 26.9150, nearby[0].Coords.Lat, 0.001)
	assert.InDelta(t, 75.7890, nearby[0].Coords.Lng, 0.001)

	assert.Zero(t, pprof.Lookup("goroutineleak").Count())
}
