package eval

import (
	"bytes"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
)

func TestCompensateSeededActorsLogsErrors(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	pools, err := db.NewPools(t.Context(), testutil.DBURL())
	require.NoError(t, err)
	pools.Close()

	var logBuf bytes.Buffer
	logger := telemetry.NewLogger(&logBuf)
	h := NewHandler(pools.API, nil, nil, telemetry.NewMetrics(), logger)

	out := &SeedActorsOutput{}
	out.Body.Riders = []SeededRider{{ID: uuid.New()}}
	out.Body.Restaurants = []SeededActor{{ID: uuid.New()}}
	out.Body.Customers = []SeededActor{{ID: uuid.New()}}

	require.NotPanics(t, func() {
		h.compensateSeededActors(t.Context(), out)
	})
	assert.Contains(t, logBuf.String(), "eval actor compensation failed")
	assert.Contains(t, logBuf.String(), "begin eval compensation tx")
	assert.Contains(t, logBuf.String(), "closed pool")

	// Nil logger must not panic either.
	hNil := NewHandler(pools.API, nil, nil, telemetry.NewMetrics(), nil)
	require.NotPanics(t, func() {
		hNil.compensateSeededActors(t.Context(), out)
	})
}
