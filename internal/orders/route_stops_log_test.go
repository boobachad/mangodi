package orders

import (
	"bytes"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
)

func TestBuildOrderDetail_LogsLoadRiderRouteStopsError(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	pools, err := db.NewPools(t.Context(), testutil.DBURL())
	require.NoError(t, err)
	pools.Close()

	var logBuf bytes.Buffer
	logger := telemetry.NewLogger(&logBuf)
	h := NewHandler(Deps{
		Pool:   pools.API,
		Logger: logger,
	})

	orderID := uuid.New()
	riderID := uuid.New()
	detail := h.buildOrderDetail(t.Context(), orderWithRestaurant{
		ID:             orderID,
		CustomerID:     uuid.New(),
		RestaurantID:   uuid.New(),
		RiderID:        &riderID,
		Status:         domain.OrderStatusReady,
		PaymentStatus:  domain.PaymentStatusPaid,
		TotalScaled:    10000,
		Dropoff:        domain.Coords{Lat: 26.9350, Lng: 75.7873},
		RestCoords:     domain.Coords{Lat: 26.9124, Lng: 75.7873},
		AvgPrepSeconds: 600,
		CreatedAt:      time.Now().UTC(),
	})

	assert.Equal(t, orderID, detail.ID)
	assert.Contains(t, logBuf.String(), "failed to load rider route stops")
	assert.Contains(t, logBuf.String(), orderID.String())
	assert.Contains(t, logBuf.String(), riderID.String())
	assert.Contains(t, logBuf.String(), "closed pool")
}
