package dispatch_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/jobs"
)

func TestDispatchOrderWorker_RotatesLeastRecentlyTriedRider(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, "customer", "Cust")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)

	// Rider 1 is closer (0m), Rider 2 is farther (~1.4km).
	rider1 := seedRider(t, env, 2, 0, 26.9124, 75.7873, true)
	rider2 := seedRider(t, env, 2, 0, 26.9250, 75.7873, true)
	orderID := seedReadyOrder(t, env, custID, restID, 26.9300, 75.7950)

	// Rider 2 expired earlier (-40s), Rider 1 expired more recently (-10s).
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at, responded_at, created_at) VALUES
		($1, $2, $3, 1, 'EXPIRED', false, clock_timestamp() - INTERVAL '40 seconds', clock_timestamp() - INTERVAL '40 seconds', clock_timestamp() - INTERVAL '70 seconds'),
		($4, $2, $5, 2, 'EXPIRED', false, clock_timestamp() - INTERVAL '10 seconds', clock_timestamp() - INTERVAL '10 seconds', clock_timestamp() - INTERVAL '40 seconds')
	`, uuid.New(), orderID, rider2, uuid.New(), rider1)
	require.NoError(t, err)

	stopRiver := startRiver(t, env)
	defer stopRiver()

	_, err = env.riverClient.Insert(context.Background(), jobs.DispatchOrderArgs{OrderID: orderID, Attempt: 3}, nil)
	require.NoError(t, err)

	var offeredRider uuid.UUID
	require.Eventually(t, func() bool {
		return env.pools.API.QueryRow(context.Background(),
			"SELECT rider_id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'",
			orderID,
		).Scan(&offeredRider) == nil
	}, 5*time.Second, 25*time.Millisecond)

	require.Equal(t, rider2, offeredRider, "must rotate to least-recently-tried rider (older MAX(expires_at)) rather than hammering closer rider1")
}
