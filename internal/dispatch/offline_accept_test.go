package dispatch_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
)

func TestAcceptOffer_OfflineRiderExpiresOfferAndReEnqueues(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupTestEnv(t)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	restID := seedRestaurant(t, env, 26.9124, 75.7873)
	riderID := seedRider(t, env, 2, 0, 26.9125, 75.7874, true)
	orderID := seedReadyOrder(t, env, custID, restID, 26.9200, 75.7900)

	offerID := uuid.New()
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, is_batched, expires_at)
		VALUES ($1, $2, $3, 1, 'PENDING', false, clock_timestamp() + INTERVAL '30 seconds')
	`, offerID, orderID, riderID)
	require.NoError(t, err)

	// Mark rider offline (>60s stale in riders:seen).
	staleScore := float64(time.Now().Unix() - 120)
	require.NoError(t, env.redis.ZAdd(context.Background(), domain.RedisKeyRidersSeen, redis.Z{
		Score:  staleScore,
		Member: riderID.String(),
	}).Err())

	tok, err := env.authSvc.IssueToken(riderID, domain.RoleRider, time.Hour)
	require.NoError(t, err)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost,
		"/api/riders/"+riderID.String()+"/offers/"+offerID.String()+"/accept", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	env.srv.Router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "OFFER_EXPIRED")

	var offerStatus string
	require.NoError(t, env.pools.API.QueryRow(context.Background(),
		"SELECT status FROM dispatch_offers WHERE id = $1", offerID).Scan(&offerStatus))
	require.Equal(t, string(domain.OfferStatusExpired), offerStatus)

	var assignedRider *uuid.UUID
	var eventSeq int
	require.NoError(t, env.pools.API.QueryRow(context.Background(),
		"SELECT rider_id, event_seq FROM orders WHERE id = $1", orderID).Scan(&assignedRider, &eventSeq))
	require.Nil(t, assignedRider)
	require.Equal(t, 3, eventSeq)

	var reEnqueuedCount int
	require.NoError(t, env.pools.API.QueryRow(context.Background(),
		"SELECT COUNT(*) FROM river_job WHERE kind = 'dispatch_order' AND args->>'order_id' = $1 AND (args->>'attempt')::int = 2",
		orderID.String(),
	).Scan(&reEnqueuedCount))
	require.Equal(t, 1, reEnqueuedCount, "offline-at-accept must re-enqueue DispatchOrderArgs with Attempt+1")

	cooldownExists, err := env.redis.Exists(context.Background(), domain.RiderCooldownKey(riderID)).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), cooldownExists, "offline-at-accept expiry must set rider cooldown in Redis")
}
