package dispatch

import (
	"bytes"
	"context"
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

func TestSetRiderCooldown_SucceedsWithCanceledParentContext(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	rdb, err := db.NewRedisClient(testutil.RedisURL())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rdb.Close() })

	riderID := uuid.New()
	key := domain.RiderCooldownKey(riderID)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), key).Err() })

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	logger := telemetry.NewLogger(&bytes.Buffer{})
	setRiderCooldown(canceledCtx, rdb, riderID, logger)

	val, err := rdb.Get(t.Context(), key).Result()
	require.NoError(t, err)
	assert.Equal(t, "1", val)

	ttl, err := rdb.TTL(t.Context(), key).Result()
	require.NoError(t, err)
	assert.Greater(t, ttl, 50*time.Second)
	assert.LessOrEqual(t, ttl, 60*time.Second)
}
