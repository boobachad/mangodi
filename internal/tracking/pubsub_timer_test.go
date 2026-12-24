package tracking

import (
	"bytes"
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2/sse"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/testutil"
)

func TestRedisSubscriptionCloseIsIdempotentAndLeakFree(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t)
	})

	ctx := t.Context()
	rdb, err := db.NewRedisClient(testutil.RedisURL())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rdb.Close() })

	subber := NewRedisSubscriber(rdb)
	sub, err := subber.Subscribe(ctx, "order:track:"+uuid.NewString())
	require.NoError(t, err)

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			errs <- sub.Close()
		})
	}
	wg.Wait()
	close(errs)
	for closeErr := range errs {
		require.NoError(t, closeErr)
	}

	// Channel must be closed after Close returns.
	_, ok := <-sub.Channel()
	assert.False(t, ok)
}

func TestStaleLocationTimerReusesUnderlyingTimer(t *testing.T) {
	t.Parallel()

	var stale staleLocationTimer
	defer stale.disarm()

	stale.arm(time.Hour)
	first := stale.timer
	require.NotNil(t, first)
	require.NotNil(t, stale.ch)

	stale.arm(2 * time.Hour)
	assert.Same(t, first, stale.timer, "re-arming must reuse existing timer rather than allocating a new one")
	assert.NotNil(t, stale.ch)

	stale.disarm()
	assert.Nil(t, stale.ch)
	assert.Same(t, first, stale.timer)
}

func TestWithShutdownCancelCancelsOnShutdown(t *testing.T) {
	t.Parallel()

	reqCtx := t.Context()
	shutdownCtx, cancelShutdown := context.WithCancel(t.Context())

	derived, stop := withShutdownCancel(reqCtx, shutdownCtx)
	defer stop()

	require.NoError(t, derived.Err())
	cancelShutdown()

	select {
	case <-derived.Done():
	case <-time.After(time.Second):
		t.Fatal("derived context did not cancel when shutdownCtx was cancelled")
	}
}

func TestHandlePubSubMessageLogsMalformedJSON(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	h := &Handler{deps: Deps{Logger: logger}}

	state := streamState{
		snap: OrderSnapshot{ID: uuid.New(), Status: domain.OrderStatusReady},
	}
	var stale staleLocationTimer
	defer stale.disarm()

	keepAlive := h.handlePubSubMessage("{not-json", &state, &stale, func(sse.Message) error {
		t.Fatal("malformed payload must not emit an SSE frame")
		return nil
	})
	assert.True(t, keepAlive)
	assert.Contains(t, logBuf.String(), "dropping malformed pubsub track event")
}
