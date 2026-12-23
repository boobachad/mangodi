package orders

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/domain"
)

type captureCtxPublisher struct {
	called      bool
	ctxErr      error
	hasDeadline bool
	remaining   time.Duration
	event       domain.TrackEvent
}

func (p *captureCtxPublisher) PublishTrackEvent(ctx context.Context, ev domain.TrackEvent) error {
	p.called = true
	p.ctxErr = ctx.Err()
	if dl, ok := ctx.Deadline(); ok {
		p.hasDeadline = true
		p.remaining = time.Until(dl)
	}
	p.event = ev
	return nil
}

func TestPublishStateEvent_DetachesCanceledRequestContext(t *testing.T) {
	pub := &captureCtxPublisher{}
	h := NewHandler(Deps{Publisher: pub})

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	orderID := uuid.New()
	h.publishStateEvent(canceledCtx, orderWithRestaurant{
		ID:       orderID,
		Status:   domain.OrderStatusReady,
		EventSeq: 2,
	}, 420, "ORDER_READY")

	require.True(t, pub.called, "post-commit publish must still run when request ctx is canceled")
	require.NoError(t, pub.ctxErr, "post-commit publish must use context.WithoutCancel")
	require.True(t, pub.hasDeadline, "post-commit publish must carry a bounded timeout")
	require.LessOrEqual(t, pub.remaining, 2*time.Second+100*time.Millisecond)
	require.Greater(t, pub.remaining, 500*time.Millisecond)
	require.Equal(t, orderID, pub.event.OrderID)
	require.Equal(t, 420, pub.event.ETASeconds)
}
