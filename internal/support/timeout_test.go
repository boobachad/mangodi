package support

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/telemetry"
)

type blockingConverseAPI struct {
	calls int
}

func (b *blockingConverseAPI) Converse(ctx context.Context, _ *bedrockruntime.ConverseInput, _ ...func(*bedrockruntime.Options)) (*bedrockruntime.ConverseOutput, error) {
	b.calls++
	<-ctx.Done()
	return nil, ctx.Err()
}

type blockingChatClient struct {
	name  string
	calls int
}

func (b *blockingChatClient) Name() string { return b.name }

func (b *blockingChatClient) Ask(ctx context.Context, _ string, _ *ToolBundle) (LLMResult, error) {
	b.calls++
	<-ctx.Done()
	return LLMResult{}, ctx.Err()
}

func TestSupport_Shared12sLLMTimeoutBudgetCapsChain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := telemetry.NewLogger(io.Discard)
		metrics := telemetry.NewMetrics()

		bedrockAPI := &blockingConverseAPI{}
		bedrockClient := NewBedrockClientWithAPI(bedrockAPI, "primary-model", logger)
		secondProvider := &blockingChatClient{name: ProviderGroq}

		h := NewHandler(nil, nil, nil, []ChatClient{bedrockClient, secondProvider}, metrics, logger)
		snap := OrderSnapshot{
			OrderID:       uuid.New(),
			Status:        domain.OrderStatusReady,
			PaymentStatus: domain.PaymentStatusPaid,
			DelayReason:   domain.DelayReasonNoNearbyRiders,
			ETASeconds:    600,
		}

		start := time.Now()
		answer, provider := h.generateGroundedAnswer(context.Background(), "Where is my order?", snap)
		elapsed := time.Since(start)

		require.Equal(t, 12*time.Second, elapsed,
			"shared LLM chain timeout budget must cap bedrock+groq at exact 12s (got %v)", elapsed)
		assert.Equal(t, 1, bedrockAPI.calls, "primary bedrock provider must be invoked exactly once")
		assert.Equal(t, ProviderDeterministic, provider)
		assert.Contains(t, answer, "READY")
		assert.Equal(t, 1, secondProvider.calls, "second provider should run within remaining 12s chain budget and stay bounded")
		assert.Equal(t, int64(1), metrics.SupportFallbackCount.Load())
	})
}
