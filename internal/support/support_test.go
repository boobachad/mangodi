package support_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/document"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/support"
	"github.com/boobachad/mangodi/internal/telemetry"
)

func TestSupport_PreLLMIDORAndMissingOrderZeroLLMCalls(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupDBEnv(t)

	logger := telemetry.NewLogger(io.Discard)
	llm := &countingClient{name: "mock-llm"}

	srv := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: env.authSvc, Metrics: env.metrics})
	h := support.NewHandler(env.pools.API, env.authSvc, stubLocator{}, []support.ChatClient{llm}, env.metrics, logger)
	h.Register(srv.API)

	custA := seedUser(t, env, domain.RoleCustomer, "Alice")
	custB := seedUser(t, env, domain.RoleCustomer, "Bob")
	restID := seedRestaurant(t, env)

	orderID := uuid.New()
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq)
		VALUES ($1, $2, $3, 'PLACED', 'PENDING', 15000, '[]'::jsonb, 26.9200, 75.7900, 1)
	`, orderID, custA, restID)
	require.NoError(t, err)

	tokB, err := env.authSvc.IssueToken(custB, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	// Missing order -> 404 with 0 LLM calls.
	bodyMissing := `{"order_id":"` + uuid.NewString() + `","question":"Where is my food?"}`
	req1 := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/support/ask", bytes.NewBufferString(bodyMissing))
	req1.Header.Set("Authorization", "Bearer "+tokB)
	req1.Header.Set("Content-Type", "application/json")
	rec1 := httptest.NewRecorder()
	srv.Router.ServeHTTP(rec1, req1)
	require.Equal(t, http.StatusNotFound, rec1.Code)
	require.Equal(t, int64(0), llm.calls.Load(), "404 must short-circuit with 0 LLM calls")

	// IDOR: Customer B asking about Customer A's order -> 403 with 0 LLM calls.
	bodyIDOR := `{"order_id":"` + orderID.String() + `","question":"Where is my food?"}`
	req2 := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/support/ask", bytes.NewBufferString(bodyIDOR))
	req2.Header.Set("Authorization", "Bearer "+tokB)
	req2.Header.Set("Content-Type", "application/json")
	rec2 := httptest.NewRecorder()
	srv.Router.ServeHTTP(rec2, req2)
	require.Equal(t, http.StatusForbidden, rec2.Code)
	require.Equal(t, int64(0), llm.calls.Load(), "403 IDOR must short-circuit with 0 LLM calls")
}

func TestSupport_OrderResolutionAndDeterministicRenderer(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupDBEnv(t)

	logger := telemetry.NewLogger(io.Discard)
	srv := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: env.authSvc, Metrics: env.metrics})
	h := support.NewHandler(env.pools.API, env.authSvc, stubLocator{}, nil, env.metrics, logger)
	h.Register(srv.API)

	custID := seedUser(t, env, domain.RoleCustomer, "Cust")
	restID := seedRestaurant(t, env)

	olderOrder := uuid.New()
	recentOrder := uuid.New()
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, created_at, ready_at)
		VALUES
			($1, $3, $4, 'READY', 'PAID', 15000, '[]'::jsonb, 26.9200, 75.7900, 2, clock_timestamp() - INTERVAL '10 minutes', clock_timestamp() - INTERVAL '5 minutes'),
			($2, $3, $4, 'PLACED', 'PENDING', 20000, '[]'::jsonb, 26.9200, 75.7900, 1, clock_timestamp(), NULL)
	`, olderOrder, recentOrder, custID, restID)
	require.NoError(t, err)

	tok, err := env.authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	// UUID regex extracted from question resolves olderOrder.
	reqUUID := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/support/ask",
		bytes.NewBufferString(`{"message":"Status of order `+olderOrder.String()+` please?"}`))
	reqUUID.Header.Set("Authorization", "Bearer "+tok)
	reqUUID.Header.Set("Content-Type", "application/json")
	recUUID := httptest.NewRecorder()
	srv.Router.ServeHTTP(recUUID, reqUUID)
	require.Equal(t, http.StatusOK, recUUID.Code)

	var resp1 struct {
		OrderID     string   `json:"order_id"`
		Status      string   `json:"status"`
		DelayReason string   `json:"delay_reason"`
		Provider    string   `json:"provider"`
		Answer      string   `json:"answer"`
		Evidence    []string `json:"evidence"`
	}
	require.NoError(t, json.Unmarshal(recUUID.Body.Bytes(), &resp1))
	require.Equal(t, olderOrder.String(), resp1.OrderID)
	require.Equal(t, string(domain.OrderStatusReady), resp1.Status)
	require.Equal(t, string(domain.DelayReasonNoNearbyRiders), resp1.DelayReason)
	require.Equal(t, "deterministic", resp1.Provider)
	require.Contains(t, resp1.Answer, "Your order is READY at the restaurant, and we are currently searching for a nearby available rider.")
	require.Contains(t, resp1.Evidence, "status=READY")
	require.Contains(t, resp1.Evidence, "payment_status=PAID")
	require.Contains(t, resp1.Evidence, "delay_reason=NO_NEARBY_RIDERS")
	require.Contains(t, resp1.Evidence, "dispatch_offers_total=0,expired=0,pending=0")

	// Omitted order_id and no UUID in question -> resolves customer's most recent order.
	reqRecent := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/support/ask",
		bytes.NewBufferString(`{"query":"Why is my order delayed?"}`))
	reqRecent.Header.Set("Authorization", "Bearer "+tok)
	reqRecent.Header.Set("Content-Type", "application/json")
	recRecent := httptest.NewRecorder()
	srv.Router.ServeHTTP(recRecent, reqRecent)
	require.Equal(t, http.StatusOK, recRecent.Code)

	require.NoError(t, json.Unmarshal(recRecent.Body.Bytes(), &resp1))
	require.Equal(t, recentOrder.String(), resp1.OrderID)
	require.Equal(t, string(domain.DelayReasonPaymentPending), resp1.DelayReason)
}

func TestClassifyDelayReason_AllSevenEnums(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	now := time.Now().UTC()
	pastLong := now.Add(-45 * time.Minute)
	pastRecent := now.Add(-2 * time.Minute)

	cases := []struct {
		name string
		in   support.DelayInput
		want domain.DelayReason
	}{
		{
			name: "CANCELLED",
			in:   support.DelayInput{Status: domain.OrderStatusCancelled, Now: now},
			want: domain.DelayReasonCancelled,
		},
		{
			name: "PAYMENT_PENDING",
			in:   support.DelayInput{Status: domain.OrderStatusPlaced, PaymentStatus: domain.PaymentStatusPending, Now: now},
			want: domain.DelayReasonPaymentPending,
		},
		{
			name: "KITCHEN_PREP_OVERDUE",
			in:   support.DelayInput{Status: domain.OrderStatusAccepted, PaymentStatus: domain.PaymentStatusPaid, PaidAt: &pastLong, AvgPrepSeconds: 600, Now: now},
			want: domain.DelayReasonKitchenPrepOverdue,
		},
		{
			name: "RIDER_OFFER_TIMEOUT",
			in:   support.DelayInput{Status: domain.OrderStatusReady, PaymentStatus: domain.PaymentStatusPaid, HasRider: false, OfferCount: 2, ExpiredOfferCount: 1, Now: now},
			want: domain.DelayReasonRiderOfferTimeout,
		},
		{
			name: "NO_NEARBY_RIDERS",
			in:   support.DelayInput{Status: domain.OrderStatusReady, PaymentStatus: domain.PaymentStatusPaid, HasRider: false, OfferCount: 0, ExpiredOfferCount: 0, Now: now},
			want: domain.DelayReasonNoNearbyRiders,
		},
		{
			name: "TRANSIT_DELAY",
			in:   support.DelayInput{Status: domain.OrderStatusPickedUp, PaymentStatus: domain.PaymentStatusPaid, HasRider: true, PickedUpAt: &pastLong, ExpectedTransitSeconds: 300, Now: now},
			want: domain.DelayReasonTransitDelay,
		},
		{
			name: "ON_TRACK",
			in:   support.DelayInput{Status: domain.OrderStatusAccepted, PaymentStatus: domain.PaymentStatusPaid, PaidAt: &pastRecent, AvgPrepSeconds: 600, Now: now},
			want: domain.DelayReasonOnTrack,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, support.ClassifyDelayReason(tc.in))
		})
	}
}

func TestContradictionVerifier_PrecisionAndRecall(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	snapReady := support.OrderSnapshot{
		Status:        domain.OrderStatusReady,
		PaymentStatus: domain.PaymentStatusPaid,
		DelayReason:   domain.DelayReasonNoNearbyRiders,
	}

	// Valid negated and future prose must PASS.
	require.NoError(t, support.VerifyAnswer("Your order is READY and not yet PICKED_UP; it will be delivered in about 12 minutes.", snapReady, "READY", "NO_NEARBY_RIDERS"))
	require.NoError(t, support.VerifyAnswer("Your order has not been cancelled and has not been delivered yet.", snapReady, "READY", "NO_NEARBY_RIDERS"))

	// Affirmative current/past contradictions must FAIL.
	require.Error(t, support.VerifyAnswer("Good news! Your order has already been delivered to your doorstep.", snapReady, "READY", "NO_NEARBY_RIDERS"))
	require.Error(t, support.VerifyAnswer("Your order was cancelled by the restaurant.", snapReady, "READY", "NO_NEARBY_RIDERS"))
	require.Error(t, support.VerifyAnswer("The rider has already picked up your order.", snapReady, "READY", "NO_NEARBY_RIDERS"))
	require.Error(t, support.VerifyAnswer("Status mismatch.", snapReady, "DELIVERED", "NO_NEARBY_RIDERS"))
}

func TestCircuitBreaker_60sSynctestWindow(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	synctest.Test(t, func(t *testing.T) {
		cb := support.NewCircuitBreaker(60 * time.Second)
		require.True(t, cb.Allow("groq"))

		cb.Trip("groq")
		require.True(t, cb.Allow("groq"), "1st failure must not open breaker")
		cb.Trip("groq")
		require.True(t, cb.Allow("groq"), "2nd failure must not open breaker")
		cb.Trip("groq")
		require.False(t, cb.Allow("groq"), "3rd consecutive failure must open breaker immediately")
		require.True(t, cb.Allow("bedrock"), "breaker must be isolated per provider")

		<-time.After(59 * time.Second)
		require.False(t, cb.Allow("groq"), "breaker must remain open at 59s")

		<-time.After(2 * time.Second)
		require.True(t, cb.Allow("groq"), "breaker must reset after 60s")
	})
}

func TestClassifyDelayReasonUsesPromisedDeliveryAt(t *testing.T) {
	now := time.Now().UTC()
	pickedUpAt := now.Add(-15 * time.Minute)

	// Still within promised_delivery_at + 300s buffer -> ON_TRACK (even though pickedUpAt was 15m ago).
	promisedFuture := now.Add(-2 * time.Minute)
	reason := support.ClassifyDelayReason(support.DelayInput{
		Status:                 domain.OrderStatusPickedUp,
		PaymentStatus:          domain.PaymentStatusPaid,
		HasRider:               true,
		ExpectedTransitSeconds: 300,
		PickedUpAt:             &pickedUpAt,
		PromisedDeliveryAt:     &promisedFuture,
		Now:                    now,
	})
	require.Equal(t, domain.DelayReasonOnTrack, reason)

	// Past promised_delivery_at + 300s -> TRANSIT_DELAY.
	promisedOverdue := now.Add(-6 * time.Minute)
	reason = support.ClassifyDelayReason(support.DelayInput{
		Status:                 domain.OrderStatusPickedUp,
		PaymentStatus:          domain.PaymentStatusPaid,
		HasRider:               true,
		ExpectedTransitSeconds: 300,
		PickedUpAt:             &pickedUpAt,
		PromisedDeliveryAt:     &promisedOverdue,
		Now:                    now,
	})
	require.Equal(t, domain.DelayReasonTransitDelay, reason)
}

type mockBedrockAPI struct {
	calls []*bedrockruntime.ConverseInput
}

func (m *mockBedrockAPI) Converse(_ context.Context, params *bedrockruntime.ConverseInput, _ ...func(*bedrockruntime.Options)) (*bedrockruntime.ConverseOutput, error) {
	m.calls = append(m.calls, params)
	if len(m.calls) == 1 {
		return &bedrockruntime.ConverseOutput{
			Output: &types.ConverseOutputMemberMessage{
				Value: types.Message{
					Role: types.ConversationRoleAssistant,
					Content: []types.ContentBlock{
						&types.ContentBlockMemberToolUse{
							Value: types.ToolUseBlock{
								ToolUseId: aws.String("tu-1"),
								Name:      aws.String("get_order_state"),
								Input:     document.NewLazyDocument(map[string]any{}),
							},
						},
					},
				},
			},
		}, nil
	}
	return &bedrockruntime.ConverseOutput{
		Output: &types.ConverseOutputMemberMessage{
			Value: types.Message{
				Role: types.ConversationRoleAssistant,
				Content: []types.ContentBlock{
					&types.ContentBlockMemberToolUse{
						Value: types.ToolUseBlock{
							ToolUseId: aws.String("tu-2"),
							Name:      aws.String("submit_support_answer"),
							Input: document.NewLazyDocument(map[string]any{
								"reported_status":       "READY",
								"reported_delay_reason": "NO_NEARBY_RIDERS",
								"answer":                "Your order is READY and we are finding a nearby rider.",
							}),
						},
					},
				},
			},
		},
	}, nil
}

func TestBedrockAdapter_ConverseTwoTurnAndNovaTemperature(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	mockAPI := &mockBedrockAPI{}
	client := support.NewBedrockClientWithAPI(mockAPI, "apac.amazon.nova-lite-v1:0", telemetry.NewLogger(io.Discard))
	bundle := support.NewToolBundle(support.OrderSnapshot{
		OrderID:       uuid.New(),
		Status:        domain.OrderStatusReady,
		PaymentStatus: domain.PaymentStatusPaid,
		DelayReason:   domain.DelayReasonNoNearbyRiders,
		ETASeconds:    720,
	})

	res, err := client.Ask(context.Background(), "Where is my order?", bundle)
	require.NoError(t, err)
	require.Len(t, mockAPI.calls, 2)

	// Verify Nova temperature == 0.00001 (never 0.0) and ToolChoice rules.
	require.InDelta(t, float32(0.00001), aws.ToFloat32(mockAPI.calls[0].InferenceConfig.Temperature), 1e-7)
	_, isAny := mockAPI.calls[0].ToolConfig.ToolChoice.(*types.ToolChoiceMemberAny)
	require.True(t, isAny, "Turn 1 must use ToolChoiceMemberAny")

	toolChoice, isTool := mockAPI.calls[1].ToolConfig.ToolChoice.(*types.ToolChoiceMemberTool)
	require.True(t, isTool, "Turn 2 must use ToolChoiceMemberTool")
	require.Equal(t, "submit_support_answer", aws.ToString(toolChoice.Value.Name))

	require.Equal(t, "READY", res.ReportedStatus)
	require.Equal(t, "NO_NEARBY_RIDERS", res.ReportedDelayReason)
	require.Contains(t, res.Answer, "READY")
}

func TestOpenAIAdapter_GroqRules(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	bundle := support.NewToolBundle(support.OrderSnapshot{
		OrderID:       uuid.New(),
		Status:        domain.OrderStatusReady,
		PaymentStatus: domain.PaymentStatusPaid,
		DelayReason:   domain.DelayReasonNoNearbyRiders,
		ETASeconds:    600,
	})
	logger := telemetry.NewLogger(io.Discard)

	t.Run("groq executes 2-turn tool flow with include_reasoning false and tool_choice none on turn 2", func(t *testing.T) {
		var captured [][]byte
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			captured = append(captured, body)
			w.Header().Set("Content-Type", "application/json")
			if len(captured) == 1 {
				_, _ = w.Write([]byte(`{"model":"openai/gpt-oss-20b","choices":[{"message":{"role":"assistant","tool_calls":[{"id":"call_1","type":"function","function":{"name":"get_order_state","arguments":"{}"}}]}}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"model":"openai/gpt-oss-20b","choices":[{"message":{"role":"assistant","content":"Your order is READY and waiting for a rider."}}]}`))
		}))
		defer srv.Close()

		c := support.NewOpenAIClient(support.OpenAIConfig{
			Provider: support.ProviderGroq,
			Endpoint: srv.URL,
			APIKey:   "test-key",
		}, logger)
		res, err := c.Ask(context.Background(), "Where is my order?", bundle)
		require.NoError(t, err)
		require.Len(t, captured, 2)

		var raw1, raw2 map[string]any
		require.NoError(t, json.Unmarshal(captured[0], &raw1))
		require.NoError(t, json.Unmarshal(captured[1], &raw2))
		require.InDelta(t, 0.01, raw1["temperature"], 1e-6)
		require.Equal(t, "low", raw1["reasoning_effort"])
		require.Equal(t, false, raw1["include_reasoning"])
		require.NotContains(t, raw1, "reasoning"+"_format")
		require.Equal(t, "required", raw1["tool_choice"])
		require.Equal(t, "none", raw2["tool_choice"])
		require.Contains(t, res.Answer, "READY")
	})

	t.Run("groq fails over on 400 tool_use_failed", func(t *testing.T) {
		var captured []byte
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			captured, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"tool_use_failed","message":"failed"}}`))
		}))
		defer srv.Close()

		c := support.NewOpenAIClient(support.OpenAIConfig{
			Provider: support.ProviderGroq,
			Endpoint: srv.URL,
			APIKey:   "test-key",
		}, logger)
		_, err := c.Ask(t.Context(), "Where is my order?", bundle)
		require.ErrorContains(t, err, "provider status 400")
		require.ErrorContains(t, err, "tool_use_failed")

		var raw map[string]any
		require.NoError(t, json.Unmarshal(captured, &raw))
		require.Equal(t, false, raw["include_reasoning"])
	})
}

type funcConverseAPI struct {
	fn func(ctx context.Context, params *bedrockruntime.ConverseInput) (*bedrockruntime.ConverseOutput, error)
}

func (f funcConverseAPI) Converse(ctx context.Context, params *bedrockruntime.ConverseInput, _ ...func(*bedrockruntime.Options)) (*bedrockruntime.ConverseOutput, error) {
	return f.fn(ctx, params)
}

func TestBedrockAdapter_NilOutputAndNilInputReturnError(t *testing.T) {
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	bundle := support.NewToolBundle(support.OrderSnapshot{
		OrderID:       uuid.New(),
		Status:        domain.OrderStatusReady,
		PaymentStatus: domain.PaymentStatusPaid,
		DelayReason:   domain.DelayReasonNoNearbyRiders,
		ETASeconds:    600,
	})
	logger := telemetry.NewLogger(io.Discard)

	t.Run("turn 1 returns nil ConverseOutput", func(t *testing.T) {
		client := support.NewBedrockClientWithAPI(funcConverseAPI{
			fn: func(context.Context, *bedrockruntime.ConverseInput) (*bedrockruntime.ConverseOutput, error) {
				var nilOut *bedrockruntime.ConverseOutput
				return nilOut, nil
			},
		}, "", logger)
		_, err := client.Ask(context.Background(), "Where is my order?", bundle)
		require.Error(t, err)
	})

	t.Run("turn 1 returns nil Output field", func(t *testing.T) {
		client := support.NewBedrockClientWithAPI(funcConverseAPI{
			fn: func(context.Context, *bedrockruntime.ConverseInput) (*bedrockruntime.ConverseOutput, error) {
				return &bedrockruntime.ConverseOutput{Output: nil}, nil
			},
		}, "", logger)
		_, err := client.Ask(context.Background(), "Where is my order?", bundle)
		require.Error(t, err)
	})

	turn1OK := &bedrockruntime.ConverseOutput{
		Output: &types.ConverseOutputMemberMessage{
			Value: types.Message{
				Role: types.ConversationRoleAssistant,
				Content: []types.ContentBlock{
					&types.ContentBlockMemberToolUse{
						Value: types.ToolUseBlock{
							ToolUseId: aws.String("tu_1"),
							Name:      aws.String("get_order_state"),
							Input:     document.NewLazyDocument(map[string]any{}),
						},
					},
				},
			},
		},
	}

	t.Run("turn 2 returns nil ConverseOutput", func(t *testing.T) {
		var turn int
		client := support.NewBedrockClientWithAPI(funcConverseAPI{
			fn: func(context.Context, *bedrockruntime.ConverseInput) (*bedrockruntime.ConverseOutput, error) {
				turn++
				if turn == 1 {
					return turn1OK, nil
				}
				var nilOut *bedrockruntime.ConverseOutput
				return nilOut, nil
			},
		}, "", logger)
		_, err := client.Ask(context.Background(), "Where is my order?", bundle)
		require.Error(t, err)
	})

	t.Run("turn 2 submit_support_answer has nil Input", func(t *testing.T) {
		var turn int
		client := support.NewBedrockClientWithAPI(funcConverseAPI{
			fn: func(context.Context, *bedrockruntime.ConverseInput) (*bedrockruntime.ConverseOutput, error) {
				turn++
				if turn == 1 {
					return turn1OK, nil
				}
				return &bedrockruntime.ConverseOutput{
					Output: &types.ConverseOutputMemberMessage{
						Value: types.Message{
							Role: types.ConversationRoleAssistant,
							Content: []types.ContentBlock{
								&types.ContentBlockMemberToolUse{
									Value: types.ToolUseBlock{
										ToolUseId: aws.String("tu_2"),
										Name:      aws.String("submit_support_answer"),
										Input:     nil,
									},
								},
							},
						},
					},
				}, nil
			},
		}, "", logger)
		_, err := client.Ask(context.Background(), "Where is my order?", bundle)
		require.Error(t, err)
	})
}

func TestBedrockAdapter_UnmodeledHTTP429ReturnsRateLimitError(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	env := setupDBEnv(t)
	custID := seedUser(t, env, domain.RoleCustomer, "Asha")
	restID := seedRestaurant(t, env)
	orderID := uuid.New()
	_, err := env.pools.API.Exec(context.Background(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, ready_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 20000, '[]'::jsonb, 26.9200, 75.7900, 2, clock_timestamp())
	`, orderID, custID, restID)
	require.NoError(t, err)

	bundle := support.NewToolBundle(support.OrderSnapshot{
		OrderID:       orderID,
		Status:        domain.OrderStatusReady,
		PaymentStatus: domain.PaymentStatusPaid,
		DelayReason:   domain.DelayReasonNoNearbyRiders,
		ETASeconds:    600,
	})
	logger := telemetry.NewLogger(io.Discard)
	bigErr := errors.New(strings.Repeat("x", 2048))

	var calls atomic.Int32
	client := support.NewBedrockClientWithAPI(funcConverseAPI{
		fn: func(context.Context, *bedrockruntime.ConverseInput) (*bedrockruntime.ConverseOutput, error) {
			calls.Add(1)
			return nil, &smithyhttp.ResponseError{
				Response: &smithyhttp.Response{
					Response: &http.Response{StatusCode: http.StatusTooManyRequests},
				},
				Err: bigErr,
			}
		},
	}, "", logger)

	// Direct adapter check: unmodeled HTTP 429 maps to *RateLimitError with exact 512B body.
	_, directErr := client.Ask(context.Background(), "Where is my order?", bundle)
	require.Error(t, directErr)
	require.True(t, support.IsRateLimitError(directErr))
	rlErr, ok := errors.AsType[*support.RateLimitError](directErr)
	require.True(t, ok)
	require.Equal(t, http.StatusTooManyRequests, rlErr.StatusCode)
	require.Len(t, rlErr.Body, 512)

	// Handler failover check: 4 consecutive HTTP 429s must fail over to deterministic without tripping the breaker.
	calls.Store(0)
	srv := httpapi.NewServer(httpapi.Deps{Logger: logger, Auth: env.authSvc, Metrics: env.metrics})
	h := support.NewHandler(env.pools.API, env.authSvc, stubLocator{}, []support.ChatClient{client}, env.metrics, logger)
	h.Register(srv.API)

	tok, err := env.authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)
	for range 4 {
		body := []byte(`{"order_id":"` + orderID.String() + `","question":"Where is my order?"}`)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/support/ask", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Router.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
	}
	require.Equal(t, int32(4), calls.Load(), "HTTP 429 must never trip the Bedrock circuit breaker")
}

func TestOpenAIAdapter_TruncatesUpstreamErrorBodyTo512Bytes(t *testing.T) {
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	bundle := support.NewToolBundle(support.OrderSnapshot{
		OrderID:       uuid.New(),
		Status:        domain.OrderStatusReady,
		PaymentStatus: domain.PaymentStatusPaid,
		DelayReason:   domain.DelayReasonNoNearbyRiders,
		ETASeconds:    600,
	})
	logger := telemetry.NewLogger(io.Discard)
	bigBody := strings.Repeat("e", 2048)

	for _, status := range []int{http.StatusTooManyRequests, http.StatusInternalServerError} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(bigBody))
			}))
			defer srv.Close()

			c := support.NewOpenAIClient(support.OpenAIConfig{
				Provider: support.ProviderGroq,
				Endpoint: srv.URL,
				APIKey:   "test-key",
			}, logger)
			_, err := c.Ask(context.Background(), "Where is my order?", bundle)
			require.Error(t, err)
			if status == http.StatusTooManyRequests {
				rlErr, ok := errors.AsType[*support.RateLimitError](err)
				require.True(t, ok)
				require.Len(t, rlErr.Body, 512)
			} else {
				require.Less(t, len(err.Error()), 600)
			}
		})
	}
}

func TestTurn1ToolCalls_DeduplicatedAndCapped(t *testing.T) {
	t.Cleanup(func() { assertNoGoroutineLeaks(t) })

	bundle := support.NewToolBundle(support.OrderSnapshot{
		OrderID:       uuid.New(),
		Status:        domain.OrderStatusReady,
		PaymentStatus: domain.PaymentStatusPaid,
		DelayReason:   domain.DelayReasonNoNearbyRiders,
		ETASeconds:    600,
	})
	logger := telemetry.NewLogger(io.Discard)

	t.Run("bedrock deduplicates and caps turn 1 tool uses at 3", func(t *testing.T) {
		var turn2Input *bedrockruntime.ConverseInput
		var turn int
		client := support.NewBedrockClientWithAPI(funcConverseAPI{
			fn: func(_ context.Context, in *bedrockruntime.ConverseInput) (*bedrockruntime.ConverseOutput, error) {
				turn++
				if turn == 1 {
					makeTU := func(id, name string) types.ContentBlock {
						return &types.ContentBlockMemberToolUse{
							Value: types.ToolUseBlock{
								ToolUseId: aws.String(id),
								Name:      aws.String(name),
								Input:     document.NewLazyDocument(map[string]any{}),
							},
						}
					}
					return &bedrockruntime.ConverseOutput{
						Output: &types.ConverseOutputMemberMessage{
							Value: types.Message{
								Role: types.ConversationRoleAssistant,
								Content: []types.ContentBlock{
									makeTU("tu_1", "get_order_state"),
									makeTU("tu_2", "get_order_state"),
									makeTU("tu_3", "get_dispatch_telemetry"),
									makeTU("tu_4", "get_rider_eta"),
									makeTU("tu_5", "extra_tool_4"),
								},
							},
						},
					}, nil
				}
				turn2Input = in
				return &bedrockruntime.ConverseOutput{
					Output: &types.ConverseOutputMemberMessage{
						Value: types.Message{
							Role: types.ConversationRoleAssistant,
							Content: []types.ContentBlock{
								&types.ContentBlockMemberToolUse{
									Value: types.ToolUseBlock{
										ToolUseId: aws.String("tu_final"),
										Name:      aws.String("submit_support_answer"),
										Input: document.NewLazyDocument(map[string]any{
											"reported_status":       "READY",
											"reported_delay_reason": "NO_NEARBY_RIDERS",
											"answer":                "Your order is READY.",
										}),
									},
								},
							},
						},
					},
				}, nil
			},
		}, "", logger)

		_, err := client.Ask(context.Background(), "Where is my order?", bundle)
		require.NoError(t, err)
		require.NotNil(t, turn2Input)
		require.Len(t, turn2Input.Messages, 3)
		require.Len(t, turn2Input.Messages[1].Content, 3)
		require.Len(t, turn2Input.Messages[2].Content, 3)
		expectedIDs := []string{"tu_1", "tu_3", "tu_4"}
		expectedNames := []string{"get_order_state", "get_dispatch_telemetry", "get_rider_eta"}
		for i := range 3 {
			tu, ok := turn2Input.Messages[1].Content[i].(*types.ContentBlockMemberToolUse)
			require.True(t, ok)
			tr, ok := turn2Input.Messages[2].Content[i].(*types.ContentBlockMemberToolResult)
			require.True(t, ok)
			require.Equal(t, expectedIDs[i], aws.ToString(tu.Value.ToolUseId))
			require.Equal(t, expectedNames[i], aws.ToString(tu.Value.Name))
			require.Equal(t, expectedIDs[i], aws.ToString(tr.Value.ToolUseId))
		}
	})

	t.Run("openai deduplicates and caps turn 1 tool calls at 3", func(t *testing.T) {
		var turn2Body []byte
		var turn int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			turn++
			w.Header().Set("Content-Type", "application/json")
			if turn == 1 {
				_, _ = w.Write([]byte(`{"model":"openai/gpt-oss-20b","choices":[{"message":{"role":"assistant","tool_calls":[` +
					`{"id":"c1","type":"function","function":{"name":"get_order_state","arguments":"{}"}},` +
					`{"id":"c2","type":"function","function":{"name":"get_order_state","arguments":"{}"}},` +
					`{"id":"c3","type":"function","function":{"name":"get_dispatch_telemetry","arguments":"{}"}},` +
					`{"id":"c4","type":"function","function":{"name":"get_rider_eta","arguments":"{}"}},` +
					`{"id":"c5","type":"function","function":{"name":"extra_tool_4","arguments":"{}"}}` +
					`]}}]}`))
				return
			}
			turn2Body, _ = io.ReadAll(r.Body)
			_, _ = w.Write([]byte(`{"model":"openai/gpt-oss-20b","choices":[{"message":{"role":"assistant","content":"Your order is READY."}}]}`))
		}))
		defer srv.Close()

		c := support.NewOpenAIClient(support.OpenAIConfig{
			Provider: support.ProviderGroq,
			Endpoint: srv.URL,
			APIKey:   "test-key",
		}, logger)
		_, err := c.Ask(context.Background(), "Where is my order?", bundle)
		require.NoError(t, err)

		var req struct {
			Messages []struct {
				Role       string `json:"role"`
				ToolCallID string `json:"tool_call_id"`
				ToolCalls  []struct {
					ID       string `json:"id"`
					Function struct {
						Name string `json:"name"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"messages"`
		}
		require.NoError(t, json.Unmarshal(turn2Body, &req))
		// system + user + assistant + 3 tool messages = 6
		require.Len(t, req.Messages, 6)
		require.Len(t, req.Messages[2].ToolCalls, 3)
		expectedIDs := []string{"c1", "c3", "c4"}
		expectedNames := []string{"get_order_state", "get_dispatch_telemetry", "get_rider_eta"}
		for i := range 3 {
			require.Equal(t, expectedIDs[i], req.Messages[2].ToolCalls[i].ID)
			require.Equal(t, expectedNames[i], req.Messages[2].ToolCalls[i].Function.Name)
			require.Equal(t, "tool", req.Messages[3+i].Role)
			require.Equal(t, expectedIDs[i], req.Messages[3+i].ToolCallID)
		}
	})
}
