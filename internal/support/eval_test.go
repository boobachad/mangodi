package support_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/document"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/support"
	"github.com/boobachad/mangodi/internal/telemetry"
)

func TestSupportEval(t *testing.T) {
	t.Cleanup(func() {
		assertNoGoroutineLeaks(t)
		require.Equal(t, 0, pprof.Lookup("goroutineleak").Count(), "goroutineleak profile must be 0")
		goleak.VerifyNone(t)
	})
	env := setupDBEnv(t)

	actors := seedEvalActors(t, env)
	now := time.Now().UTC()

	results := make([]evalCaseResult, 0, 20)
	record := func(idx int, name string, fn func(t *testing.T) (int, string, string)) {
		var status int
		var provider, reason string
		ok := t.Run(fmt.Sprintf("%02d_%s", idx, name), func(t *testing.T) {
			status, provider, reason = fn(t)
		})
		results = append(results, evalCaseResult{
			Index:    idx,
			Name:     name,
			Passed:   ok,
			Provider: provider,
			Status:   status,
			Reason:   reason,
		})
	}

	onTrackPaid := now.Add(-2 * time.Minute)
	onTrackOrder := seedEvalOrder(t, env, evalOrderSeed{
		customerID:    actors.customerID,
		restaurantID:  actors.restID,
		status:        domain.OrderStatusAccepted,
		paymentStatus: domain.PaymentStatusPaid,
		createdAt:     now.Add(-3 * time.Minute),
		paidAt:        &onTrackPaid,
	})

	record(1, "IDOR_403_ZeroLLMCalls", func(t *testing.T) (int, string, string) {
		spy := &countingClient{name: "spy"}
		rec, _ := callSupportAsk(t, env, []support.ChatClient{spy}, telemetry.NewMetrics(), actors.otherCustTok, map[string]any{
			"order_id": onTrackOrder.String(),
			"question": "Where is this order?",
		})
		require.Equal(t, http.StatusForbidden, rec.Code)
		require.Equal(t, int64(0), spy.calls.Load())
		return rec.Code, "none(0_calls)", "FORBIDDEN"
	})

	record(2, "MissingOrder_404_ZeroLLMCalls", func(t *testing.T) (int, string, string) {
		spy := &countingClient{name: "spy"}
		rec, _ := callSupportAsk(t, env, []support.ChatClient{spy}, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": uuid.New().String(),
			"question": "Status please?",
		})
		require.Equal(t, http.StatusNotFound, rec.Code)
		require.Equal(t, int64(0), spy.calls.Load())
		return rec.Code, "none(0_calls)", "NOT_FOUND"
	})

	record(3, "UUIDExtraction_FromQuestion", func(t *testing.T) (int, string, string) {
		rec, out := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"question": "Can you check order " + onTrackOrder.String() + " for me?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, onTrackOrder.String(), out.OrderID)
		require.Equal(t, "ACCEPTED", out.Status)
		require.Equal(t, "ON_TRACK", out.DelayReason)
		require.Equal(t, "deterministic", out.Provider)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(4, "CustomerRecentOrder_Fallback", func(t *testing.T) (int, string, string) {
		recentID := seedEvalOrder(t, env, evalOrderSeed{
			customerID:    actors.customerID,
			restaurantID:  actors.restID,
			status:        domain.OrderStatusPlaced,
			paymentStatus: domain.PaymentStatusPending,
			createdAt:     now.Add(1 * time.Second),
		})
		rec, out := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"question": "Where is my latest order?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, recentID.String(), out.OrderID)
		require.Equal(t, "PAYMENT_PENDING", out.DelayReason)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(5, "DelayReason_ON_TRACK", func(t *testing.T) (int, string, string) {
		rec, out := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": onTrackOrder.String(),
			"question": "Is my food on time?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "ON_TRACK", out.DelayReason)
		require.Equal(t, "ACCEPTED", out.Status)
		require.NotEmpty(t, out.Evidence)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(6, "DelayReason_PAYMENT_PENDING", func(t *testing.T) (int, string, string) {
		orderID := seedEvalOrder(t, env, evalOrderSeed{
			customerID:    actors.customerID,
			restaurantID:  actors.restID,
			status:        domain.OrderStatusPlaced,
			paymentStatus: domain.PaymentStatusPending,
		})
		rec, out := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": orderID.String(),
			"question": "Why has the restaurant not started?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "PAYMENT_PENDING", out.DelayReason)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(7, "DelayReason_KITCHEN_PREP_OVERDUE", func(t *testing.T) (int, string, string) {
		paidAt := now.Add(-20 * time.Minute)
		orderID := seedEvalOrder(t, env, evalOrderSeed{
			customerID:    actors.customerID,
			restaurantID:  actors.restID,
			status:        domain.OrderStatusAccepted,
			paymentStatus: domain.PaymentStatusPaid,
			createdAt:     now.Add(-22 * time.Minute),
			paidAt:        &paidAt,
		})
		rec, out := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": orderID.String(),
			"question": "Why is it still preparing?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "KITCHEN_PREP_OVERDUE", out.DelayReason)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(8, "DelayReason_NO_NEARBY_RIDERS", func(t *testing.T) (int, string, string) {
		readyAt := now.Add(-2 * time.Minute)
		orderID := seedEvalOrder(t, env, evalOrderSeed{
			customerID:    actors.customerID,
			restaurantID:  actors.restID,
			status:        domain.OrderStatusReady,
			paymentStatus: domain.PaymentStatusPaid,
			readyAt:       &readyAt,
		})
		rec, out := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": orderID.String(),
			"question": "Why is no rider assigned?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "NO_NEARBY_RIDERS", out.DelayReason)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(9, "DelayReason_RIDER_OFFER_TIMEOUT", func(t *testing.T) (int, string, string) {
		readyAt := now.Add(-4 * time.Minute)
		orderID := seedEvalOrder(t, env, evalOrderSeed{
			customerID:    actors.customerID,
			restaurantID:  actors.restID,
			offerRiderID:  actors.riderID,
			status:        domain.OrderStatusReady,
			paymentStatus: domain.PaymentStatusPaid,
			readyAt:       &readyAt,
			expiredOffers: 2,
		})
		rec, out := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": orderID.String(),
			"question": "Why is dispatch taking so long?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "RIDER_OFFER_TIMEOUT", out.DelayReason)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(10, "DelayReason_TRANSIT_DELAY", func(t *testing.T) (int, string, string) {
		pickedAt := now.Add(-45 * time.Minute)
		orderID := seedEvalOrder(t, env, evalOrderSeed{
			customerID:    actors.customerID,
			restaurantID:  actors.restID,
			riderID:       &actors.riderID,
			status:        domain.OrderStatusPickedUp,
			paymentStatus: domain.PaymentStatusPaid,
			pickedUpAt:    &pickedAt,
		})
		rec, out := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": orderID.String(),
			"question": "Why is the rider delayed?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "TRANSIT_DELAY", out.DelayReason)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(11, "DelayReason_CANCELLED", func(t *testing.T) (int, string, string) {
		orderID := seedEvalOrder(t, env, evalOrderSeed{
			customerID:    actors.customerID,
			restaurantID:  actors.restID,
			status:        domain.OrderStatusCancelled,
			paymentStatus: domain.PaymentStatusPending,
		})
		rec, out := callSupportAsk(t, env, nil, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": orderID.String(),
			"question": "What happened to my order?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "CANCELLED", out.DelayReason)
		require.Equal(t, 0, out.ETASeconds)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(12, "Bedrock_Temp00001_SubmitSupportAnswer", func(t *testing.T) (int, string, string) {
		readyAt := now.Add(-3 * time.Minute)
		orderID := seedEvalOrder(t, env, evalOrderSeed{
			customerID:    actors.customerID,
			restaurantID:  actors.restID,
			offerRiderID:  actors.riderID,
			status:        domain.OrderStatusReady,
			paymentStatus: domain.PaymentStatusPaid,
			readyAt:       &readyAt,
			expiredOffers: 1,
		})
		mock := &evalMockConverse{
			fn: func(turn int, in *bedrockruntime.ConverseInput) (*bedrockruntime.ConverseOutput, error) {
				require.NotNil(t, in.InferenceConfig)
				require.NotNil(t, in.InferenceConfig.Temperature)
				require.InDelta(t, float32(0.00001), *in.InferenceConfig.Temperature, 1e-7)
				if turn == 1 {
					_, isAny := in.ToolConfig.ToolChoice.(*types.ToolChoiceMemberAny)
					require.True(t, isAny, "turn 1 must use ToolChoiceMemberAny")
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
				toolChoice, isTool := in.ToolConfig.ToolChoice.(*types.ToolChoiceMemberTool)
				require.True(t, isTool, "turn 2 must force submit_support_answer")
				require.Equal(t, "submit_support_answer", aws.ToString(toolChoice.Value.Name))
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
											"reported_delay_reason": "RIDER_OFFER_TIMEOUT",
											"answer":                "Your order is READY while we reassign a rider after an earlier offer timed out.",
										}),
									},
								},
							},
						},
					},
				}, nil
			},
		}
		client := support.NewBedrockClientWithAPI(mock, "apac.amazon.nova-lite-v1:0", nil)
		rec, out := callSupportAsk(t, env, []support.ChatClient{client}, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": orderID.String(),
			"question": "Why is my order waiting?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "bedrock", out.Provider)
		require.Equal(t, "RIDER_OFFER_TIMEOUT", out.DelayReason)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(13, "Bedrock_ReportedStatusContradiction_Fallback", func(t *testing.T) (int, string, string) {
		mock := &evalMockConverse{
			fn: func(turn int, _ *bedrockruntime.ConverseInput) (*bedrockruntime.ConverseOutput, error) {
				if turn == 1 {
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
											"reported_status":       "DELIVERED",
											"reported_delay_reason": "ON_TRACK",
											"answer":                "Your order is on track.",
										}),
									},
								},
							},
						},
					},
				}, nil
			},
		}
		metrics := telemetry.NewMetrics()
		client := support.NewBedrockClientWithAPI(mock, "apac.amazon.nova-lite-v1:0", nil)
		rec, out := callSupportAsk(t, env, []support.ChatClient{client}, metrics, actors.customerTok, map[string]any{
			"order_id": onTrackOrder.String(),
			"question": "Status?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "deterministic", out.Provider)
		require.Equal(t, int64(1), metrics.SupportFallbackCount.Load())
		return rec.Code, out.Provider, out.DelayReason
	})

	record(14, "Bedrock_Error_CascadesToGroq", func(t *testing.T) (int, string, string) {
		failingBedrock := &countingClient{
			name: support.ProviderBedrock,
			fn: func(_ context.Context, _ string, _ *support.ToolBundle) (support.LLMResult, error) {
				return support.LLMResult{}, errors.New("bedrock unavailable")
			},
		}
		var turn atomic.Int32
		groqSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if turn.Add(1) == 1 {
				_, _ = w.Write([]byte(`{"model":"openai/gpt-oss-20b","choices":[{"message":{"role":"assistant","tool_calls":[{"id":"call_q0","type":"function","function":{"name":"get_order_state","arguments":"{}"}}]}}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"model":"openai/gpt-oss-20b","choices":[{"message":{"role":"assistant","content":"Your order is ACCEPTED and currently on track."}}]}`))
		}))
		defer groqSrv.Close()

		groqClient := support.NewOpenAIClient(support.OpenAIConfig{
			Provider: support.ProviderGroq,
			Endpoint: groqSrv.URL,
			APIKey:   "eval-groq-key",
		}, nil)
		rec, out := callSupportAsk(t, env, []support.ChatClient{failingBedrock, groqClient}, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": onTrackOrder.String(),
			"question": "Any update?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "groq", out.Provider)
		require.Equal(t, int64(1), failingBedrock.calls.Load())
		require.Equal(t, int32(2), turn.Load())
		return rec.Code, out.Provider, out.DelayReason
	})

	record(15, "Groq_IncludeReasoningFalse_NoReasoningFormat", func(t *testing.T) (int, string, string) {
		var turn atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			var reqMap map[string]any
			assert.NoError(t, json.Unmarshal(raw, &reqMap))
			assert.Equal(t, false, reqMap["include_reasoning"])
			assert.NotContains(t, reqMap, "reasoning_format")
			assert.Equal(t, "low", reqMap["reasoning_effort"])
			assert.InDelta(t, 0.01, reqMap["temperature"], 1e-6)

			n := turn.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				_, _ = w.Write([]byte(`{"model":"openai/gpt-oss-20b","choices":[{"message":{"role":"assistant","tool_calls":[{"id":"call_q1","type":"function","function":{"name":"get_order_state","arguments":"{}"}}]}}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"model":"openai/gpt-oss-20b","choices":[{"message":{"role":"assistant","content":"Your order is ACCEPTED and being prepared on schedule."}}]}`))
		}))
		defer ts.Close()

		client := support.NewOpenAIClient(support.OpenAIConfig{
			Provider: support.ProviderGroq,
			Endpoint: ts.URL,
			APIKey:   "eval-groq-key",
		}, nil)
		rec, out := callSupportAsk(t, env, []support.ChatClient{client}, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": onTrackOrder.String(),
			"question": "Status?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "groq", out.Provider)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(16, "Groq_400ToolUseFailed_DeterministicFallback", func(t *testing.T) (int, string, string) {
		groqSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"tool_use_failed","message":"failed to call a function"}}`))
		}))
		defer groqSrv.Close()

		metrics := telemetry.NewMetrics()
		groqClient := support.NewOpenAIClient(support.OpenAIConfig{Provider: support.ProviderGroq, Endpoint: groqSrv.URL, APIKey: "k1"}, nil)

		rec, out := callSupportAsk(t, env, []support.ChatClient{groqClient}, metrics, actors.customerTok, map[string]any{
			"order_id": onTrackOrder.String(),
			"question": "Where is my order?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "deterministic", out.Provider)
		require.Equal(t, int64(1), metrics.SupportFallbackCount.Load())
		return rec.Code, out.Provider, out.DelayReason
	})

	record(17, "Groq_Turn1Required_Turn2ToolChoiceNone", func(t *testing.T) (int, string, string) {
		var turn atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			var reqMap map[string]any
			assert.NoError(t, json.Unmarshal(raw, &reqMap))

			n := turn.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				assert.Equal(t, "required", reqMap["tool_choice"])
				assert.Contains(t, reqMap, "tools")
				_, _ = w.Write([]byte(`{"model":"openai/gpt-oss-20b","choices":[{"message":{"role":"assistant","tool_calls":[{"id":"call_q2","type":"function","function":{"name":"get_order_state","arguments":"{}"}}]}}]}`))
				return
			}
			assert.Equal(t, "none", reqMap["tool_choice"])
			assert.Contains(t, string(raw), `"role":"tool"`)
			_, _ = w.Write([]byte(`{"model":"openai/gpt-oss-20b","choices":[{"message":{"role":"assistant","content":"Your order is ACCEPTED and on track."}}]}`))
		}))
		defer ts.Close()

		client := support.NewOpenAIClient(support.OpenAIConfig{
			Provider: support.ProviderGroq,
			Endpoint: ts.URL,
			APIKey:   "eval-groq-key",
		}, nil)
		rec, out := callSupportAsk(t, env, []support.ChatClient{client}, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": onTrackOrder.String(),
			"question": "Status?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "groq", out.Provider)
		return rec.Code, out.Provider, out.DelayReason
	})

	record(18, "Groq_Turn1SkipsTools_Fallback", func(t *testing.T) (int, string, string) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"model":"openai/gpt-oss-20b","choices":[{"message":{"role":"assistant","content":"Guessing without tools"}}]}`))
		}))
		defer ts.Close()

		metrics := telemetry.NewMetrics()
		client := support.NewOpenAIClient(support.OpenAIConfig{
			Provider: support.ProviderGroq,
			Endpoint: ts.URL,
			APIKey:   "eval-groq-key",
		}, nil)
		rec, out := callSupportAsk(t, env, []support.ChatClient{client}, metrics, actors.customerTok, map[string]any{
			"order_id": onTrackOrder.String(),
			"question": "Status?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "deterministic", out.Provider)
		require.Equal(t, int64(1), metrics.SupportFallbackCount.Load())
		return rec.Code, out.Provider, out.DelayReason
	})

	record(19, "Verifier_NegatedAndFutureProse_Precision", func(t *testing.T) (int, string, string) {
		readyAt := now.Add(-1 * time.Minute)
		orderID := seedEvalOrder(t, env, evalOrderSeed{
			customerID:    actors.customerID,
			restaurantID:  actors.restID,
			status:        domain.OrderStatusReady,
			paymentStatus: domain.PaymentStatusPaid,
			readyAt:       &readyAt,
		})
		stub := &countingClient{
			name: "groq",
			fn: func(_ context.Context, _ string, _ *support.ToolBundle) (support.LLMResult, error) {
				return support.LLMResult{
					Answer:   "Your order is READY and has not been picked up yet; it has not been cancelled and will be delivered in about 12 minutes.",
					Provider: "groq",
				}, nil
			},
		}
		rec, out := callSupportAsk(t, env, []support.ChatClient{stub}, telemetry.NewMetrics(), actors.customerTok, map[string]any{
			"order_id": orderID.String(),
			"question": "When will it arrive?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "groq", out.Provider)
		require.Contains(t, out.Answer, "will be delivered")
		return rec.Code, out.Provider, out.DelayReason
	})

	record(20, "Verifier_ContradictionAndThrottleFallback_Zero5xx", func(t *testing.T) (int, string, string) {
		contradicting := &countingClient{
			name: "groq",
			fn: func(_ context.Context, _ string, _ *support.ToolBundle) (support.LLMResult, error) {
				return support.LLMResult{
					Answer:   "Great news, your order has been delivered already!",
					Provider: "groq",
				}, nil
			},
		}
		var throttledCalls atomic.Int64
		throttledSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			throttledCalls.Add(1)
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate_limit_exceeded"}`))
		}))
		defer throttledSrv.Close()
		throttledGroq := support.NewOpenAIClient(support.OpenAIConfig{
			Provider: support.ProviderGroq,
			Endpoint: throttledSrv.URL,
			APIKey:   "eval-groq-key",
		}, nil)
		timedOut := &countingClient{
			name: "bedrock",
			fn: func(_ context.Context, _ string, _ *support.ToolBundle) (support.LLMResult, error) {
				return support.LLMResult{}, errors.New("context deadline exceeded")
			},
		}

		metrics := telemetry.NewMetrics()
		rec, out := callSupportAsk(t, env, []support.ChatClient{contradicting, throttledGroq, timedOut}, metrics, actors.customerTok, map[string]any{
			"order_id": onTrackOrder.String(),
			"question": "Is my order here?",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "deterministic", out.Provider)
		require.Equal(t, "ACCEPTED", out.Status)
		require.Equal(t, int64(1), contradicting.calls.Load())
		require.Equal(t, int64(1), throttledCalls.Load())
		require.Equal(t, int64(1), timedOut.calls.Load())
		require.Equal(t, int64(1), metrics.SupportFallbackCount.Load())
		return rec.Code, out.Provider, out.DelayReason
	})

	// Print formatted 20-case scorecard.
	passed := 0
	var sb strings.Builder
	sb.WriteString("\n=== GROUNDED AI SUPPORT EVAL SCORECARD ===\n")
	fmt.Fprintf(&sb, "%-4s %-48s %-6s %-6s %-16s %s\n", "#", "CASE", "PASS", "HTTP", "PROVIDER", "REASON/CODE")
	for _, r := range results {
		mark := "FAIL"
		if r.Passed {
			mark = "PASS"
			passed++
		}
		fmt.Fprintf(&sb, "%-4d %-48s %-6s %-6d %-16s %s\n", r.Index, r.Name, mark, r.Status, r.Provider, r.Reason)
	}
	fmt.Fprintf(&sb, "=== SCORE: %d/%d ===\n", passed, len(results))
	t.Log(sb.String())

	require.Len(t, results, 20, "eval suite must contain exactly 20 cases")
	require.Equal(t, 20, passed, "all 20 eval cases must pass")
}
