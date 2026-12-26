package support

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/document"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const (
	ProviderBedrock = "bedrock"

	defaultBedrockModel   = "apac.amazon.nova-lite-v1:0"
	novaMinimumTemp       = float32(0.00001)
	bedrockMaxOutputToken = int32(512)
)

type ConverseAPI interface {
	Converse(ctx context.Context, params *bedrockruntime.ConverseInput, optFns ...func(*bedrockruntime.Options)) (*bedrockruntime.ConverseOutput, error)
}

type BedrockClient struct {
	api     ConverseAPI
	modelID string
	logger  *slog.Logger
}

// NewBedrockClient initializes a Bedrock Converse client using EC2 IAM Role credentials
// with WithRetryMaxAttempts(1) so SDK retry backoff never delays circuit-breaker failover.
func NewBedrockClient(ctx context.Context, region, modelID string, logger *slog.Logger) (*BedrockClient, error) {
	cfg, err := awsconfig.LoadDefaultConfig(
		ctx,
		awsconfig.WithRegion(region),
		awsconfig.WithRetryMaxAttempts(1),
	)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}
	return NewBedrockClientWithAPI(bedrockruntime.NewFromConfig(cfg), modelID, logger), nil
}

func NewBedrockClientWithAPI(api ConverseAPI, modelID string, logger *slog.Logger) *BedrockClient {
	if modelID == "" {
		modelID = defaultBedrockModel
	}
	return &BedrockClient{
		api:     api,
		modelID: modelID,
		logger:  logger,
	}
}

func (c *BedrockClient) Name() string {
	return ProviderBedrock
}

func (c *BedrockClient) Ask(ctx context.Context, question string, tools *ToolBundle) (LLMResult, error) {
	return c.askModel(ctx, c.modelID, question, tools)
}

func (c *BedrockClient) askModel(ctx context.Context, modelID, question string, tools *ToolBundle) (LLMResult, error) {
	callCtx, cancel := context.WithTimeout(ctx, llmRequestTimeout)
	defer cancel()

	userMsg := types.Message{
		Role:    types.ConversationRoleUser,
		Content: []types.ContentBlock{&types.ContentBlockMemberText{Value: question}},
	}

	turn1Out, err := c.api.Converse(callCtx, &bedrockruntime.ConverseInput{
		ModelId: aws.String(modelID),
		System:  []types.SystemContentBlock{&types.SystemContentBlockMemberText{Value: supportSystemPrompt()}},
		Messages: []types.Message{
			userMsg,
		},
		InferenceConfig: &types.InferenceConfiguration{
			MaxTokens:   aws.Int32(bedrockMaxOutputToken),
			Temperature: aws.Float32(novaMinimumTemp),
		},
		ToolConfig: &types.ToolConfiguration{
			Tools:      bedrockReadTools(),
			ToolChoice: &types.ToolChoiceMemberAny{Value: types.AnyToolChoice{}},
		},
	})
	if err != nil {
		return LLMResult{}, wrapBedrockError("bedrock turn 1 converse", err)
	}

	assistantMsg, toolResults, err := runBedrockToolUses(turn1Out, tools)
	if err != nil {
		return LLMResult{}, err
	}

	turn2Out, err := c.api.Converse(callCtx, &bedrockruntime.ConverseInput{
		ModelId: aws.String(modelID),
		System:  []types.SystemContentBlock{&types.SystemContentBlockMemberText{Value: supportSystemPrompt()}},
		Messages: []types.Message{
			userMsg,
			assistantMsg,
			{Role: types.ConversationRoleUser, Content: toolResults},
		},
		InferenceConfig: &types.InferenceConfiguration{
			MaxTokens:   aws.Int32(bedrockMaxOutputToken),
			Temperature: aws.Float32(novaMinimumTemp),
		},
		ToolConfig: &types.ToolConfiguration{
			Tools:      []types.Tool{bedrockSubmitTool()},
			ToolChoice: &types.ToolChoiceMemberTool{Value: types.SpecificToolChoice{Name: aws.String("submit_support_answer")}},
		},
	})
	if err != nil {
		return LLMResult{}, wrapBedrockError("bedrock turn 2 converse", err)
	}

	return extractBedrockSubmittedAnswer(turn2Out, modelID)
}

func runBedrockToolUses(out *bedrockruntime.ConverseOutput, tools *ToolBundle) (types.Message, []types.ContentBlock, error) {
	if out == nil || out.Output == nil {
		return types.Message{}, nil, errors.New("bedrock turn 1 returned nil output")
	}
	msgMember, ok := out.Output.(*types.ConverseOutputMemberMessage)
	if !ok {
		return types.Message{}, nil, errors.New("bedrock turn 1 returned no assistant message")
	}

	filteredContent := make([]types.ContentBlock, 0, min(len(msgMember.Value.Content), maxTurn1ToolCalls))
	results := make([]types.ContentBlock, 0, maxTurn1ToolCalls)
	seenTools := make(map[string]struct{}, maxTurn1ToolCalls)
	for _, block := range msgMember.Value.Content {
		tu, ok := block.(*types.ContentBlockMemberToolUse)
		if !ok {
			continue
		}
		name := aws.ToString(tu.Value.Name)
		if _, dup := seenTools[name]; dup {
			continue
		}
		if len(results) >= maxTurn1ToolCalls {
			break
		}
		seenTools[name] = struct{}{}
		filteredContent = append(filteredContent, block)
		output := tools.Execute(name)
		results = append(results, &types.ContentBlockMemberToolResult{
			Value: types.ToolResultBlock{
				ToolUseId: tu.Value.ToolUseId,
				Content: []types.ToolResultContentBlock{
					&types.ToolResultContentBlockMemberText{Value: output},
				},
			},
		})
	}
	if len(results) == 0 {
		return types.Message{}, nil, errors.New("bedrock turn 1 produced no tool calls")
	}
	assistantMsg := types.Message{
		Role:    msgMember.Value.Role,
		Content: filteredContent,
	}
	return assistantMsg, results, nil
}

func extractBedrockSubmittedAnswer(out *bedrockruntime.ConverseOutput, modelID string) (LLMResult, error) {
	if out == nil || out.Output == nil {
		return LLMResult{}, errors.New("bedrock turn 2 returned nil output")
	}
	msgMember, ok := out.Output.(*types.ConverseOutputMemberMessage)
	if !ok {
		return LLMResult{}, errors.New("bedrock turn 2 returned no assistant message")
	}

	for _, block := range msgMember.Value.Content {
		tu, ok := block.(*types.ContentBlockMemberToolUse)
		if !ok || aws.ToString(tu.Value.Name) != "submit_support_answer" {
			continue
		}
		if tu.Value.Input == nil {
			return LLMResult{}, errors.New("bedrock turn 2 submit_support_answer returned nil input")
		}
		rawDoc, err := tu.Value.Input.MarshalSmithyDocument()
		if err != nil {
			return LLMResult{}, fmt.Errorf("marshal submit_support_answer document: %w", err)
		}
		var payload struct {
			ReportedStatus      string `json:"reported_status"`
			ReportedDelayReason string `json:"reported_delay_reason"`
			Answer              string `json:"answer"`
		}
		if err := json.Unmarshal(rawDoc, &payload); err != nil {
			return LLMResult{}, fmt.Errorf("unmarshal submit_support_answer: %w", err)
		}
		return LLMResult{
			Answer:              payload.Answer,
			ReportedStatus:      payload.ReportedStatus,
			ReportedDelayReason: payload.ReportedDelayReason,
			Provider:            ProviderBedrock,
			Model:               modelID,
		}, nil
	}
	return LLMResult{}, errors.New("bedrock turn 2 did not invoke submit_support_answer")
}

func bedrockReadTools() []types.Tool {
	emptySchema := document.NewLazyDocument(map[string]any{
		"type":       "object",
		"properties": map[string]any{},
	})
	makeTool := func(name, desc string) types.Tool {
		return &types.ToolMemberToolSpec{
			Value: types.ToolSpecification{
				Name:        aws.String(name),
				Description: aws.String(desc),
				InputSchema: &types.ToolInputSchemaMemberJson{Value: emptySchema},
			},
		}
	}
	return []types.Tool{
		makeTool("get_order_state", "Get authoritative order status, payment status, and delay reason"),
		makeTool("get_dispatch_telemetry", "Get dispatch offer counts and assignment state"),
		makeTool("get_rider_eta", "Get deterministic ETA in seconds and rider coordinates"),
	}
}

func bedrockSubmitTool() types.Tool {
	schema := document.NewLazyDocument(map[string]any{
		"type": "object",
		"properties": map[string]any{
			"reported_status":       map[string]any{"type": "string"},
			"reported_delay_reason": map[string]any{"type": "string"},
			"answer":                map[string]any{"type": "string"},
		},
		"required": []string{"reported_status", "reported_delay_reason", "answer"},
	})
	return &types.ToolMemberToolSpec{
		Value: types.ToolSpecification{
			Name:        aws.String("submit_support_answer"),
			Description: aws.String("Submit the grounded final support answer"),
			InputSchema: &types.ToolInputSchemaMemberJson{Value: schema},
		},
	}
}

func wrapBedrockError(op string, err error) error {
	if _, ok := errors.AsType[*types.ThrottlingException](err); ok {
		return &RateLimitError{
			Provider:   ProviderBedrock,
			StatusCode: http.StatusTooManyRequests,
			Body:       truncateErrorText(err.Error(), maxProviderErrorBytes),
		}
	}
	if httpErr, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && httpErr.HTTPStatusCode() == http.StatusTooManyRequests {
		return &RateLimitError{
			Provider:   ProviderBedrock,
			StatusCode: http.StatusTooManyRequests,
			Body:       truncateErrorText(err.Error(), maxProviderErrorBytes),
		}
	}
	return fmt.Errorf("%s: %w", op, err)
}
