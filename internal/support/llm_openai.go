package support

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
)

const (
	ProviderGroq = "groq"

	groqDefaultEndpoint = "https://api.groq.com/openai/v1/chat/completions"
	groqDefaultModel    = "openai/gpt-oss-20b"

	openAIMaxCompletionTokens = 512
	openAIMaxRespBytes        = 256 * 1024
	openAIMaxIdleConnsPerHost = 16
	openAIMaxConnsPerHost     = 32
	openAIDrainBytes          = 4096
)

type OpenAIConfig struct {
	Provider string
	Endpoint string
	Model    string
	APIKey   string
}

type OpenAIClient struct {
	cfg    OpenAIConfig
	http   *http.Client
	logger *slog.Logger
}

func NewOpenAIClient(cfg OpenAIConfig, logger *slog.Logger) *OpenAIClient {
	cfg.Provider = strings.ToLower(strings.TrimSpace(cfg.Provider))
	if cfg.Provider == "" {
		cfg.Provider = ProviderGroq
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = groqDefaultEndpoint
	}
	if cfg.Model == "" {
		cfg.Model = groqDefaultModel
	}
	return &OpenAIClient{
		cfg:    cfg,
		http:   newOpenAIHTTPClient(),
		logger: logger,
	}
}

func newOpenAIHTTPClient() *http.Client {
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok || base == nil {
		base = &http.Transport{}
	}
	tr := base.Clone()
	tr.MaxIdleConnsPerHost = openAIMaxIdleConnsPerHost
	tr.MaxConnsPerHost = openAIMaxConnsPerHost
	tr.ResponseHeaderTimeout = llmRequestTimeout
	return &http.Client{
		Timeout:   llmRequestTimeout,
		Transport: tr,
	}
}

func (c *OpenAIClient) Name() string {
	return c.cfg.Provider
}

type chatRequest struct {
	Model               string        `json:"model"`
	Messages            []chatMessage `json:"messages"`
	Tools               []chatTool    `json:"tools,omitempty"`
	ToolChoice          string        `json:"tool_choice,omitempty"`
	Temperature         *float64      `json:"temperature,omitempty"`
	ReasoningEffort     string        `json:"reasoning_effort,omitempty"`
	IncludeReasoning    *bool         `json:"include_reasoning,omitempty"`
	MaxCompletionTokens int           `json:"max_completion_tokens"`
	Stream              bool          `json:"stream"`
}

type chatMessage struct {
	Role       string         `json:"role"`
	Content    string         `json:"content,omitempty"`
	ToolCallID string         `json:"tool_call_id,omitempty"`
	ToolCalls  []chatToolCall `json:"tool_calls,omitempty"`
}

type chatToolCall struct {
	ID       string           `json:"id"`
	Type     string           `json:"type"`
	Function chatFunctionCall `json:"function"`
}

type chatFunctionCall struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type chatTool struct {
	Type     string       `json:"type"`
	Function chatToolFunc `json:"function"`
}

type chatToolFunc struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

type chatResponse struct {
	Model   string `json:"model"`
	Choices []struct {
		Message chatMessage `json:"message"`
	} `json:"choices"`
}

func (c *OpenAIClient) Ask(ctx context.Context, question string, tools *ToolBundle) (LLMResult, error) {
	if c.cfg.APIKey == "" {
		return LLMResult{}, fmt.Errorf("%s api key is not configured", c.cfg.Provider)
	}

	callCtx, cancel := context.WithTimeout(ctx, llmRequestTimeout)
	defer cancel()

	turn1Msgs := []chatMessage{
		{Role: "system", Content: supportSystemPrompt()},
		{Role: "user", Content: question},
	}

	resp1, err := c.doChat(callCtx, c.buildRequest(turn1Msgs, openAIReadTools(), "required"))
	if err != nil {
		return LLMResult{}, fmt.Errorf("%s turn 1: %w", c.cfg.Provider, err)
	}
	if len(resp1.Choices) == 0 || len(resp1.Choices[0].Message.ToolCalls) == 0 {
		return LLMResult{}, fmt.Errorf("%s turn 1 skipped required tool calls", c.cfg.Provider)
	}

	assistantMsg := resp1.Choices[0].Message
	req2 := c.buildTurn2Request(turn1Msgs, assistantMsg, tools)
	resp2, err := c.doChat(callCtx, req2)
	if err != nil {
		return LLMResult{}, fmt.Errorf("%s turn 2: %w", c.cfg.Provider, err)
	}
	if len(resp2.Choices) == 0 || strings.TrimSpace(resp2.Choices[0].Message.Content) == "" {
		return LLMResult{}, fmt.Errorf("%s turn 2 returned empty answer", c.cfg.Provider)
	}

	modelUsed := resp2.Model
	if modelUsed == "" {
		modelUsed = c.cfg.Model
	}
	answer, reportedStatus, reportedDelay := parseOpenAIAnswer(resp2.Choices[0].Message.Content)
	return LLMResult{
		Answer:              answer,
		ReportedStatus:      reportedStatus,
		ReportedDelayReason: reportedDelay,
		Provider:            c.cfg.Provider,
		Model:               modelUsed,
	}, nil
}

func (c *OpenAIClient) buildTurn2Request(
	turn1Msgs []chatMessage,
	assistantMsg chatMessage,
	tools *ToolBundle,
) chatRequest {
	filtered := make([]chatToolCall, 0, min(len(assistantMsg.ToolCalls), maxTurn1ToolCalls))
	seenTools := make(map[string]struct{}, maxTurn1ToolCalls)
	for _, tc := range assistantMsg.ToolCalls {
		if _, dup := seenTools[tc.Function.Name]; dup {
			continue
		}
		if len(filtered) >= maxTurn1ToolCalls {
			break
		}
		seenTools[tc.Function.Name] = struct{}{}
		filtered = append(filtered, tc)
	}
	normalized := normalizeToolCallIDs(filtered)

	msgs := make([]chatMessage, 0, len(turn1Msgs)+1+len(normalized))
	msgs = append(msgs, turn1Msgs...)
	msgs = append(msgs, chatMessage{
		Role:      "assistant",
		Content:   assistantMsg.Content,
		ToolCalls: normalized,
	})
	for _, tc := range normalized {
		msgs = append(msgs, chatMessage{
			Role:       "tool",
			ToolCallID: tc.ID,
			Content:    tools.Execute(tc.Function.Name),
		})
	}
	return c.buildRequest(msgs, openAIReadTools(), "none")
}

func normalizeToolCallIDs(calls []chatToolCall) []chatToolCall {
	out := make([]chatToolCall, len(calls))
	for i, tc := range calls {
		if tc.ID == "" {
			tc.ID = fmt.Sprintf("call_%d", i+1)
		}
		if tc.Type == "" {
			tc.Type = "function"
		}
		out[i] = tc
	}
	return out
}

func (c *OpenAIClient) buildRequest(msgs []chatMessage, tools []chatTool, toolChoice string) chatRequest {
	temp := 0.01
	incReasoning := false
	return chatRequest{
		Model:               c.cfg.Model,
		Messages:            msgs,
		Tools:               tools,
		ToolChoice:          toolChoice,
		Temperature:         &temp,
		ReasoningEffort:     "low",
		IncludeReasoning:    &incReasoning,
		MaxCompletionTokens: openAIMaxCompletionTokens,
		Stream:              false,
	}
}

func (c *OpenAIClient) doChat(ctx context.Context, payload chatRequest) (chatResponse, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return chatResponse{}, fmt.Errorf("marshal chat request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint, bytes.NewReader(body))
	if err != nil {
		return chatResponse{}, fmt.Errorf("create chat http request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)

	resp, err := c.http.Do(req)
	if err != nil {
		return chatResponse{}, fmt.Errorf("execute chat request: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, openAIDrainBytes))
		_ = resp.Body.Close()
	}()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, openAIMaxRespBytes))
	if err != nil {
		return chatResponse{}, fmt.Errorf("read chat response: %w", err)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return chatResponse{}, &RateLimitError{
			Provider:   c.cfg.Provider,
			StatusCode: resp.StatusCode,
			Body:       truncateErrorText(string(respBytes), maxProviderErrorBytes),
		}
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return chatResponse{}, fmt.Errorf("provider status %d: %s", resp.StatusCode, truncateErrorText(string(respBytes), maxProviderErrorBytes))
	}

	var parsed chatResponse
	if err := json.Unmarshal(respBytes, &parsed); err != nil {
		return chatResponse{}, fmt.Errorf("decode chat response: %w", err)
	}
	if c.logger != nil && parsed.Model != "" {
		c.logger.InfoContext(ctx, "support llm turn completed",
			slog.String("provider", c.cfg.Provider),
			slog.String("model", parsed.Model),
		)
	}
	if len(parsed.Choices) == 0 {
		return chatResponse{}, errors.New("provider returned zero choices")
	}
	return parsed, nil
}

func openAIReadTools() []chatTool {
	emptyParams := map[string]any{
		"type":       "object",
		"properties": map[string]any{},
	}
	makeTool := func(name, desc string) chatTool {
		return chatTool{
			Type: "function",
			Function: chatToolFunc{
				Name:        name,
				Description: desc,
				Parameters:  emptyParams,
			},
		}
	}
	return []chatTool{
		makeTool("get_order_state", "Get authoritative order status, payment status, and delay reason"),
		makeTool("get_dispatch_telemetry", "Get dispatch offer counts and assignment state"),
		makeTool("get_rider_eta", "Get deterministic ETA in seconds and rider coordinates"),
	}
}

func parseOpenAIAnswer(raw string) (string, string, string) {
	trimmed := strings.TrimSpace(raw)
	if !strings.HasPrefix(trimmed, "{") {
		return trimmed, "", ""
	}
	var structured struct {
		Answer              string `json:"answer"`
		ReportedStatus      string `json:"reported_status"`
		ReportedDelayReason string `json:"reported_delay_reason"`
	}
	if err := json.Unmarshal([]byte(trimmed), &structured); err == nil && strings.TrimSpace(structured.Answer) != "" {
		return strings.TrimSpace(structured.Answer),
			strings.TrimSpace(structured.ReportedStatus),
			strings.TrimSpace(structured.ReportedDelayReason)
	}
	return trimmed, "", ""
}
