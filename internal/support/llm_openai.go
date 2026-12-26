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
		http:   &http.Client{Timeout: llmRequestTimeout},
		logger: logger,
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
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return chatResponse{}, fmt.Errorf("provider status %d: %s", resp.StatusCode, strings.TrimSpace(string(respBytes)))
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

func (c *OpenAIClient) Ask(ctx context.Context, question string, _ *ToolBundle) (LLMResult, error) {
	msgs := []chatMessage{
		{Role: "system", Content: supportSystemPrompt()},
		{Role: "user", Content: question},
	}
	resp, err := c.doChat(ctx, c.buildRequest(msgs, nil, ""))
	if err != nil {
		return LLMResult{}, err
	}
	if len(resp.Choices) == 0 {
		return LLMResult{}, errors.New("openai-compat returned empty choices")
	}
	return LLMResult{Answer: strings.TrimSpace(resp.Choices[0].Message.Content)}, nil
}
