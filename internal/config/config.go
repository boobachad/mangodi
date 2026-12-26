package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
)

const (
	defaultPort               = "8080"
	minPort                   = 1
	maxPort                   = 65535
	defaultRateLimitAPIRPM    = 600
	defaultAWSRegion          = "ap-south-1"
	defaultBedrockModelID     = "apac.amazon.nova-lite-v1:0"
	defaultLLMChain           = "deterministic"
	minJWTSecretLen           = 32
	defaultAppEnv             = "production"
	devDefaultPlaceholderHash = "93b2b464398b17dbd7235fa39eef52dce6fb8f407a48ac5b3b48e2fb652b91d6"
)

type Config struct {
	AppEnv               string
	Port                 string
	DatabaseURL          string
	RedisURL             string
	JWTSecret            string
	PaymentWebhookSecret string
	EnableEvalHooks      bool
	RateLimitAPIRPM      int
	OriginVerifySecret   string
	LLMChain             []string
	AWSRegion            string
	BedrockModelID       string
	GroqAPIKey           string
}

func Load() (Config, error) {
	enableEval, err := parseBoolEnv("ENABLE_EVAL_HOOKS", false)
	if err != nil {
		return Config{}, err
	}

	rpm, err := parsePositiveIntEnv("RATE_LIMIT_API_RPM", defaultRateLimitAPIRPM)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		AppEnv:               strings.ToLower(envOrDefault("APP_ENV", defaultAppEnv)),
		Port:                 envOrDefault("PORT", defaultPort),
		DatabaseURL:          strings.TrimSpace(os.Getenv("DATABASE_URL")),
		RedisURL:             strings.TrimSpace(os.Getenv("REDIS_URL")),
		JWTSecret:            strings.TrimSpace(os.Getenv("JWT_SECRET")),
		PaymentWebhookSecret: strings.TrimSpace(os.Getenv("PAYMENT_WEBHOOK_SECRET")),
		EnableEvalHooks:      enableEval,
		RateLimitAPIRPM:      rpm,
		OriginVerifySecret:   strings.TrimSpace(os.Getenv("ORIGIN_VERIFY_SECRET")),
		LLMChain:             parseChain(envOrDefault("LLM_CHAIN", defaultLLMChain)),
		AWSRegion:            envOrDefault("AWS_REGION", defaultAWSRegion),
		BedrockModelID:       envOrDefault("BEDROCK_MODEL_ID", defaultBedrockModelID),
		GroqAPIKey:           strings.TrimSpace(os.Getenv("GROQ_API_KEY")),
	}

	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) validate() error {
	port, err := strconv.Atoi(c.Port)
	if err != nil || port < minPort || port > maxPort {
		return fmt.Errorf("PORT must be an integer between %d and %d", minPort, maxPort)
	}
	if err := validateDSN("DATABASE_URL", c.DatabaseURL, "postgres", "postgresql"); err != nil {
		return err
	}
	if err := validateDSN("REDIS_URL", c.RedisURL, "redis", "rediss"); err != nil {
		return err
	}
	return c.validateJWTSecret()
}

// LogValue implements slog.LogValuer so logging a Config never leaks credentials or DSNs.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("app_env", c.AppEnv),
		slog.String("port", c.Port),
		slog.String("database_url", redactSecret(c.DatabaseURL)),
		slog.String("redis_url", redactSecret(c.RedisURL)),
		slog.String("jwt_secret", redactSecret(c.JWTSecret)),
		slog.String("payment_webhook_secret", redactSecret(c.PaymentWebhookSecret)),
		slog.Bool("enable_eval_hooks", c.EnableEvalHooks),
		slog.Int("rate_limit_api_rpm", c.RateLimitAPIRPM),
		slog.String("origin_verify_secret", redactSecret(c.OriginVerifySecret)),
		slog.Any("llm_chain", c.LLMChain),
		slog.String("aws_region", c.AWSRegion),
		slog.String("bedrock_model_id", c.BedrockModelID),
		slog.String("groq_api_key", redactSecret(c.GroqAPIKey)),
	)
}

func redactSecret(val string) string {
	if val == "" {
		return ""
	}
	return "[REDACTED]"
}

func validateDSN(name, raw string, allowedSchemes ...string) error {
	if raw == "" {
		return fmt.Errorf("%s is required", name)
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return fmt.Errorf("%s must be a valid URL with scheme and host", name)
	}
	if slices.Contains(allowedSchemes, strings.ToLower(u.Scheme)) {
		return nil
	}
	return fmt.Errorf("%s must use one of schemes: %s", name, strings.Join(allowedSchemes, ", "))
}

func (c Config) validateJWTSecret() error {
	if c.JWTSecret == "" {
		return errors.New("JWT_SECRET is required")
	}
	if len(c.JWTSecret) < minJWTSecretLen {
		return fmt.Errorf("JWT_SECRET must be at least %d bytes", minJWTSecretLen)
	}
	if c.PaymentWebhookSecret != "" && c.JWTSecret == c.PaymentWebhookSecret {
		return errors.New("JWT_SECRET must not equal PAYMENT_WEBHOOK_SECRET")
	}
	if c.AppEnv != "development" && c.AppEnv != "test" && isDevDefaultPlaceholder(c.JWTSecret) {
		return errors.New("JWT_SECRET must not use the default development secret outside development/test")
	}
	return nil
}

func isDevDefaultPlaceholder(val string) bool {
	sum := sha256.Sum256([]byte(val))
	return hex.EncodeToString(sum[:]) == devDefaultPlaceholderHash
}

func envOrDefault(key, fallback string) string {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return fallback
	}
	return val
}

func parseBoolEnv(key string, fallback bool) (bool, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s must be a valid boolean: %w", key, err)
	}
	return b, nil
}

func parsePositiveIntEnv(key string, fallback int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", key)
	}
	return v, nil
}

func parseChain(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.ToLower(strings.TrimSpace(p))
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return []string{defaultLLMChain}
	}
	return out
}
