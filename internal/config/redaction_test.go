package config_test

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/config"
)

func TestConfigLogValueRedactsAllSecrets(t *testing.T) {
	t.Parallel()

	cfg := config.Config{
		AppEnv:               "production",
		Port:                 "8080",
		DatabaseURL:          "postgres://user:super_db_pass@db.internal:5432/tomato",
		RedisURL:             "redis://:super_redis_pass@redis.internal:6379/0",
		JWTSecret:            "super_jwt_secret_value_32_bytes_min",
		PaymentWebhookSecret: "whsec_super_secret_value",
		OriginVerifySecret:   "origin_verify_secret_val",
		GroqAPIKey:           "gsk_super_secret_groq_key",
		AWSRegion:            "ap-south-1",
	}

	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	logger.Info("loaded config", slog.Any("config", cfg))

	out := buf.String()
	for _, secret := range []string{
		"super_db_pass",
		"super_redis_pass",
		"super_jwt_secret_value_32_bytes_min",
		"whsec_super_secret_value",
		"origin_verify_secret_val",
		"gsk_super_secret_groq_key",
	} {
		assert.NotContains(t, out, secret)
	}
	assert.Contains(t, out, "[REDACTED]")
	assert.Contains(t, out, "production")
	assert.Contains(t, out, "ap-south-1")
}

func TestConfigLoadRejectsInvalidDSNSchemesWithoutLeakingPassword(t *testing.T) {
	t.Setenv("APP_ENV", "test")
	t.Setenv("JWT_SECRET", "a-valid-test-secret-at-least-32-bytes")
	t.Setenv("DATABASE_URL", "http://user:leaked_db_pass@localhost:5432/tomato")
	t.Setenv("REDIS_URL", "redis://localhost:6379/0")

	_, err := config.Load()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "DATABASE_URL")
	assert.NotContains(t, err.Error(), "leaked_db_pass")

	t.Setenv("DATABASE_URL", "postgres://user:pass@localhost:5432/tomato")
	t.Setenv("REDIS_URL", "http://user:leaked_redis_pass@localhost:6379/0")
	_, err = config.Load()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "REDIS_URL")
	assert.NotContains(t, err.Error(), "leaked_redis_pass")
}
