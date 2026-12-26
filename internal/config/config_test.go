package config_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/config"
)

const (
	testDBURL    = "postgres://tomato:tomato_dev_password@127.0.0.1:5432/tomato?sslmode=disable"
	testRedisURL = "redis://127.0.0.1:6379/0"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("APP_ENV", "")
	t.Setenv("PORT", "")
	t.Setenv("DATABASE_URL", testDBURL)
	t.Setenv("REDIS_URL", testRedisURL)
	t.Setenv("JWT_SECRET", "test_jwt_secret_at_least_32_bytes_long")
	t.Setenv("ENABLE_EVAL_HOOKS", "")
	t.Setenv("RATE_LIMIT_API_RPM", "")
	t.Setenv("ORIGIN_VERIFY_SECRET", "")
	t.Setenv("LLM_CHAIN", "")

	cfg, err := config.Load()
	require.NoError(t, err)
	assert.Equal(t, "production", cfg.AppEnv)
	assert.Equal(t, "8080", cfg.Port)
	assert.False(t, cfg.EnableEvalHooks)
	assert.Equal(t, 600, cfg.RateLimitAPIRPM)
	assert.Empty(t, cfg.OriginVerifySecret)
	assert.Equal(t, []string{"deterministic"}, cfg.LLMChain)
	assert.Equal(t, "ap-south-1", cfg.AWSRegion)
	assert.Equal(t, "apac.amazon.nova-lite-v1:0", cfg.BedrockModelID)
}

func TestLoadRequiresCoreEnvVarsAndValidTypes(t *testing.T) {
	setValidBase := func(t *testing.T) {
		t.Helper()
		t.Setenv("PORT", "8080")
		t.Setenv("DATABASE_URL", testDBURL)
		t.Setenv("REDIS_URL", testRedisURL)
		t.Setenv("JWT_SECRET", "test_jwt_secret_at_least_32_bytes_long")
		t.Setenv("RATE_LIMIT_API_RPM", "600")
		t.Setenv("ENABLE_EVAL_HOOKS", "false")
	}

	t.Run("missing DATABASE_URL", func(t *testing.T) {
		setValidBase(t)
		t.Setenv("DATABASE_URL", "")
		_, err := config.Load()
		require.ErrorContains(t, err, "DATABASE_URL is required")
	})
	t.Run("missing JWT_SECRET", func(t *testing.T) {
		setValidBase(t)
		t.Setenv("JWT_SECRET", "")
		_, err := config.Load()
		require.ErrorContains(t, err, "JWT_SECRET is required")
	})
	t.Run("invalid ENABLE_EVAL_HOOKS", func(t *testing.T) {
		setValidBase(t)
		t.Setenv("ENABLE_EVAL_HOOKS", "ture")
		_, err := config.Load()
		require.ErrorContains(t, err, "ENABLE_EVAL_HOOKS must be a valid boolean")
	})
	t.Run("invalid RATE_LIMIT_API_RPM", func(t *testing.T) {
		setValidBase(t)
		t.Setenv("RATE_LIMIT_API_RPM", "0")
		_, err := config.Load()
		require.ErrorContains(t, err, "RATE_LIMIT_API_RPM must be a positive integer")
	})
	for _, badPort := range []string{"0", "70000", "abc"} {
		t.Run("invalid PORT "+badPort, func(t *testing.T) {
			setValidBase(t)
			t.Setenv("PORT", badPort)
			_, err := config.Load()
			require.ErrorContains(t, err, "PORT must be an integer between 1 and 65535")
		})
	}
}

func TestLoadParsesLLMChain(t *testing.T) {
	t.Setenv("PORT", "8080")
	t.Setenv("DATABASE_URL", testDBURL)
	t.Setenv("REDIS_URL", testRedisURL)
	t.Setenv("JWT_SECRET", "test_jwt_secret_at_least_32_bytes_long")
	t.Setenv("LLM_CHAIN", " Bedrock , groq ")
	t.Setenv("ENABLE_EVAL_HOOKS", "true")

	cfg, err := config.Load()
	require.NoError(t, err)
	assert.True(t, cfg.EnableEvalHooks)
	assert.Equal(t, []string{"bedrock", "groq"}, cfg.LLMChain)
}
