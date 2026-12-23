package config_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/config"
)

func TestLoadRejectsShortOrDuplicateJWTSecret(t *testing.T) {
	t.Setenv("PORT", "8080")
	t.Setenv("DATABASE_URL", testDBURL)
	t.Setenv("REDIS_URL", testRedisURL)

	// RFC 7518 §3.2 requires >= 32 bytes.
	t.Setenv("JWT_SECRET", "too_short_secret_31_bytes_12345")
	_, err := config.Load()
	require.ErrorContains(t, err, "JWT_SECRET must be at least 32 bytes")

	const shared = "shared_secret_that_is_at_least_32_bytes_long"
	t.Setenv("JWT_SECRET", shared)
	t.Setenv("PAYMENT_WEBHOOK_SECRET", shared)
	_, err = config.Load()
	require.ErrorContains(t, err, "JWT_SECRET must not equal PAYMENT_WEBHOOK_SECRET")

	t.Setenv("JWT_SECRET", "distinct_jwt_secret_at_least_32_bytes_long")
	t.Setenv("PAYMENT_WEBHOOK_SECRET", "whsec_test_webhook_secret")
	_, err = config.Load()
	require.NoError(t, err)
}

func TestLoadRejectsDefaultDevJWTSecretOutsideDevTest(t *testing.T) {
	const devDefault = "dev_local_jwt_secret_change_me_32b"
	t.Setenv("PORT", "8080")
	t.Setenv("DATABASE_URL", testDBURL)
	t.Setenv("REDIS_URL", testRedisURL)
	t.Setenv("JWT_SECRET", devDefault)
	t.Setenv("PAYMENT_WEBHOOK_SECRET", "whsec_test_webhook_secret")

	t.Setenv("APP_ENV", "")
	_, err := config.Load()
	require.ErrorContains(t, err, "JWT_SECRET must not use the default development secret outside development/test")

	t.Setenv("APP_ENV", "production")
	_, err = config.Load()
	require.ErrorContains(t, err, "JWT_SECRET must not use the default development secret outside development/test")

	for _, env := range []string{"development", "test", "DEVELOPMENT"} {
		t.Setenv("APP_ENV", env)
		cfg, loadErr := config.Load()
		require.NoError(t, loadErr, "default dev JWT_SECRET should be allowed in APP_ENV=%s", env)
		require.Equal(t, strings.ToLower(env), cfg.AppEnv)
	}
}
