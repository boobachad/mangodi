package auth_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/auth"
)

func TestNewService_RejectsShortSecret(t *testing.T) {
	_, err := auth.NewService("short_secret_under_32_bytes")
	require.Error(t, err)

	svc, err := auth.NewService("valid_secret_at_least_32_bytes!!")
	require.NoError(t, err)
	require.NotNil(t, svc)
}
