package domain_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/domain"
)

func TestAppErrorMatching(t *testing.T) {
	t.Parallel()

	err := domain.NewAppError(422, domain.ErrCodeValidationError, "invalid payload")
	require.ErrorIs(t, err, domain.ErrCodeValidationError)
	require.NotErrorIs(t, err, domain.ErrCodeNotFound)

	appErr, ok := domain.AsAppError(err)
	require.True(t, ok)
	assert.Equal(t, 422, appErr.Status)
	assert.Equal(t, domain.ErrCodeValidationError, appErr.Code)
	assert.NotNil(t, appErr.Details)
}
