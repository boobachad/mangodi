package domain_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/domain"
)

func TestParseScaledAmountAndFormatJSONNumber(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		input    any
		expected int64
		jsonNum  string
	}{
		{name: "int whole", input: 250, expected: 25000, jsonNum: "250"},
		{name: "int64 whole", input: int64(99), expected: 9900, jsonNum: "99"},
		{name: "float64 one decimal", input: 250.5, expected: 25050, jsonNum: "250.5"},
		{name: "float64 two decimals", input: 19.99, expected: 1999, jsonNum: "19.99"},
		{name: "string two decimals", input: "250.05", expected: 25005, jsonNum: "250.05"},
		{name: "string whitespace", input: " 12.50 ", expected: 1250, jsonNum: "12.5"},
		{name: "json number", input: json.Number("1234.50"), expected: 123450, jsonNum: "1234.5"},
		{name: "zero", input: "0.00", expected: 0, jsonNum: "0"},
		{name: "negative", input: "-10.50", expected: -1050, jsonNum: "-10.5"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := domain.ParseScaledAmount(tc.input)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, got)

			payload := struct {
				Total json.Number `json:"total"`
			}{
				Total: domain.FormatScaledAmount(got),
			}
			raw, err := json.Marshal(payload)
			require.NoError(t, err)
			assert.Equal(t, `{"total":`+tc.jsonNum+`}`, string(raw))
		})
	}
}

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
