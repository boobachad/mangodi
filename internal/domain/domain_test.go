package domain_test

import (
	"encoding/json"
	"math"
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
		{name: "float32 two decimals", input: float32(19.99), expected: 1999, jsonNum: "19.99"},
		{name: "string two decimals", input: "250.05", expected: 25005, jsonNum: "250.05"},
		{name: "string trailing zeros", input: "250.500", expected: 25050, jsonNum: "250.5"},
		{name: "string whitespace", input: " 12.50 ", expected: 1250, jsonNum: "12.5"},
		{name: "string plus sign", input: "+10.5", expected: 1050, jsonNum: "10.5"},
		{name: "string leading dot", input: ".5", expected: 50, jsonNum: "0.5"},
		{name: "string trailing dot", input: "5.", expected: 500, jsonNum: "5"},
		{name: "string negative zero", input: "-0.00", expected: 0, jsonNum: "0"},
		{name: "json number", input: json.Number("1234.50"), expected: 123450, jsonNum: "1234.5"},
		{name: "small cent", input: "0.01", expected: 1, jsonNum: "0.01"},
		{name: "zero", input: "0.00", expected: 0, jsonNum: "0"},
		{name: "negative", input: "-10.50", expected: -1050, jsonNum: "-10.5"},
		{name: "min int64 round trip", input: "-92233720368547758.08", expected: math.MinInt64, jsonNum: "-92233720368547758.08"},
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

func TestParseScaledAmountRejectsInvalid(t *testing.T) {
	t.Parallel()

	invalid := []any{
		"",
		"abc",
		"12.345",
		"1e5",
		json.Number("1e5"),
		json.Number("12.345"),
		"12.3.4",
		int64(math.MaxInt64),
		int64(math.MinInt64),
		"92233720368547758.08",
		"-92233720368547758.09",
		"9223372036854775808",
		math.NaN(),
		math.Inf(1),
		math.Inf(-1),
		struct{}{},
	}

	for _, v := range invalid {
		_, err := domain.ParseScaledAmount(v)
		require.ErrorIs(t, err, domain.ErrCodeValidationError)
	}
}

func TestScaledAmountStringEdgeCases(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "-0.05", domain.ScaledAmountString(-5))
	assert.Equal(t, "0.05", domain.ScaledAmountString(5))
	assert.Equal(t, "0.5", domain.ScaledAmountString(50))
	assert.Equal(t, "1.05", domain.ScaledAmountString(105))
	assert.Equal(t, "-92233720368547758.08", domain.ScaledAmountString(math.MinInt64))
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
