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

func TestCalculateETAPhases(t *testing.T) {
	t.Parallel()

	// Exact 0.01 deg latitude at equator/Bengaluru ~ 1.11195 km.
	// Golden travel_sec = round((1.111949266 * 1.3 / 20.0) * 3600) = round(260.196) = 260s.
	rest := domain.Coords{Lat: 12.9716, Lng: 77.5946}
	dropoff := domain.Coords{Lat: 12.9816, Lng: 77.5946}
	riderNear := domain.Coords{Lat: 12.9616, Lng: 77.5946}

	dist := domain.HaversineKM(rest, dropoff)
	assert.InDelta(t, 1.11195, dist, 0.002)
	assert.Equal(t, 260, domain.TravelSeconds(dist))

	// PLACED: remaining_prep(600) + avg_first_mile(300) + handover(120) + last_mile(260) = 1280
	assert.Equal(t, 1280, domain.CalculateETA(domain.ETAInput{
		Status:               domain.OrderStatusPlaced,
		RemainingPrepSeconds: 600,
		Restaurant:           rest,
		Dropoff:              dropoff,
	}))

	// READY unassigned: 300 + 120 + 260 = 680
	assert.Equal(t, 680, domain.CalculateETA(domain.ETAInput{
		Status:     domain.OrderStatusReady,
		HasRider:   false,
		Restaurant: rest,
		Dropoff:    dropoff,
	}))

	// READY assigned: max(prep=100, first_mile=260) + 120 + 260 = 640
	assert.Equal(t, 640, domain.CalculateETA(domain.ETAInput{
		Status:               domain.OrderStatusReady,
		HasRider:             true,
		RemainingPrepSeconds: 100,
		Restaurant:           rest,
		Dropoff:              dropoff,
		Rider:                &riderNear,
	}))

	// PICKED_UP: last_mile(rider, dropoff) ~ 2.2239 km -> round(520.39) = 520
	assert.Equal(t, 520, domain.CalculateETA(domain.ETAInput{
		Status:     domain.OrderStatusPickedUp,
		HasRider:   true,
		Restaurant: rest,
		Dropoff:    dropoff,
		Rider:      &riderNear,
	}))

	// DELIVERED & CANCELLED: 0
	assert.Equal(t, 0, domain.CalculateETA(domain.ETAInput{
		Status:     domain.OrderStatusDelivered,
		Restaurant: rest,
		Dropoff:    dropoff,
	}))
	assert.Equal(t, 0, domain.CalculateETA(domain.ETAInput{
		Status:     domain.OrderStatusCancelled,
		Restaurant: rest,
		Dropoff:    dropoff,
	}))
}
