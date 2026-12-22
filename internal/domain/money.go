package domain

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

const (
	moneyScale       = 100
	minInt64AbsWhole = 92233720368547758
	minInt64AbsFrac  = 8
)

// ParseScaledAmount parses JSON numbers or decimal strings into x100 int64 units
// without float rounding on decimal inputs.
func ParseScaledAmount(raw any) (int64, error) {
	switch v := raw.(type) {
	case json.Number:
		return ParseScaledAmountString(v.String())
	case string:
		return ParseScaledAmountString(v)
	case int:
		return scaleInt64(int64(v))
	case int64:
		return scaleInt64(v)
	case int32:
		return scaleInt64(int64(v))
	case float64:
		return parseFloatAmount(v, 64)
	case float32:
		return parseFloatAmount(float64(v), 32)
	default:
		return 0, NewAppError(422, ErrCodeValidationError, "unsupported amount type")
	}
}

func parseFloatAmount(v float64, bitSize int) (int64, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, NewAppError(422, ErrCodeValidationError, "amount must be a finite number")
	}
	return ParseScaledAmountString(strconv.FormatFloat(v, 'f', -1, bitSize))
}

func scaleInt64(v int64) (int64, error) {
	if v > math.MaxInt64/moneyScale || v < math.MinInt64/moneyScale {
		return 0, NewAppError(422, ErrCodeValidationError, "amount out of range")
	}
	return v * moneyScale, nil
}

func ParseScaledAmountString(s string) (int64, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return 0, NewAppError(422, ErrCodeValidationError, "amount is required")
	}

	neg, body := extractSign(trimmed)
	if body == "" {
		return 0, NewAppError(422, ErrCodeValidationError, "invalid amount format")
	}

	wholeStr, fracStr, err := splitDecimal(body)
	if err != nil {
		return 0, err
	}

	whole, err := parseWholePart(wholeStr)
	if err != nil {
		return 0, err
	}

	frac, err := parseFracPart(fracStr)
	if err != nil {
		return 0, err
	}

	if neg && whole == minInt64AbsWhole && frac == minInt64AbsFrac {
		return math.MinInt64, nil
	}

	if whole > (math.MaxInt64-frac)/moneyScale {
		return 0, NewAppError(422, ErrCodeValidationError, "amount out of range")
	}

	total := whole*moneyScale + frac
	if neg {
		return -total, nil
	}
	return total, nil
}

func extractSign(s string) (bool, string) {
	if strings.HasPrefix(s, "-") {
		return true, s[1:]
	}
	if strings.HasPrefix(s, "+") {
		return false, s[1:]
	}
	return false, s
}

func splitDecimal(body string) (string, string, error) {
	if strings.ContainsAny(body, "eE") {
		return "", "", NewAppError(422, ErrCodeValidationError, "scientific notation not supported for amounts")
	}
	wholeStr, fracStr, hasDot := strings.Cut(body, ".")
	if hasDot && strings.Contains(fracStr, ".") {
		return "", "", NewAppError(422, ErrCodeValidationError, "invalid decimal amount")
	}
	if wholeStr == "" && fracStr == "" {
		return "", "", NewAppError(422, ErrCodeValidationError, "invalid decimal amount")
	}
	return wholeStr, fracStr, nil
}

func parseWholePart(wholeStr string) (int64, error) {
	if wholeStr == "" {
		return 0, nil
	}
	if !isAllDigits(wholeStr) {
		return 0, NewAppError(422, ErrCodeValidationError, "invalid amount digits")
	}
	v, err := strconv.ParseInt(wholeStr, 10, 64)
	if err != nil {
		return 0, NewAppError(422, ErrCodeValidationError, "amount out of range")
	}
	return v, nil
}

func parseFracPart(fracStr string) (int64, error) {
	if fracStr == "" {
		return 0, nil
	}
	if !isAllDigits(fracStr) {
		return 0, NewAppError(422, ErrCodeValidationError, "invalid fractional amount digits")
	}
	trimmed := strings.TrimRight(fracStr, "0")
	if len(trimmed) > 2 {
		return 0, NewAppError(422, ErrCodeValidationError, "amount supports at most 2 decimal places")
	}
	if trimmed == "" {
		return 0, nil
	}
	if len(trimmed) == 1 {
		trimmed += "0"
	}
	v, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return 0, NewAppError(422, ErrCodeValidationError, "invalid fractional amount")
	}
	return v, nil
}

func isAllDigits(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// ScaledAmountString formats an x100 int64 without unnecessary trailing zeros.
func ScaledAmountString(scaled int64) string {
	neg := scaled < 0
	// Dividing before negating is overflow-safe for math.MinInt64 without int64->uint64 casts.
	whole := scaled / moneyScale
	frac := scaled % moneyScale
	if neg {
		whole = -whole
		frac = -frac
	}

	var sb strings.Builder
	if neg {
		sb.WriteByte('-')
	}
	sb.WriteString(strconv.FormatInt(whole, 10))
	if frac != 0 {
		sb.WriteByte('.')
		if frac%10 == 0 {
			sb.WriteString(strconv.FormatInt(frac/10, 10))
		} else {
			fmt.Fprintf(&sb, "%02d", frac)
		}
	}
	return sb.String()
}

// FormatScaledAmount returns a json.Number so API responses marshal amounts unquoted.
func FormatScaledAmount(scaled int64) json.Number {
	return json.Number(ScaledAmountString(scaled))
}
