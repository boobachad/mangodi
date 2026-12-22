package domain

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

const moneyScale = 100

// ParseScaledAmount parses JSON numbers or decimal strings into x100 int64 units
// without float rounding on decimal inputs.
func ParseScaledAmount(raw any) (int64, error) {
	switch v := raw.(type) {
	case json.Number:
		return ParseScaledAmountString(v.String())
	case string:
		return ParseScaledAmountString(v)
	case int:
		return int64(v) * moneyScale, nil
	case int64:
		return v * moneyScale, nil
	case int32:
		return int64(v) * moneyScale, nil
	case float64:
		return ParseScaledAmountString(strconv.FormatFloat(v, 'f', -1, 64))
	case float32:
		return ParseScaledAmountString(strconv.FormatFloat(float64(v), 'f', -1, 32))
	default:
		return 0, NewAppError(422, ErrCodeValidationError, "unsupported amount type")
	}
}

func ParseScaledAmountString(s string) (int64, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return 0, NewAppError(422, ErrCodeValidationError, "amount is required")
	}

	neg := false
	body := trimmed
	if strings.HasPrefix(body, "-") {
		neg = true
		body = body[1:]
	} else if strings.HasPrefix(body, "+") {
		body = body[1:]
	}
	if body == "" {
		return 0, NewAppError(422, ErrCodeValidationError, "invalid amount format")
	}

	wholeStr, fracStr, hasDot := strings.Cut(body, ".")
	if hasDot && strings.Contains(fracStr, ".") {
		return 0, NewAppError(422, ErrCodeValidationError, "invalid decimal amount")
	}
	if wholeStr == "" && fracStr == "" {
		return 0, NewAppError(422, ErrCodeValidationError, "invalid decimal amount")
	}

	var whole int64
	if wholeStr != "" {
		v, err := strconv.ParseInt(wholeStr, 10, 64)
		if err != nil {
			return 0, NewAppError(422, ErrCodeValidationError, "invalid amount digits")
		}
		whole = v
	}

	var frac int64
	if fracStr != "" {
		if len(fracStr) > 2 {
			return 0, NewAppError(422, ErrCodeValidationError, "amount supports at most 2 decimal places")
		}
		if len(fracStr) == 1 {
			fracStr += "0"
		}
		v, err := strconv.ParseInt(fracStr, 10, 64)
		if err != nil {
			return 0, NewAppError(422, ErrCodeValidationError, "invalid fractional amount")
		}
		frac = v
	}

	total := whole*moneyScale + frac
	if neg {
		return -total, nil
	}
	return total, nil
}

// ScaledAmountString formats an x100 int64 without unnecessary trailing zeros.
func ScaledAmountString(scaled int64) string {
	neg := scaled < 0
	if neg {
		scaled = -scaled
	}
	whole := scaled / moneyScale
	frac := scaled % moneyScale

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
