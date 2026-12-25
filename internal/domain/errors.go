package domain

import "errors"

type ErrorCode string

const (
	ErrCodeBadRequest              ErrorCode = "BAD_REQUEST"
	ErrCodeUnauthorized            ErrorCode = "UNAUTHORIZED"
	ErrCodeForbidden               ErrorCode = "FORBIDDEN"
	ErrCodeNotFound                ErrorCode = "NOT_FOUND"
	ErrCodeMethodNotAllowed        ErrorCode = "METHOD_NOT_ALLOWED"
	ErrCodeConflict                ErrorCode = "CONFLICT"
	ErrCodePaymentRequired         ErrorCode = "PAYMENT_REQUIRED"
	ErrCodeOfferExpired            ErrorCode = "OFFER_EXPIRED"
	ErrCodeOrderAlreadyAssigned    ErrorCode = "ORDER_ALREADY_ASSIGNED"
	ErrCodeRiderAtCapacity         ErrorCode = "RIDER_AT_CAPACITY"
	ErrCodeInvalidStateTransition  ErrorCode = "INVALID_STATE_TRANSITION"
	ErrCodeIdempotencyMismatch     ErrorCode = "IDEMPOTENCY_MISMATCH"
	ErrCodeWebhookTimestampExpired ErrorCode = "WEBHOOK_TIMESTAMP_EXPIRED"
	ErrCodeValidationError         ErrorCode = "VALIDATION_ERROR"
	ErrCodePayloadTooLarge         ErrorCode = "PAYLOAD_TOO_LARGE"
	ErrCodeRateLimited             ErrorCode = "RATE_LIMITED"
	ErrCodeServiceUnavailable      ErrorCode = "SERVICE_UNAVAILABLE"
	ErrCodeInternalError           ErrorCode = "INTERNAL_ERROR"
)

// Error lets ErrorCode constants be matched as sentinel errors with errors.Is.
func (c ErrorCode) Error() string {
	return string(c)
}

type AppError struct {
	Status  int
	Code    ErrorCode
	Message string
	Details []string
	Cause   error
}

// NewAppError builds an AppError, initializing Details to an empty slice when none are passed.
func NewAppError(status int, code ErrorCode, message string, details ...string) *AppError {
	d := details
	if d == nil {
		d = make([]string, 0)
	}
	return &AppError{
		Status:  status,
		Code:    code,
		Message: message,
		Details: d,
	}
}

func WrapAppError(status int, code ErrorCode, message string, cause error) *AppError {
	return &AppError{
		Status:  status,
		Code:    code,
		Message: message,
		Details: make([]string, 0),
		Cause:   cause,
	}
}

func (e *AppError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return string(e.Code)
}

func (e *AppError) Unwrap() error {
	return e.Cause
}

// Is allows errors.Is(err, domain.ErrCodeNotFound) checks against AppError.
func (e *AppError) Is(target error) bool {
	if code, ok := target.(ErrorCode); ok {
		return e.Code == code
	}
	return false
}

func AsAppError(err error) (*AppError, bool) {
	return errors.AsType[*AppError](err)
}
