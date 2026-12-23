package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/danielgtaylor/huma/v2"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/telemetry"
)

type ErrorBody struct {
	Code    string   `json:"code"`
	Message string   `json:"message"`
	Details []string `json:"details"`
}

// APIError implements huma.StatusError and serializes as {"error":{"code","message","details":[]}}.
type APIError struct {
	status int
	Err    ErrorBody `json:"error"`
}

func (e *APIError) GetStatus() int {
	return e.status
}

func (e *APIError) Error() string {
	return e.Err.Message
}

// NewAPIError ensures Details is non-nil so JSON encodes [] instead of null.
func NewAPIError(status int, code domain.ErrorCode, message string, details ...string) *APIError {
	d := details
	if d == nil {
		d = make([]string, 0)
	}
	return &APIError{
		status: status,
		Err: ErrorBody{
			Code:    string(code),
			Message: message,
			Details: d,
		},
	}
}

var (
	registerErrorHandlersOnce sync.Once
	errorHandlerLogger        atomic.Pointer[slog.Logger]
)

// RegisterErrorHandlers overrides huma.NewError* and must run before registering routes.
func RegisterErrorHandlers(logger *slog.Logger) {
	errorHandlerLogger.Store(logger)
	registerErrorHandlersOnce.Do(func() {
		huma.NewError = func(status int, msg string, errs ...error) huma.StatusError {
			return buildAPIErrorWithLog(func(err error) {
				logInternalError(context.Background(), errorHandlerLogger.Load(), err)
			}, status, msg, errs...)
		}

		huma.NewErrorWithContext = func(ctx huma.Context, status int, msg string, errs ...error) huma.StatusError {
			reqCtx := context.Background()
			if ctx != nil && ctx.Context() != nil {
				reqCtx = ctx.Context()
			}
			return buildAPIErrorWithLog(func(err error) {
				logInternalError(reqCtx, errorHandlerLogger.Load(), err)
			}, status, msg, errs...)
		}
	})
}

// ToHumaError redacts 5xx messages while preserving huma.HeadersError headers on non-5xx errors.
func ToHumaError(ctx context.Context, logger *slog.Logger, err error) error {
	if err == nil {
		return nil
	}

	var headers http.Header
	if he, ok := errors.AsType[huma.HeadersError](err); ok {
		headers = he.GetHeaders()
	}

	if apiErr, ok := errors.AsType[*APIError](err); ok {
		if apiErr.status >= http.StatusInternalServerError {
			logInternalError(ctx, logger, apiErr)
			return redactedServerError(apiErr.status)
		}
		if len(headers) > 0 {
			return huma.ErrorWithHeaders(apiErr, headers)
		}
		return apiErr
	}
	if appErr, ok := domain.AsAppError(err); ok {
		if appErr.Status >= http.StatusInternalServerError {
			logInternalError(ctx, logger, appErr)
			return redactedServerError(appErr.Status)
		}
		apiErr := NewAPIError(appErr.Status, appErr.Code, appErr.Message, appErr.Details...)
		if len(headers) > 0 {
			return huma.ErrorWithHeaders(apiErr, headers)
		}
		return apiErr
	}
	logInternalError(ctx, logger, err)
	return NewAPIError(http.StatusInternalServerError, domain.ErrCodeInternalError, "internal server error")
}

func redactedServerError(status int) *APIError {
	if status == http.StatusServiceUnavailable {
		return NewAPIError(http.StatusServiceUnavailable, domain.ErrCodeServiceUnavailable, "service temporarily unavailable")
	}
	return NewAPIError(status, domain.ErrCodeInternalError, "internal server error")
}

func WriteError(w http.ResponseWriter, status int, code domain.ErrorCode, message string, details ...string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)

	payload := NewAPIError(status, code, message, details...)
	data, err := json.Marshal(payload)
	if err != nil {
		_, _ = w.Write([]byte(`{"error":{"code":"INTERNAL_ERROR","message":"internal server error","details":[]}}`))
		return
	}
	_, _ = w.Write(data)
}

func buildAPIErrorWithLog(logFn func(error), status int, msg string, errs ...error) *APIError {
	for _, err := range errs {
		if appErr, ok := domain.AsAppError(err); ok {
			if appErr.Status >= http.StatusInternalServerError {
				logFn(appErr)
				return redactedServerError(appErr.Status)
			}
			return NewAPIError(appErr.Status, appErr.Code, appErr.Message, appErr.Details...)
		}
	}

	if status >= http.StatusInternalServerError {
		if len(errs) == 0 && msg != "" {
			logFn(errors.New(msg))
		}
		for _, err := range errs {
			logFn(err)
		}
		return redactedServerError(status)
	}

	details := extractErrorDetails(errs)
	code := statusToErrorCode(status)
	if msg == "" {
		msg = http.StatusText(status)
	}
	return NewAPIError(status, code, msg, details...)
}

func extractErrorDetails(errs []error) []string {
	details := make([]string, 0, len(errs))
	for _, err := range errs {
		if err != nil {
			details = append(details, err.Error())
		}
	}
	return details
}

func logInternalError(ctx context.Context, logger *slog.Logger, err error) {
	if logger == nil || err == nil {
		return
	}
	attrs := []any{
		slog.String("request_id", telemetry.RequestIDFromContext(ctx)),
		slog.String("error", err.Error()),
	}
	if appErr, ok := domain.AsAppError(err); ok && appErr.Cause != nil {
		attrs = append(attrs, slog.String("cause", appErr.Cause.Error()))
	}
	logger.ErrorContext(ctx, "internal server error", attrs...)
}

func statusToErrorCode(status int) domain.ErrorCode {
	codes := map[int]domain.ErrorCode{
		http.StatusBadRequest:            domain.ErrCodeBadRequest,
		http.StatusUnauthorized:          domain.ErrCodeUnauthorized,
		http.StatusForbidden:             domain.ErrCodeForbidden,
		http.StatusNotFound:              domain.ErrCodeNotFound,
		http.StatusMethodNotAllowed:      domain.ErrCodeMethodNotAllowed,
		http.StatusConflict:              domain.ErrCodeConflict,
		http.StatusRequestEntityTooLarge: domain.ErrCodePayloadTooLarge,
		http.StatusUnprocessableEntity:   domain.ErrCodeValidationError,
		http.StatusTooManyRequests:       domain.ErrCodeRateLimited,
		http.StatusServiceUnavailable:    domain.ErrCodeServiceUnavailable,
	}
	if code, ok := codes[status]; ok {
		return code
	}
	if status >= http.StatusInternalServerError {
		return domain.ErrCodeInternalError
	}
	return domain.ErrCodeBadRequest
}
