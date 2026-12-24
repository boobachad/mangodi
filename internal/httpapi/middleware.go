package httpapi

import (
	"context"
	"crypto/subtle"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/telemetry"
)

const maxRequestIDLen = 128

// PublicScheme derives the public URL scheme from CloudFront-Forwarded-Proto
// with fallback to X-Forwarded-Proto, defaulting to "http".
func PublicScheme(r *http.Request) string {
	if proto := strings.ToLower(strings.TrimSpace(r.Header.Get("CloudFront-Forwarded-Proto"))); proto == "http" || proto == "https" {
		return proto
	}
	if proto := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto"))); proto == "http" || proto == "https" {
		return proto
	}
	return "http"
}

func RequestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
		if !isValidRequestID(reqID) {
			reqID = uuid.NewString()
			r.Header.Set("X-Request-ID", reqID)
		}
		w.Header().Set("X-Request-ID", reqID)
		ctx := telemetry.WithRequestID(r.Context(), reqID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// ForwardedProtoMiddleware normalizes X-Forwarded-Proto for Huma /docs and downstream handlers.
func ForwardedProtoMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme := PublicScheme(r)
		r.Header.Set("X-Forwarded-Proto", scheme)
		next.ServeHTTP(w, r)
	})
}

// NoStoreMiddleware sets Cache-Control: no-store on standard routes and on
// 4xx/5xx SSE /track errors while letting live SSE streams send no-cache.
func NoStoreMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !isSSETrackPath(r.URL.Path) {
			w.Header().Set("Cache-Control", "no-store")
			next.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(&sseErrorNoStoreWriter{ResponseWriter: w}, r)
	})
}

type sseErrorNoStoreWriter struct {
	http.ResponseWriter
}

func (w *sseErrorNoStoreWriter) WriteHeader(code int) {
	if code >= http.StatusBadRequest {
		w.Header().Set("Cache-Control", "no-store")
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *sseErrorNoStoreWriter) Flush() {
	if fl, ok := w.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
		return
	}
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *sseErrorNoStoreWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// OriginVerifyMiddleware enforces X-Origin-Verify when secret is non-empty,
// bypassing direct loopback health probes without forwarding headers for Docker HEALTHCHECK.
func OriginVerifyMiddleware(secret string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if secret == "" {
			return next
		}
		expected := []byte(secret)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if (r.URL.Path == "/healthz" || r.URL.Path == "/readyz") && isDirectLoopback(r) {
				next.ServeHTTP(w, r)
				return
			}
			got := []byte(r.Header.Get("X-Origin-Verify"))
			if len(got) != len(expected) || subtle.ConstantTimeCompare(got, expected) != 1 {
				WriteError(w, http.StatusForbidden, domain.ErrCodeForbidden, "invalid origin verification header")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// NonSSETimeoutMiddleware bounds non-SSE request contexts to d while keeping
// SSE /track streams unbounded (paired with http.Server.WriteTimeout = 0).
func NonSSETimeoutMiddleware(d time.Duration) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isSSETrackPath(r.URL.Path) {
				next.ServeHTTP(w, r)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), d)
			defer cancel()
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func RecoverMiddleware(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cw := &commitTrackingWriter{ResponseWriter: w}
			defer func(ctx context.Context) {
				if rec := recover(); rec != nil {
					handleRecoveredPanic(ctx, logger, w, cw, rec)
				}
			}(r.Context())
			next.ServeHTTP(cw, r)
		})
	}
}

func handleRecoveredPanic(ctx context.Context, logger *slog.Logger, w http.ResponseWriter, cw *commitTrackingWriter, rec any) {
	if err, ok := rec.(error); ok && errors.Is(err, http.ErrAbortHandler) {
		panic(rec)
	}
	if logger != nil {
		logger.ErrorContext(
			ctx,
			"panic recovered",
			slog.String("request_id", telemetry.RequestIDFromContext(ctx)),
			slog.Any("panic", rec),
			slog.String("stack", string(debug.Stack())),
		)
	}
	if !cw.committed {
		WriteError(w, http.StatusInternalServerError, domain.ErrCodeInternalError, "internal server error")
	}
}

type commitTrackingWriter struct {
	http.ResponseWriter

	committed bool
}

func (w *commitTrackingWriter) WriteHeader(code int) {
	if code < 100 || code >= 200 {
		w.committed = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *commitTrackingWriter) Write(p []byte) (int, error) {
	w.committed = true
	return w.ResponseWriter.Write(p)
}

// Flush marks the response committed so handlers that flush headers before writing
// do not get JSON error bytes appended on a late panic.
func (w *commitTrackingWriter) Flush() {
	w.committed = true
	if fl, ok := w.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
		return
	}
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *commitTrackingWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// AuthenticateRequest verifies a Bearer JWT (and optionally ?token= for SSE /track).
func AuthenticateRequest(r *http.Request, authSvc *auth.Service, allowQueryToken bool) (auth.Claims, error) {
	tokenStr := extractBearerToken(r.Header.Get("Authorization"))
	if tokenStr == "" && allowQueryToken {
		tokenStr = strings.TrimSpace(r.URL.Query().Get("token"))
	}
	return authSvc.VerifyToken(tokenStr)
}

func RequireAuth(authSvc *auth.Service, allowQueryToken bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			claims, err := AuthenticateRequest(r, authSvc, allowQueryToken)
			if err != nil {
				msg := "unauthorized"
				if appErr, ok := domain.AsAppError(err); ok && appErr.Status < http.StatusInternalServerError {
					msg = appErr.Message
				}
				WriteError(w, http.StatusUnauthorized, domain.ErrCodeUnauthorized, msg)
				return
			}
			next.ServeHTTP(w, r.WithContext(auth.WithClaims(r.Context(), claims)))
		})
	}
}

func extractBearerToken(header string) string {
	const prefix = "Bearer "
	if len(header) <= len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return ""
	}
	return strings.TrimSpace(header[len(prefix):])
}

func isValidRequestID(s string) bool {
	if len(s) == 0 || len(s) > maxRequestIDLen {
		return false
	}
	return strings.IndexFunc(s, isInvalidRequestIDRune) == -1
}

func isInvalidRequestIDRune(r rune) bool {
	switch {
	case r >= 'a' && r <= 'z':
		return false
	case r >= 'A' && r <= 'Z':
		return false
	case r >= '0' && r <= '9':
		return false
	case r == '-' || r == '_' || r == '.':
		return false
	default:
		return true
	}
}

func isSSETrackPath(path string) bool {
	rest, ok := strings.CutPrefix(path, "/api/orders/")
	if !ok {
		return false
	}
	id, ok := strings.CutSuffix(rest, "/track")
	return ok && id != "" && !strings.ContainsRune(id, '/')
}

func isDirectLoopback(r *http.Request) bool {
	for _, hdr := range []string{
		"X-Forwarded-For",
		"Forwarded",
		"X-Real-IP",
		"X-Forwarded-Host",
		"CloudFront-Forwarded-Proto",
		"X-Forwarded-Proto",
	} {
		if r.Header.Get(hdr) != "" {
			return false
		}
	}
	return isLoopbackRemote(r.RemoteAddr)
}

func isLoopbackRemote(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
