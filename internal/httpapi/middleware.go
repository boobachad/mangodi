package httpapi

import (
	"context"
	"crypto/subtle"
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
		if reqID == "" {
			reqID = uuid.NewString()
			r.Header.Set("X-Request-ID", reqID)
		}
		w.Header().Set("X-Request-ID", reqID)
		ctx := telemetry.WithRequestID(r.Context(), reqID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func ForwardedProtoMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme := PublicScheme(r)
		r.Header.Set("X-Forwarded-Proto", scheme)
		next.ServeHTTP(w, r)
	})
}

func NoStoreMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

// OriginVerifyMiddleware enforces X-Origin-Verify when secret is non-empty,
// bypassing direct loopback health probes for Docker HEALTHCHECK.
func OriginVerifyMiddleware(secret string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if secret == "" {
			return next
		}
		expected := []byte(secret)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if (r.URL.Path == "/healthz" || r.URL.Path == "/readyz") && isLoopbackRemote(r.RemoteAddr) {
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

func TimeoutMiddleware(d time.Duration) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), d)
			defer cancel()
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func RecoverMiddleware(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func(ctx context.Context) {
				if rec := recover(); rec != nil {
					if logger != nil {
						logger.ErrorContext(
							ctx,
							"panic recovered",
							slog.String("request_id", telemetry.RequestIDFromContext(ctx)),
							slog.Any("panic", rec),
							slog.String("stack", string(debug.Stack())),
						)
					}
					WriteError(w, http.StatusInternalServerError, domain.ErrCodeInternalError, "internal server error")
				}
			}(r.Context())
			next.ServeHTTP(w, r)
		})
	}
}

func AuthenticateRequest(r *http.Request, authSvc *auth.Service) (auth.Claims, error) {
	return authSvc.VerifyToken(extractBearerToken(r.Header.Get("Authorization")))
}

func RequireAuth(authSvc *auth.Service) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			claims, err := AuthenticateRequest(r, authSvc)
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

func isLoopbackRemote(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
