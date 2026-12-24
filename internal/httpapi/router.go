package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humachi"
	"github.com/go-chi/chi/v5"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/telemetry"
)

const (
	nonSSERequestTimeout = 15 * time.Second
	readTimeout          = 15 * time.Second
	readHeaderTimeout    = 5 * time.Second
	// Keep IdleTimeout strictly above CloudFront's 60s origin keep-alive to prevent FIN/502 races.
	idleTimeout        = 65 * time.Second
	healthCheckTimeout = 1 * time.Second
)

type Deps struct {
	Logger             *slog.Logger
	Auth               *auth.Service
	Metrics            *telemetry.Metrics
	HealthCheck        func(ctx context.Context) error
	ReadyCheck         func(ctx context.Context) error
	OriginVerifySecret string
}

type Server struct {
	Router chi.Router
	API    huma.API
}

type HealthOutput struct {
	Body struct {
		Status string `json:"status" example:"ok"`
	}
}

func NewServer(deps Deps) *Server {
	// Override Huma error constructors before any huma.Register call.
	RegisterErrorHandlers(deps.Logger)

	r := chi.NewRouter()
	// RequestIDMiddleware runs before RecoverMiddleware so panic logs carry request_id.
	// OriginVerifyMiddleware runs before ForwardedProtoMiddleware so direct loopback checks
	// observe raw incoming forwarding headers before X-Forwarded-Proto normalization.
	r.Use(RequestIDMiddleware)
	r.Use(RecoverMiddleware(deps.Logger))
	r.Use(NoStoreMiddleware)
	r.Use(OriginVerifyMiddleware(deps.OriginVerifySecret))
	r.Use(ForwardedProtoMiddleware)
	r.Use(NonSSETimeoutMiddleware(nonSSERequestTimeout))

	r.NotFound(func(w http.ResponseWriter, _ *http.Request) {
		WriteError(w, http.StatusNotFound, domain.ErrCodeNotFound, "route not found")
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, _ *http.Request) {
		WriteError(w, http.StatusMethodNotAllowed, domain.ErrCodeMethodNotAllowed, "method not allowed")
	})

	r.Get("/", func(w http.ResponseWriter, req *http.Request) {
		http.Redirect(w, req, "/docs", http.StatusFound)
	})

	humaCfg := huma.DefaultConfig("Tomato Delivery API", "1.0.0")
	humaCfg.DocsPath = "/docs"
	humaCfg.OpenAPIPath = "/openapi"
	humaCfg.CreateHooks = nil
	api := humachi.New(r, humaCfg)

	registerHealthRoute(api, deps.Logger, deps.HealthCheck)
	readyCheck := deps.ReadyCheck
	if readyCheck == nil {
		readyCheck = deps.HealthCheck
	}
	registerReadyRoute(api, deps.Logger, readyCheck)

	return &Server{
		Router: r,
		API:    api,
	}
}

func registerHealthRoute(api huma.API, logger *slog.Logger, check func(ctx context.Context) error) {
	huma.Register(api, huma.Operation{
		OperationID: "healthz",
		Method:      http.MethodGet,
		Path:        "/healthz",
		Summary:     "Health check",
		Tags:        []string{"System"},
	}, func(ctx context.Context, _ *struct{}) (*HealthOutput, error) {
		if check != nil {
			hCtx, cancel := context.WithTimeout(ctx, healthCheckTimeout)
			defer cancel()
			if err := check(hCtx); err != nil {
				if logger != nil {
					logger.ErrorContext(ctx, "healthz check failed", slog.String("error", err.Error()))
				}
				return nil, NewAPIError(http.StatusServiceUnavailable, domain.ErrCodeServiceUnavailable, "service unavailable")
			}
		}
		out := &HealthOutput{}
		out.Body.Status = "ok"
		return out, nil
	})
}

func registerReadyRoute(api huma.API, logger *slog.Logger, check func(ctx context.Context) error) {
	huma.Register(api, huma.Operation{
		OperationID: "readyz",
		Method:      http.MethodGet,
		Path:        "/readyz",
		Summary:     "Readiness check",
		Tags:        []string{"System"},
	}, func(ctx context.Context, _ *struct{}) (*HealthOutput, error) {
		if check != nil {
			rCtx, cancel := context.WithTimeout(ctx, healthCheckTimeout)
			defer cancel()
			if err := check(rCtx); err != nil {
				if logger != nil {
					logger.ErrorContext(ctx, "readyz check failed", slog.String("error", err.Error()))
				}
				return nil, NewAPIError(http.StatusServiceUnavailable, domain.ErrCodeServiceUnavailable, "service not ready")
			}
		}
		out := &HealthOutput{}
		out.Body.Status = "ready"
		return out, nil
	})
}

// NewHTTPServer leaves WriteTimeout at 0 for long-lived SSE streams; non-SSE routes use chi's timeout.
func NewHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadTimeout:       readTimeout,
		ReadHeaderTimeout: readHeaderTimeout,
		WriteTimeout:      0,
		IdleTimeout:       idleTimeout,
	}
}
