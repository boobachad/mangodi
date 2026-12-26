package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/config"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/dispatch"
	"github.com/boobachad/mangodi/internal/eval"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/jobs"
	"github.com/boobachad/mangodi/internal/locations"
	"github.com/boobachad/mangodi/internal/orders"
	"github.com/boobachad/mangodi/internal/payments"
	"github.com/boobachad/mangodi/internal/ratelimit"
	"github.com/boobachad/mangodi/internal/support"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/tracking"
)

const (
	riverMaxWorkers           = 4
	riverJobTimeout           = 20 * time.Second
	riverRescueStuckJobsAfter = 2 * time.Minute
	cleanupJobInterval        = 24 * time.Hour
	sweepStaleOffersInterval  = 30 * time.Second
	startupTimeout            = 30 * time.Second
	shutdownTimeout           = 10 * time.Second
)

type app struct {
	cfg         config.Config
	logger      *slog.Logger
	authSvc     *auth.Service
	metrics     *telemetry.Metrics
	pools       *db.Pools
	redis       *redis.Client
	publisher   *tracking.RedisPublisher
	subscriber  *tracking.RedisSubscriber
	locationSvc *locations.Service
	supportLLMs []support.ChatClient
	riverClient *river.Client[pgx.Tx]
	httpServer  *http.Server
	shutdownCtx context.Context
	cancelApp   context.CancelFunc
}

func main() {
	logger := telemetry.NewLogger(os.Stdout)
	if err := run(logger); err != nil {
		logger.Error("server exited with error", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	shutdownCtx, cancelApp := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancelApp()

	initCtx, initCancel := context.WithTimeout(shutdownCtx, startupTimeout)
	defer initCancel()

	application, err := initApp(initCtx, shutdownCtx, cancelApp, cfg, logger)
	if err != nil {
		return err
	}

	// Keep River off shutdownCtx; cancelling it to unblock SSE streams otherwise kicks off an early soft stop.
	if err := application.riverClient.Start(context.Background()); err != nil {
		application.closeStorage()
		return fmt.Errorf("start river client: %w", err)
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("tomato api listening", slog.String("addr", application.httpServer.Addr))
		if srvErr := application.httpServer.ListenAndServe(); srvErr != nil && !errors.Is(srvErr, http.ErrServerClosed) {
			errCh <- srvErr
		}
		close(errCh)
	}()

	select {
	case <-shutdownCtx.Done():
		logger.Info("shutdown signal received")
	case srvErr := <-errCh:
		if srvErr != nil {
			application.gracefulDrain()
			return fmt.Errorf("http server error: %w", srvErr)
		}
	}

	application.gracefulDrain()
	return nil
}

func initApp(
	initCtx context.Context,
	shutdownCtx context.Context,
	cancelApp context.CancelFunc,
	cfg config.Config,
	logger *slog.Logger,
) (*app, error) {
	pools, err := db.NewPools(initCtx, cfg.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("init db pools: %w", err)
	}

	redisClient, err := db.NewRedisClient(cfg.RedisURL)
	if err != nil {
		pools.Close()
		return nil, fmt.Errorf("init redis client: %w", err)
	}
	if err := redisClient.Ping(initCtx).Err(); err != nil {
		_ = redisClient.Close()
		pools.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}

	if err := db.Migrate(initCtx, pools, db.FindMigrationsDir()); err != nil {
		_ = redisClient.Close()
		pools.Close()
		return nil, fmt.Errorf("run migrations: %w", err)
	}

	authSvc, err := auth.NewService(cfg.JWTSecret)
	if err != nil {
		_ = redisClient.Close()
		pools.Close()
		return nil, fmt.Errorf("init auth service: %w", err)
	}

	pub := tracking.NewRedisPublisher(redisClient)
	sub := tracking.NewRedisSubscriber(redisClient)
	locSvc := locations.NewService(pools.API, redisClient, pub, logger)

	a := &app{
		cfg:         cfg,
		logger:      logger,
		authSvc:     authSvc,
		metrics:     telemetry.NewMetrics(),
		pools:       pools,
		redis:       redisClient,
		publisher:   pub,
		subscriber:  sub,
		locationSvc: locSvc,
		supportLLMs: support.BuildProviders(initCtx, cfg, logger),
		shutdownCtx: shutdownCtx,
		cancelApp:   cancelApp,
	}

	riverClient, err := a.newRiverClient()
	if err != nil {
		a.closeStorage()
		return nil, fmt.Errorf("init river client: %w", err)
	}
	a.riverClient = riverClient

	srv := a.buildHTTPServer()
	a.httpServer = httpapi.NewHTTPServer(":"+cfg.Port, srv.Router)
	a.httpServer.ConnState = a.metrics.TrackConnState
	a.httpServer.ErrorLog = slog.NewLogLogger(logger.Handler(), slog.LevelError)
	return a, nil
}

func (a *app) newRiverClient() (*river.Client[pgx.Tx], error) {
	workers := river.NewWorkers()
	river.AddWorker(workers, db.NewCleanupOldDataWorker(a.pools.River, a.logger))
	river.AddWorker(workers, dispatch.NewDispatchOrderWorker(a.pools.River, a.redis, a.locationSvc, a.metrics, a.logger))
	river.AddWorker(workers, dispatch.NewDispatchFreedSlotWorker(a.pools.River, a.redis, a.locationSvc, a.metrics, a.logger))
	river.AddWorker(workers, dispatch.NewOfferTimeoutWorker(a.pools.River, a.redis, a.metrics, a.logger))
	river.AddWorker(workers, dispatch.NewSweepStaleOffersWorker(a.pools.River, a.redis, a.metrics, a.logger))

	periodicJobs := []*river.PeriodicJob{
		river.NewPeriodicJob(
			river.PeriodicInterval(sweepStaleOffersInterval),
			func() (river.JobArgs, *river.InsertOpts) {
				return jobs.SweepStaleOffersArgs{}, nil
			},
			&river.PeriodicJobOpts{RunOnStart: true},
		),
		river.NewPeriodicJob(
			river.PeriodicInterval(cleanupJobInterval),
			func() (river.JobArgs, *river.InsertOpts) {
				return jobs.CleanupOldDataArgs{}, nil
			},
			&river.PeriodicJobOpts{RunOnStart: false},
		),
	}

	return river.NewClient(riverpgxv5.New(a.pools.River), &river.Config{
		Logger:               a.logger,
		Workers:              workers,
		PeriodicJobs:         periodicJobs,
		JobTimeout:           riverJobTimeout,
		RescueStuckJobsAfter: riverRescueStuckJobsAfter,
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: riverMaxWorkers},
		},
	})
}

func (a *app) buildHTTPServer() *httpapi.Server {
	srv := httpapi.NewServer(httpapi.Deps{
		Logger:             a.logger,
		Auth:               a.authSvc,
		Metrics:            a.metrics,
		OriginVerifySecret: a.cfg.OriginVerifySecret,
		HealthCheck:        nil,
		ReadyCheck: func(ctx context.Context) error {
			if err := a.shutdownCtx.Err(); err != nil {
				return fmt.Errorf("server shutting down: %w", err)
			}
			if err := a.pools.Ping(ctx); err != nil {
				return err
			}
			return a.redis.Ping(ctx).Err()
		},
	})

	limiter := ratelimit.NewLimiter(a.redis, ratelimit.Config{
		APIRPM: a.cfg.RateLimitAPIRPM,
	}, a.logger)
	srv.API.UseMiddleware(limiter.HumaMiddleware(srv.API, a.authSvc))

	orders.NewHandler(orders.Deps{
		Pool:         a.pools.API,
		RiverClient:  a.riverClient,
		Auth:         a.authSvc,
		Publisher:    a.publisher,
		RiderLocator: a.locationSvc,
		Logger:       a.logger,
	}).Register(srv.API)

	payments.NewHandler(payments.Deps{
		Pool:          a.pools.API,
		WebhookSecret: a.cfg.PaymentWebhookSecret,
		Publisher:     a.publisher,
		RiderLocator:  a.locationSvc,
		Logger:        a.logger,
	}).Register(srv.API)

	locations.NewHandler(a.locationSvc, a.authSvc, a.logger).Register(srv.API)
	tracking.NewHandler(tracking.Deps{
		Pool:         a.pools.API,
		Subscriber:   a.subscriber,
		RiderLocator: a.locationSvc,
		Auth:         a.authSvc,
		Metrics:      a.metrics,
		Logger:       a.logger,
		ShutdownCtx:  a.shutdownCtx,
	}).Register(srv.API)

	dispatchHandler := dispatch.NewHandler(a.pools.API, a.redis, a.authSvc, a.locationSvc, a.publisher, a.metrics, a.logger)
	dispatchHandler.SetRiverClient(a.riverClient)
	dispatchHandler.Register(srv.API)

	support.NewHandler(a.pools.API, a.authSvc, a.locationSvc, a.supportLLMs, a.metrics, a.logger).Register(srv.API)

	if a.cfg.EnableEvalHooks {
		evalHandler := eval.NewHandler(a.pools.API, a.redis, a.authSvc, a.metrics, a.logger)
		evalHandler.Register(srv.API)
	}

	return srv
}

// gracefulDrain cancels SSE/PubSub first, then drains HTTP, stops River, and closes storage.
func (a *app) gracefulDrain() {
	// Cancel shared shutdownCtx first so active SSE streams exit.
	a.cancelApp()

	// Drain in-flight HTTP requests.
	httpCtx, httpCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer httpCancel()
	if err := a.httpServer.Shutdown(httpCtx); err != nil {
		a.logger.Warn("http server graceful shutdown timed out; forcing close", slog.String("error", err.Error()))
		if closeErr := a.httpServer.Close(); closeErr != nil {
			a.logger.Error("http server force close error", slog.String("error", closeErr.Error()))
		}
	}

	// Drain in-flight River workers.
	riverCtx, riverCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer riverCancel()
	if err := a.riverClient.Stop(riverCtx); err != nil {
		a.logger.Error("river client stop error", slog.String("error", err.Error()))
	}

	// Close PostgreSQL pools and Redis client last.
	a.closeStorage()
	a.logger.Info("graceful drain complete")
}

func (a *app) closeStorage() {
	if a.redis != nil {
		_ = a.redis.Close()
	}
	if a.pools != nil {
		a.pools.Close()
	}
}
