package db

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const (
	apiPoolMaxConns        = 12
	apiPoolMinConns        = 3
	riverPoolMaxConns      = 8
	riverPoolMinConns      = 2
	maxConnLifetime        = 30 * time.Minute
	maxConnLifetimeJitter  = 3 * time.Minute
	maxConnIdleTime        = 5 * time.Minute
	healthCheckPeriod      = 15 * time.Second
	statementCacheCapacity = 64
	dbConnectTimeout       = 5 * time.Second
	dbPingTimeout          = 3 * time.Second

	redisReadTimeout  = 2 * time.Second
	redisWriteTimeout = 2 * time.Second
	redisPoolSize     = 20
)

type Pools struct {
	API   *pgxpool.Pool
	River *pgxpool.Pool
}

// NewPools splits API (max 12) and River (max 8) pools to stay within a 30-connection Postgres limit.
func NewPools(ctx context.Context, databaseURL string) (*Pools, error) {
	apiPool, err := openPool(ctx, databaseURL, apiPoolMinConns, apiPoolMaxConns)
	if err != nil {
		return nil, fmt.Errorf("open api pool: %w", err)
	}

	riverPool, err := openPool(ctx, databaseURL, riverPoolMinConns, riverPoolMaxConns)
	if err != nil {
		apiPool.Close()
		return nil, fmt.Errorf("open river pool: %w", err)
	}

	return &Pools{
		API:   apiPool,
		River: riverPool,
	}, nil
}

func openPool(ctx context.Context, databaseURL string, minConns, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	cfg.MinConns = minConns
	cfg.MaxConns = maxConns
	cfg.MaxConnLifetime = maxConnLifetime
	cfg.MaxConnLifetimeJitter = maxConnLifetimeJitter
	cfg.MaxConnIdleTime = maxConnIdleTime
	cfg.HealthCheckPeriod = healthCheckPeriod
	cfg.ConnConfig.StatementCacheCapacity = statementCacheCapacity
	cfg.ConnConfig.ConnectTimeout = dbConnectTimeout

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, dbPingTimeout)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping pgx pool: %w", err)
	}
	return pool, nil
}

func (p *Pools) Ping(ctx context.Context) error {
	return p.API.Ping(ctx)
}

func (p *Pools) Close() {
	if p.River != nil {
		p.River.Close()
	}
	if p.API != nil {
		p.API.Close()
	}
}

func NewRedisClient(redisURL string) (*redis.Client, error) {
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}
	opts.ReadTimeout = redisReadTimeout
	opts.WriteTimeout = redisWriteTimeout
	opts.PoolSize = redisPoolSize
	opts.ContextTimeoutEnabled = true
	return redis.NewClient(opts), nil
}
