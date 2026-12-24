package tracking_test

import (
	"bufio"
	"bytes"
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/db"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/locations"
	"github.com/boobachad/mangodi/internal/telemetry"
	"github.com/boobachad/mangodi/internal/testutil"
	"github.com/boobachad/mangodi/internal/tracking"
)

type trackTestEnv struct {
	pools       *db.Pools
	lockConn    *pgx.Conn
	redis       *redis.Client
	srv         *httpapi.Server
	httpSrv     *httptest.Server
	pub         *tracking.RedisPublisher
	metrics     *telemetry.Metrics
	shutdownCtx context.Context
	cancelApp   context.CancelFunc
	orderID     uuid.UUID
	customerTok string
	otherTok    string
	riderID     uuid.UUID
}

func setupTrackingTestEnv(t *testing.T) *trackTestEnv {
	t.Helper()

	dbURL := testutil.DBURL()
	redisURL := testutil.RedisURL()

	ctx := t.Context()
	lockConn := testutil.AcquireDBLock(t, dbURL)

	pools, err := db.NewPools(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pools.Close)

	redisClient, err := db.NewRedisClient(redisURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = redisClient.Close() })

	require.NoError(t, db.Migrate(ctx, pools, db.FindMigrationsDir()))
	_, err = pools.API.Exec(ctx, `
		TRUNCATE dispatch_offers, order_events, payment_events, idempotency_keys, orders, riders, restaurants, users RESTART IDENTITY CASCADE;
	`)
	require.NoError(t, err)
	require.NoError(t, redisClient.FlushDB(ctx).Err())

	authSvc, err := auth.NewService("test-tracking-jwt-secret-32-bytes!!")
	require.NoError(t, err)
	metrics := telemetry.NewMetrics()
	logger := telemetry.NewLogger(&bytes.Buffer{})
	srv := httpapi.NewServer(httpapi.Deps{
		Logger:  logger,
		Auth:    authSvc,
		Metrics: metrics,
	})

	shutdownCtx, cancelApp := context.WithCancel(t.Context())
	pub := tracking.NewRedisPublisher(redisClient)
	locSvc := locations.NewService(pools.API, redisClient, pub, logger)

	h := tracking.NewHandler(tracking.Deps{
		Pool:         pools.API,
		Subscriber:   tracking.NewRedisSubscriber(redisClient),
		RiderLocator: locSvc,
		Auth:         authSvc,
		Metrics:      metrics,
		Logger:       logger,
		ShutdownCtx:  shutdownCtx,
	})
	h.Register(srv.API)

	httpSrv := httptest.NewServer(srv.Router)
	t.Cleanup(httpSrv.Close)
	t.Cleanup(cancelApp)

	custID := uuid.New()
	otherID := uuid.New()
	restID := uuid.New()
	riderID := uuid.New()
	orderID := uuid.New()

	_, err = pools.API.Exec(ctx, `
		INSERT INTO users (id, role, name) VALUES
		($1, 'customer', 'c1'),
		($2, 'customer', 'c2'),
		($3, 'restaurant', 'r1'),
		($4, 'rider', 'ri1')
	`, custID, otherID, restID, riderID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `INSERT INTO restaurants (id, lat, lng, avg_prep_seconds) VALUES ($1, 12.9716, 77.5946, 600)`, restID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `INSERT INTO riders (id, capacity, active_orders) VALUES ($1, 2, 1)`, riderID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `
		INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, ready_at)
		VALUES ($1, $2, $3, $4, 'READY', 'PAID', 20000, '[]'::jsonb, 12.9900, 77.6100, 2, clock_timestamp())
	`, orderID, custID, restID, riderID)
	require.NoError(t, err)
	_, err = pools.API.Exec(ctx, `
		INSERT INTO order_events (order_id, order_seq, event_type) VALUES
		($1, 1, 'ORDER_PLACED'),
		($1, 2, 'ORDER_READY')
	`, orderID)
	require.NoError(t, err)

	// Seed rider position and online freshness in Redis.
	require.NoError(t, redisClient.GeoAdd(ctx, domain.RedisKeyRidersGeo, &redis.GeoLocation{
		Name:      riderID.String(),
		Longitude: 77.5950,
		Latitude:  12.9720,
	}).Err())
	require.NoError(t, redisClient.ZAdd(ctx, domain.RedisKeyRidersSeen, redis.Z{
		Score:  float64(time.Now().Unix()),
		Member: riderID.String(),
	}).Err())

	custTok, err := authSvc.IssueToken(custID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)
	otherTok, err := authSvc.IssueToken(otherID, domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	return &trackTestEnv{
		pools:       pools,
		lockConn:    lockConn,
		redis:       redisClient,
		srv:         srv,
		httpSrv:     httpSrv,
		pub:         pub,
		metrics:     metrics,
		shutdownCtx: shutdownCtx,
		cancelApp:   cancelApp,
		orderID:     orderID,
		customerTok: custTok,
		otherTok:    otherTok,
		riderID:     riderID,
	}
}

type sseFrame struct {
	event string
	id    string
	data  string
}

func readNextSSEFrame(r *bufio.Reader) (sseFrame, error) {
	var f sseFrame
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return f, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if f.event != "" || f.id != "" || f.data != "" {
				return f, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if v, ok := strings.CutPrefix(line, "event:"); ok {
			f.event = strings.TrimSpace(v)
		} else if v, ok := strings.CutPrefix(line, "id:"); ok {
			f.id = strings.TrimSpace(v)
		} else if v, ok := strings.CutPrefix(line, "data:"); ok {
			f.data = strings.TrimSpace(v)
		}
	}
}
