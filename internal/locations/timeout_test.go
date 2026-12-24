package locations_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/locations"
)

func TestIngestLocationTimesOutOnBlockedRedis(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			wg.Go(func() {
				defer func() { _ = conn.Close() }()
				<-done
			})
		}
	})

	rdb := redis.NewClient(&redis.Options{
		Addr:                  ln.Addr().String(),
		DialTimeout:           2 * time.Second,
		ReadTimeout:           5 * time.Second,
		WriteTimeout:          2 * time.Second,
		MaxRetries:            0,
		PoolSize:              1,
		Protocol:              2,
		DisableIdentity:       true,
		ContextTimeoutEnabled: true,
	})
	t.Cleanup(func() {
		close(done)
		_ = ln.Close()
		_ = rdb.Close()
		wg.Wait()
	})

	svc := locations.NewService(nil, rdb, nil, nil)
	start := time.Now()
	_, err = svc.IngestLocation(t.Context(), uuid.New(), domain.Coords{Lat: 26.9124, Lng: 75.7873}, false, 0)
	elapsed := time.Since(start)

	require.Error(t, err)
	var netErr net.Error
	isTimeout := errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout())
	require.True(t, isTimeout, "expected context deadline or socket timeout error, got: %v", err)
	assert.GreaterOrEqual(t, elapsed, 250*time.Millisecond, "IngestLocation must wait for the 300ms redisOpTimeout")
	assert.Less(t, elapsed, 1500*time.Millisecond, "IngestLocation must trip the 300ms redisOpTimeout well before 5s go-redis ReadTimeout")
}
