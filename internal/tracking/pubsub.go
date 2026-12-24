package tracking

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/boobachad/mangodi/internal/domain"
)

type Subscription interface {
	Channel() <-chan string
	Close() error
}

type Subscriber interface {
	Subscribe(ctx context.Context, channel string) (Subscription, error)
}

type RedisPublisher struct {
	redis *redis.Client
}

func NewRedisPublisher(redisClient *redis.Client) *RedisPublisher {
	return &RedisPublisher{redis: redisClient}
}

func (p *RedisPublisher) PublishTrackEvent(ctx context.Context, ev domain.TrackEvent) error {
	data, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("marshal track event: %w", err)
	}
	if err := p.redis.Publish(ctx, domain.OrderTrackChannel(ev.OrderID), data).Err(); err != nil {
		return fmt.Errorf("redis publish track event: %w", err)
	}
	return nil
}

type RedisSubscriber struct {
	redis *redis.Client
}

func NewRedisSubscriber(redisClient *redis.Client) *RedisSubscriber {
	return &RedisSubscriber{redis: redisClient}
}

type redisSubscription struct {
	ps        *redis.PubSub
	ch        chan string
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
	wg        sync.WaitGroup
}

func (s *RedisSubscriber) Subscribe(ctx context.Context, channel string) (Subscription, error) {
	ps := s.redis.Subscribe(ctx, channel)
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		return nil, fmt.Errorf("subscribe %s: %w", channel, err)
	}

	sub := &redisSubscription{
		ps:   ps,
		ch:   make(chan string, 64),
		done: make(chan struct{}),
	}

	sub.wg.Go(func() {
		defer close(sub.ch)
		msgCh := ps.Channel(
			redis.WithChannelSize(64),
			redis.WithChannelHealthCheckInterval(10*time.Second),
			redis.WithChannelSendTimeout(5*time.Second),
		)
		for {
			select {
			case <-sub.done:
				return
			case msg, ok := <-msgCh:
				if !ok {
					return
				}
				select {
				case sub.ch <- msg.Payload:
				case <-sub.done:
					return
				}
			}
		}
	})

	return sub, nil
}

func (r *redisSubscription) Channel() <-chan string {
	return r.ch
}

func (r *redisSubscription) Close() error {
	r.closeOnce.Do(func() {
		close(r.done)
		r.closeErr = r.ps.Close()
	})
	r.wg.Wait()
	return r.closeErr
}
