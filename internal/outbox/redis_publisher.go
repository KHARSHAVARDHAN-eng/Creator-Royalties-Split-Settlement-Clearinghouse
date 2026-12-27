package outbox

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const defaultStreamMaxLen int64 = 100000

// RedisStreamPublisher publishes outbox messages to a Redis Stream via XADD.
type RedisStreamPublisher struct {
	client    *redis.Client
	streamKey string
	maxLen    int64
}

// NewRedisStreamPublisher constructs a Redis Streams outbox publisher.
func NewRedisStreamPublisher(client *redis.Client, streamKey string) *RedisStreamPublisher {
	if strings.TrimSpace(streamKey) == "" {
		streamKey = "clearinghouse:outbox:events"
	}
	return &RedisStreamPublisher{
		client:    client,
		streamKey: streamKey,
		maxLen:    defaultStreamMaxLen,
	}
}

// StreamKey returns the Redis Stream name targeted by this publisher.
func (p *RedisStreamPublisher) StreamKey() string {
	return p.streamKey
}

// Publish appends the outbox message to the configured Redis Stream.
func (p *RedisStreamPublisher) Publish(ctx context.Context, msg Message) error {
	if p.client == nil {
		return fmt.Errorf("redis client is nil")
	}

	args := &redis.XAddArgs{
		Stream: p.streamKey,
		MaxLen: p.maxLen,
		Approx: true,
		Values: map[string]any{
			"outbox_id":      msg.ID,
			"tenant_id":      msg.TenantID,
			"aggregate_type": msg.AggregateType,
			"aggregate_id":   msg.AggregateID,
			"event_type":     msg.EventType,
			"payload":        string(msg.Payload),
			"attempt":        msg.Attempt,
			"created_at":     msg.CreatedAt.UTC().Format(time.RFC3339Nano),
		},
	}

	if _, err := p.client.XAdd(ctx, args).Result(); err != nil {
		return fmt.Errorf("redis XADD %s (outbox_id=%s): %w", p.streamKey, msg.ID, err)
	}
	return nil
}

// IdempotentConsumer provides Redis-backed deduplication (SET NX EX) so downstream consumers
// turn at-least-once outbox delivery into exactly-once side-effect execution.
type IdempotentConsumer struct {
	client    *redis.Client
	keyPrefix string
	ttl       time.Duration
}

// NewIdempotentConsumer constructs a deduplicating consumer guard backed by Redis.
func NewIdempotentConsumer(client *redis.Client, keyPrefix string, ttl time.Duration) *IdempotentConsumer {
	if strings.TrimSpace(keyPrefix) == "" {
		keyPrefix = "clearinghouse:dedup:outbox:"
	}
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	return &IdempotentConsumer{
		client:    client,
		keyPrefix: keyPrefix,
		ttl:       ttl,
	}
}

// ProcessOnce invokes handler at most once per outboxID across duplicate deliveries.
// Returns (processed=true, nil) on first delivery, (processed=false, nil) on duplicates.
// If handler returns an error, the dedup key is deleted so a subsequent retry can succeed.
func (c *IdempotentConsumer) ProcessOnce(ctx context.Context, outboxID string, handler func(context.Context) error) (bool, error) {
	if c.client == nil {
		return false, fmt.Errorf("redis client is nil")
	}
	key := c.keyPrefix + strings.TrimSpace(outboxID)

	acquired, err := c.client.SetNX(ctx, key, "1", c.ttl).Result()
	if err != nil {
		return false, fmt.Errorf("redis dedup SetNX %s: %w", key, err)
	}
	if !acquired {
		return false, nil
	}

	if err := handler(ctx); err != nil {
		// Release key on handler failure so the message can be retried cleanly.
		_ = c.client.Del(ctx, key).Err()
		return false, err
	}
	return true, nil
}
