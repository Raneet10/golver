package chainlistener

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Deduplicator uses Redis SET NX to detect and suppress duplicate order events.
type Deduplicator struct {
	client *redis.Client
	expiry time.Duration
}

// NewDeduplicator creates a Deduplicator backed by a Redis instance at addr with the given key expiry.
func NewDeduplicator(addr string, expiry time.Duration) *Deduplicator {
	return &Deduplicator{
		client: redis.NewClient(&redis.Options{Addr: addr}),
		expiry: expiry,
	}
}

// Seen atomically checks and marks an orderID as seen.
// Returns true if the order was already seen (duplicate), false if it's new.
// Uses SET NX so the check and mark are a single atomic operation.
func (d *Deduplicator) Seen(ctx context.Context, orderID string) (bool, error) {
	key := fmt.Sprintf("dedup:order:%s", orderID)
	set, err := d.client.SetNX(ctx, key, 1, d.expiry).Result()
	if err != nil {
		return false, err
	}
	return !set, nil // SetNX returns true when the key was newly set
}

// SetChainHead records the latest observed block number for the given chain in Redis.
func (d *Deduplicator) SetChainHead(ctx context.Context, chainID, blockNumber uint64) error {
	key := fmt.Sprintf("chain:%d:head", chainID)
	return d.client.Set(ctx, key, blockNumber, 10*time.Second).Err()
}

// Close closes the underlying Redis client connection.
func (d *Deduplicator) Close() error {
	return d.client.Close()
}
