package fillexecutor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	gkafka "github.com/raneet/golver/internal/kafka"
	"github.com/raneet/golver/internal/types"
)

const (
	retryInitialBackoff = 1 * time.Second
	retryMaxBackoff     = 30 * time.Second
	retryMaxAttempts    = 5
)

// Consumer reads AuctionWon messages and hands them to the FillManager.
type Consumer struct {
	consumer *gkafka.Consumer
	manager  *FillManager
	logger   *zap.Logger
}

// NewConsumer creates a Consumer connected to the configured Kafka topic.
func NewConsumer(cfg Config, manager *FillManager, logger *zap.Logger) *Consumer {
	return &Consumer{
		consumer: gkafka.NewConsumer(cfg.KafkaBrokers, cfg.ConsumerTopic, cfg.ConsumerGroup),
		manager:  manager,
		logger:   logger,
	}
}

// Run consumes AuctionWon messages until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) error {
	for {
		msg, err := c.consumer.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("fetch: %w", err)
		}

		if err := c.process(ctx, msg); err != nil {
			if err := c.retryWithBackoff(ctx, msg, err); err != nil {
				return err
			}
		}

		if err := c.consumer.CommitMessages(ctx, msg); err != nil {
			c.logger.Error("commit failed", zap.Error(err))
		}
	}
}

func (c *Consumer) process(ctx context.Context, msg kafka.Message) error {
	var won types.AuctionWon
	if err := json.Unmarshal(msg.Value, &won); err != nil {
		// Malformed message — log and commit; retrying won't help.
		c.logger.Error("failed to unmarshal AuctionWon, skipping",
			zap.Error(err),
			zap.String("key", string(msg.Key)),
		)
		return nil
	}
	return c.manager.Start(ctx, won)
}

// retryWithBackoff retries process() with exponential backoff. Returns the last
// error if all attempts fail, signalling the caller to stop the consumer.
func (c *Consumer) retryWithBackoff(ctx context.Context, msg kafka.Message, firstErr error) error {
	backoff := retryInitialBackoff
	lastErr := firstErr
	for attempt := 1; attempt < retryMaxAttempts; attempt++ {
		c.logger.Warn("retrying message processing",
			zap.Error(lastErr),
			zap.Int("attempt", attempt),
			zap.Duration("backoff", backoff),
			zap.String("key", string(msg.Key)),
		)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if err := c.process(ctx, msg); err == nil {
			return nil
		} else {
			lastErr = err
		}
		backoff = min(backoff*2, retryMaxBackoff)
	}
	return fmt.Errorf("exhausted %d retries: %w", retryMaxAttempts, lastErr)
}

// Close shuts down the Kafka consumer.
func (c *Consumer) Close() error {
	return errors.Join(c.consumer.Close())
}
