package auctionservice

import (
	"context"
	"encoding/json"
	"fmt"

	kafka "github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	gkafka "github.com/raneet/golver/internal/kafka"
	"github.com/raneet/golver/internal/types"
)

// Consumer reads decoded orders from Kafka and forwards them to the AuctionManager.
type Consumer struct {
	consumer *gkafka.Consumer
	manager  *AuctionManager
	logger   *zap.Logger
}

// NewConsumer creates a Consumer backed by the given config, manager, and logger.
func NewConsumer(cfg Config, manager *AuctionManager, logger *zap.Logger) *Consumer {
	return &Consumer{
		consumer: gkafka.NewConsumer(cfg.KafkaBrokers, cfg.ConsumerTopic, cfg.ConsumerGroup),
		manager:  manager,
		logger:   logger,
	}
}

// Run consumes decoded orders and starts auctions until ctx is cancelled.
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
			c.logger.Error("failed to process message",
				zap.Error(err),
				zap.String("key", string(msg.Key)),
			)
			// Infrastructure failure — don't commit, retry on restart.
			continue
		}

		if err := c.consumer.CommitMessages(ctx, msg); err != nil {
			c.logger.Error("commit failed", zap.Error(err))
		}
	}
}

func (c *Consumer) process(ctx context.Context, msg kafka.Message) error {
	var order types.DecodedOrder
	if err := json.Unmarshal(msg.Value, &order); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}
	// Start is non-blocking — the auction runs in a background goroutine.
	c.manager.Start(ctx, order)
	return nil
}

// Close shuts down the underlying Kafka consumer.
func (c *Consumer) Close() error {
	return c.consumer.Close()
}
