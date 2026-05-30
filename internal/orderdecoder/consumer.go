package orderdecoder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ethereum/go-ethereum/common"
	kafka "github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	gkafka "github.com/raneet/golver/internal/kafka"
	"github.com/raneet/golver/internal/repository"
	"github.com/raneet/golver/internal/types"
)

const (
	retryInitialBackoff = 1 * time.Second
	retryMaxBackoff     = 30 * time.Second
	retryMaxAttempts    = 5
)

// Consumer reads detected orders from Kafka, ABI-decodes them, and publishes decoded orders.
type Consumer struct {
	consumer *gkafka.Consumer
	pub      *gkafka.Publisher
	repo     repository.OrderRepository
	cfg      Config
	logger   *zap.Logger
}

// NewConsumer creates a Consumer wired to the given config, order repository, and logger.
func NewConsumer(cfg Config, repo repository.OrderRepository, logger *zap.Logger) *Consumer {
	return &Consumer{
		consumer: gkafka.NewConsumer(cfg.KafkaBrokers, cfg.ConsumerTopic, cfg.ConsumerGroup),
		pub:      gkafka.NewPublisher(cfg.KafkaBrokers),
		repo:     repo,
		cfg:      cfg,
		logger:   logger,
	}
}

// Run consumes from orders.detected until ctx is cancelled.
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
			c.logger.Error("processing failed, retrying with backoff",
				zap.Error(err),
				zap.String("key", string(msg.Key)),
			)
			if retryErr := c.retryWithBackoff(ctx, msg, err); retryErr != nil {
				// Exhausted retries — stop the consumer and surface the error.
				// A stopped consumer is visible; a silently skipped message is not.
				return fmt.Errorf("unrecoverable failure on message %s: %w", msg.Key, retryErr)
			}
		}

		if err := c.consumer.CommitMessages(ctx, msg); err != nil {
			c.logger.Error("commit failed", zap.Error(err))
		}
	}
}

func (c *Consumer) retryWithBackoff(ctx context.Context, msg kafka.Message, firstErr error) error {
	backoff := retryInitialBackoff
	for attempt := 1; attempt < retryMaxAttempts; attempt++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		c.logger.Info("retrying message",
			zap.Int("attempt", attempt),
			zap.String("key", string(msg.Key)),
		)
		if err := c.process(ctx, msg); err == nil {
			return nil
		}
		backoff = min(backoff*2, retryMaxBackoff)
	}
	return fmt.Errorf("gave up after %d attempts: %w", retryMaxAttempts, firstErr)
}

func (c *Consumer) process(ctx context.Context, msg kafka.Message) error {
	var detected types.DetectedOrder
	if err := json.Unmarshal(msg.Value, &detected); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}

	resolved, err := decode(detected.RawData)
	if err != nil {
		return c.sendToDLQ(ctx, detected, fmt.Sprintf("abi decode failed: %v", err))
	}

	// An expired order cannot be filled. Route to DLQ so ops can see it
	// but don't block the pipeline.
	fillDeadline := time.Unix(int64(resolved.FillDeadline), 0).UTC()
	if time.Now().UTC().After(fillDeadline) {
		return c.sendToDLQ(ctx, detected, "fill_deadline expired")
	}

	decoded := toDecodedOrder(detected, resolved)

	payload, err := json.Marshal(decoded)
	if err != nil {
		return fmt.Errorf("marshal decoded order: %w", err)
	}

	if err := c.repo.Upsert(ctx, toOrderRecord(decoded, fillDeadline, payload)); err != nil {
		return fmt.Errorf("upsert: %w", err)
	}

	if err := c.pub.Publish(ctx, c.cfg.ProducerTopic, []byte(decoded.OrderID), payload); err != nil {
		return fmt.Errorf("publish decoded: %w", err)
	}

	c.logger.Info("order decoded",
		zap.String("order_id", decoded.OrderID),
		zap.String("user", decoded.User),
		zap.Uint32("fill_deadline", decoded.FillDeadline),
	)
	return nil
}

// sendToDLQ publishes a DecodeFailure to the DLQ topic and returns nil so the
// caller commits the offset. A DLQ publish failure is returned as an error
// (infrastructure failure) to prevent committing the offset.
func (c *Consumer) sendToDLQ(ctx context.Context, detected types.DetectedOrder, reason string) error {
	failure := types.DecodeFailure{
		Original: detected,
		Reason:   reason,
		FailedAt: time.Now().UTC(),
	}
	data, err := json.Marshal(failure)
	if err != nil {
		return fmt.Errorf("marshal dlq failure: %w", err)
	}
	if err := c.pub.Publish(ctx, c.cfg.DLQTopic, []byte(detected.OrderID), data); err != nil {
		return fmt.Errorf("publish dlq: %w", err)
	}
	c.logger.Warn("order sent to DLQ",
		zap.String("order_id", detected.OrderID),
		zap.String("reason", reason),
	)
	return nil
}

// Close shuts down the Kafka consumer and publisher.
func (c *Consumer) Close() error {
	return errors.Join(c.consumer.Close(), c.pub.Close())
}

func toDecodedOrder(detected types.DetectedOrder, r *types.ResolvedCrossChainOrder) types.DecodedOrder {
	maxSpend := make([]types.OutputMsg, len(r.MaxSpend))
	for i, o := range r.MaxSpend {
		maxSpend[i] = types.OutputMsg{
			Token:     common.Bytes2Hex(o.Token[:]),
			Amount:    o.Amount.String(),
			Recipient: common.Bytes2Hex(o.Recipient[:]),
			ChainID:   o.ChainId.String(),
		}
	}

	minReceived := make([]types.OutputMsg, len(r.MinReceived))
	for i, o := range r.MinReceived {
		minReceived[i] = types.OutputMsg{
			Token:     common.Bytes2Hex(o.Token[:]),
			Amount:    o.Amount.String(),
			Recipient: common.Bytes2Hex(o.Recipient[:]),
			ChainID:   o.ChainId.String(),
		}
	}

	fillInstructions := make([]types.FillInstructionMsg, len(r.FillInstructions))
	for i, fi := range r.FillInstructions {
		fillInstructions[i] = types.FillInstructionMsg{
			DestChainID:        fi.DestinationChainId,
			DestinationSettler: common.Bytes2Hex(fi.DestinationSettler[:]),
			OriginData:         common.Bytes2Hex(fi.OriginData),
		}
	}

	return types.DecodedOrder{
		OrderID:          detected.OrderID,
		OriginSettler:    detected.OriginSettler,
		TxHash:           detected.TxHash,
		BlockNumber:      detected.BlockNumber,
		ChainID:          detected.ChainID,
		User:             r.User.Hex(),
		OriginChainID:    r.OriginChainId.String(),
		FillDeadline:     r.FillDeadline,
		MaxSpend:         maxSpend,
		MinReceived:      minReceived,
		FillInstructions: fillInstructions,
		DecodedAt:        time.Now().UTC(),
	}
}

func toOrderRecord(decoded types.DecodedOrder, fillDeadline time.Time, rawPayload []byte) repository.Order {
	var destChainID int64
	if len(decoded.FillInstructions) > 0 {
		destChainID = int64(decoded.FillInstructions[0].DestChainID)
	}
	return repository.Order{
		OrderID:       decoded.OrderID,
		OriginChainID: int64(decoded.ChainID),
		DestChainID:   destChainID,
		UserAddress:   decoded.User,
		FillDeadline:  fillDeadline,
		Status:        repository.StatusDecoded,
		RawOrder:      rawPayload,
	}
}
