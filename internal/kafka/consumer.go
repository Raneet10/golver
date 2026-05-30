package kafka

import (
	"context"

	kafka "github.com/segmentio/kafka-go"
)

// Consumer is a shared Kafka consumer used across all services.
// Each Consumer owns one reader (one topic, one consumer group).
type Consumer struct {
	reader *kafka.Reader
}

// NewConsumer creates a Consumer that reads from the given topic using the specified consumer group.
func NewConsumer(brokers []string, topic, groupID string) *Consumer {
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:  brokers,
			Topic:    topic,
			GroupID:  groupID,
			MinBytes: 1,
			MaxBytes: 10e6, // 10MB
		}),
	}
}

// FetchMessage blocks until a message is available or ctx is cancelled.
// The message is not committed until CommitMessages is called.
func (c *Consumer) FetchMessage(ctx context.Context) (kafka.Message, error) {
	return c.reader.FetchMessage(ctx)
}

// CommitMessages marks the given messages as processed.
// Call this only after the message has been successfully handled.
func (c *Consumer) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	return c.reader.CommitMessages(ctx, msgs...)
}

// Close closes the underlying Kafka reader.
func (c *Consumer) Close() error {
	return c.reader.Close()
}
