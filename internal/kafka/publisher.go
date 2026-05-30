package kafka

import (
	"context"
	"sync"

	kafka "github.com/segmentio/kafka-go"
)

// Publisher is a shared Kafka publisher used across all services.
// Writers are created lazily per topic and reused. Safe for concurrent use.
type Publisher struct {
	brokers []string
	writers map[string]*kafka.Writer
	mu      sync.Mutex
}

// NewPublisher creates a Publisher that writes to the given Kafka brokers.
func NewPublisher(brokers []string) *Publisher {
	return &Publisher{
		brokers: brokers,
		writers: make(map[string]*kafka.Writer),
	}
}

// Publish publishes a keyed message to the given topic.
// The key is used for partition routing (same key → same partition).
func (p *Publisher) Publish(ctx context.Context, topic string, key, value []byte) error {
	w := p.writerFor(topic)
	return w.WriteMessages(ctx, kafka.Message{Key: key, Value: value})
}

func (p *Publisher) writerFor(topic string) *kafka.Writer {
	p.mu.Lock()
	defer p.mu.Unlock()
	if w, ok := p.writers[topic]; ok {
		return w
	}
	w := &kafka.Writer{
		Addr:                   kafka.TCP(p.brokers...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		AllowAutoTopicCreation: true,
	}
	p.writers[topic] = w
	return w
}

// Close flushes and closes all lazily-created topic writers.
func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var lastErr error
	for _, w := range p.writers {
		if err := w.Close(); err != nil {
			lastErr = err
		}
	}
	return lastErr
}
