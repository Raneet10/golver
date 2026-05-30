package orderdecoder

import (
	"fmt"

	"github.com/BurntSushi/toml"
)

// Config holds runtime configuration for the order decoder service.
type Config struct {
	KafkaBrokers    []string
	ConsumerTopic   string
	ConsumerGroup   string
	ProducerTopic   string
	DLQTopic        string
	PostgresConnStr string
}

type tomlConfig struct {
	KafkaBrokers    []string `toml:"kafka_brokers"`
	ConsumerTopic   string   `toml:"consumer_topic"`
	ConsumerGroup   string   `toml:"consumer_group"`
	ProducerTopic   string   `toml:"producer_topic"`
	DLQTopic        string   `toml:"dlq_topic"`
	PostgresConnStr string   `toml:"postgres_conn"`
}

// ConfigFromFile loads configuration from a TOML file at the given path.
func ConfigFromFile(path string) (Config, error) {
	var raw tomlConfig
	if _, err := toml.DecodeFile(path, &raw); err != nil {
		return Config{}, fmt.Errorf("decode config %s: %w", path, err)
	}
	if raw.ConsumerTopic == "" {
		raw.ConsumerTopic = "orders.detected"
	}
	if raw.ConsumerGroup == "" {
		raw.ConsumerGroup = "order-decoder"
	}
	if raw.ProducerTopic == "" {
		raw.ProducerTopic = "orders.decoded"
	}
	if raw.DLQTopic == "" {
		raw.DLQTopic = "orders.dlq.decode"
	}
	return Config(raw), nil
}
