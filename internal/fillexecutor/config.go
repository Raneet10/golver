package fillexecutor

import (
	"fmt"
	"time"

	"github.com/BurntSushi/toml"
)

// Config holds all runtime configuration for the Fill Executor service.
type Config struct {
	KafkaBrokers  []string
	ConsumerTopic string // orders.auction.won
	ConsumerGroup string // fill-executor
	ProducerTopic string // orders.filled
	DLQTopic      string // orders.dlq.fill
	PostgresConn  string
	DestRPCURL    string // WebSocket RPC for the destination chain
	DestChainID   uint64
	DestSettlers  []string // IDestinationSettler contract addresses to watch
}

type tomlConfig struct {
	KafkaBrokers  []string `toml:"kafka_brokers"`
	ConsumerTopic string   `toml:"consumer_topic"`
	ConsumerGroup string   `toml:"consumer_group"`
	ProducerTopic string   `toml:"producer_topic"`
	DLQTopic      string   `toml:"dlq_topic"`
	PostgresConn  string   `toml:"postgres_conn"`
	DestRPCURL    string   `toml:"dest_rpc_url"`
	DestChainID   uint64   `toml:"dest_chain_id"`
	DestSettlers  []string `toml:"dest_settlers"`
}

// ConfigFromFile loads configuration from a TOML file at the given path.
func ConfigFromFile(path string) (Config, error) {
	var raw tomlConfig
	if _, err := toml.DecodeFile(path, &raw); err != nil {
		return Config{}, fmt.Errorf("decode config %s: %w", path, err)
	}
	if raw.ConsumerTopic == "" {
		raw.ConsumerTopic = "orders.auction.won"
	}
	if raw.ConsumerGroup == "" {
		raw.ConsumerGroup = "fill-executor"
	}
	if raw.ProducerTopic == "" {
		raw.ProducerTopic = "orders.filled"
	}
	if raw.DLQTopic == "" {
		raw.DLQTopic = "orders.dlq.fill"
	}
	return Config(raw), nil
}

// fillBuffer is the minimum time before fill_deadline at which we consider the
// fill window expired and stop waiting.
const fillBuffer = 5 * time.Second
