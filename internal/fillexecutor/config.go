package fillexecutor

import (
	"fmt"
	"time"

	"github.com/BurntSushi/toml"
)

// Config holds all runtime configuration for the Fill Executor service.
type Config struct {
	KafkaBrokers    []string
	ConsumerTopic   string // orders.auction.won
	ConsumerGroup   string // fill-executor
	ProducerTopic   string // orders.filled
	DLQTopic        string // orders.dlq.fill
	PostgresConn    string
	DestRPCURL      string // WebSocket RPC for the destination chain
	DestChainID     uint64
	DestSettlers    []string // IDestinationSettler contract addresses to watch
	ReauctionTopic  string        // topic to republish orders for re-auction (orders.decoded)
	FillEventTimeout time.Duration // how long to wait for on-chain Filled event before re-auctioning
	MaxFillAttempts  int           // max re-auction retries before FILL_FAILED
}

type tomlConfig struct {
	KafkaBrokers       []string `toml:"kafka_brokers"`
	ConsumerTopic      string   `toml:"consumer_topic"`
	ConsumerGroup      string   `toml:"consumer_group"`
	ProducerTopic      string   `toml:"producer_topic"`
	DLQTopic           string   `toml:"dlq_topic"`
	PostgresConn       string   `toml:"postgres_conn"`
	DestRPCURL         string   `toml:"dest_rpc_url"`
	DestChainID        uint64   `toml:"dest_chain_id"`
	DestSettlers       []string `toml:"dest_settlers"`
	ReauctionTopic     string   `toml:"reauction_topic"`
	FillEventTimeoutSec int     `toml:"fill_event_timeout_sec"`
	MaxFillAttempts    int      `toml:"max_fill_attempts"`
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
	if raw.ReauctionTopic == "" {
		raw.ReauctionTopic = "orders.decoded"
	}
	if raw.FillEventTimeoutSec == 0 {
		raw.FillEventTimeoutSec = 120
	}
	if raw.MaxFillAttempts == 0 {
		raw.MaxFillAttempts = 3
	}
	return Config{
		KafkaBrokers:     raw.KafkaBrokers,
		ConsumerTopic:    raw.ConsumerTopic,
		ConsumerGroup:    raw.ConsumerGroup,
		ProducerTopic:    raw.ProducerTopic,
		DLQTopic:         raw.DLQTopic,
		PostgresConn:     raw.PostgresConn,
		DestRPCURL:       raw.DestRPCURL,
		DestChainID:      raw.DestChainID,
		DestSettlers:     raw.DestSettlers,
		ReauctionTopic:   raw.ReauctionTopic,
		FillEventTimeout: time.Duration(raw.FillEventTimeoutSec) * time.Second,
		MaxFillAttempts:  raw.MaxFillAttempts,
	}, nil
}

