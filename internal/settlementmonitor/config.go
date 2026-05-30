package settlementmonitor

import (
	"fmt"
	"time"

	"github.com/BurntSushi/toml"
)

// Config holds all runtime configuration for the Settlement Monitor service.
type Config struct {
	KafkaBrokers      []string
	ConsumerTopic     string // orders.filled
	ConsumerGroup     string // settlement-monitor
	ProducerTopic     string // orders.settled
	PostgresConn      string
	OriginRPCURL      string // WebSocket RPC for the origin chain
	OriginChainID     uint64
	OriginSettlers    []string      // IOriginSettler contract addresses to watch
	SettlementTimeout time.Duration // how long to wait before giving up on settlement
}

type tomlConfig struct {
	KafkaBrokers         []string `toml:"kafka_brokers"`
	ConsumerTopic        string   `toml:"consumer_topic"`
	ConsumerGroup        string   `toml:"consumer_group"`
	ProducerTopic        string   `toml:"producer_topic"`
	PostgresConn         string   `toml:"postgres_conn"`
	OriginRPCURL         string   `toml:"origin_rpc_url"`
	OriginChainID        uint64   `toml:"origin_chain_id"`
	OriginSettlers       []string `toml:"origin_settlers"`
	SettlementTimeoutSec int      `toml:"settlement_timeout_sec"`
}

// ConfigFromFile loads configuration from a TOML file at the given path.
func ConfigFromFile(path string) (Config, error) {
	var raw tomlConfig
	if _, err := toml.DecodeFile(path, &raw); err != nil {
		return Config{}, fmt.Errorf("decode config %s: %w", path, err)
	}
	if raw.ConsumerTopic == "" {
		raw.ConsumerTopic = "orders.filled"
	}
	if raw.ConsumerGroup == "" {
		raw.ConsumerGroup = "settlement-monitor"
	}
	if raw.ProducerTopic == "" {
		raw.ProducerTopic = "orders.settled"
	}
	if raw.SettlementTimeoutSec == 0 {
		raw.SettlementTimeoutSec = 3600
	}
	return Config{
		KafkaBrokers:      raw.KafkaBrokers,
		ConsumerTopic:     raw.ConsumerTopic,
		ConsumerGroup:     raw.ConsumerGroup,
		ProducerTopic:     raw.ProducerTopic,
		PostgresConn:      raw.PostgresConn,
		OriginRPCURL:      raw.OriginRPCURL,
		OriginChainID:     raw.OriginChainID,
		OriginSettlers:    raw.OriginSettlers,
		SettlementTimeout: time.Duration(raw.SettlementTimeoutSec) * time.Second,
	}, nil
}
