package chainlistener

import (
	"fmt"
	"time"

	"github.com/BurntSushi/toml"
)

// Config holds runtime configuration for the chain listener.
type Config struct {
	RPCURL         string
	ChainID        uint64
	OriginSettlers []string // IOriginSettler contract addresses to watch
	KafkaBrokers   []string
	KafkaTopic     string
	RedisAddr      string
	DedupeExpiry   time.Duration
}

type tomlConfig struct {
	RPCURL            string   `toml:"rpc_url"`
	ChainID           uint64   `toml:"chain_id"`
	OriginSettlers    []string `toml:"origin_settlers"`
	KafkaBrokers      []string `toml:"kafka_brokers"`
	KafkaTopic        string   `toml:"kafka_topic"`
	RedisAddr         string   `toml:"redis_addr"`
	DedupeExpiryHours int      `toml:"dedupe_expiry_hours"`
}

// ConfigFromFile loads configuration from a TOML file at the given path.
func ConfigFromFile(path string) (Config, error) {
	var raw tomlConfig
	if _, err := toml.DecodeFile(path, &raw); err != nil {
		return Config{}, fmt.Errorf("decode config %s: %w", path, err)
	}
	if raw.KafkaTopic == "" {
		raw.KafkaTopic = "orders.detected"
	}
	if raw.RedisAddr == "" {
		raw.RedisAddr = "localhost:6379"
	}
	if raw.DedupeExpiryHours == 0 {
		raw.DedupeExpiryHours = 24
	}
	return Config{
		RPCURL:         raw.RPCURL,
		ChainID:        raw.ChainID,
		OriginSettlers: raw.OriginSettlers,
		KafkaBrokers:   raw.KafkaBrokers,
		KafkaTopic:     raw.KafkaTopic,
		RedisAddr:      raw.RedisAddr,
		DedupeExpiry:   time.Duration(raw.DedupeExpiryHours) * time.Hour,
	}, nil
}
