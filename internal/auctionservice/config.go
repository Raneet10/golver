package auctionservice

import (
	"fmt"
	"time"

	"github.com/BurntSushi/toml"
)

// Config holds runtime configuration for the auction service.
type Config struct {
	KafkaBrokers  []string
	ConsumerTopic string
	ConsumerGroup string
	ProducerTopic string
	PostgresConn  string
	WSAddr        string        // WebSocket listen address, e.g. ":8080"
	AuctionWindow time.Duration // how long to collect bids per order
	FillBuffer    time.Duration // minimum time to leave for fill execution after auction closes
}

type tomlConfig struct {
	KafkaBrokers     []string `toml:"kafka_brokers"`
	ConsumerTopic    string   `toml:"consumer_topic"`
	ConsumerGroup    string   `toml:"consumer_group"`
	ProducerTopic    string   `toml:"producer_topic"`
	PostgresConn     string   `toml:"postgres_conn"`
	WSAddr           string   `toml:"ws_addr"`
	AuctionWindowSec int      `toml:"auction_window_sec"`
	FillBufferSec    int      `toml:"fill_buffer_sec"`
}

// ConfigFromFile loads configuration from a TOML file at the given path.
func ConfigFromFile(path string) (Config, error) {
	var raw tomlConfig
	if _, err := toml.DecodeFile(path, &raw); err != nil {
		return Config{}, fmt.Errorf("decode config %s: %w", path, err)
	}
	if raw.ConsumerTopic == "" {
		raw.ConsumerTopic = "orders.decoded"
	}
	if raw.ConsumerGroup == "" {
		raw.ConsumerGroup = "auction-service"
	}
	if raw.ProducerTopic == "" {
		raw.ProducerTopic = "orders.auction.won"
	}
	if raw.WSAddr == "" {
		raw.WSAddr = ":8080"
	}
	if raw.AuctionWindowSec == 0 {
		raw.AuctionWindowSec = 10
	}
	if raw.FillBufferSec == 0 {
		raw.FillBufferSec = 60
	}
	return Config{
		KafkaBrokers:  raw.KafkaBrokers,
		ConsumerTopic: raw.ConsumerTopic,
		ConsumerGroup: raw.ConsumerGroup,
		ProducerTopic: raw.ProducerTopic,
		PostgresConn:  raw.PostgresConn,
		WSAddr:        raw.WSAddr,
		AuctionWindow: time.Duration(raw.AuctionWindowSec) * time.Second,
		FillBuffer:    time.Duration(raw.FillBufferSec) * time.Second,
	}, nil
}
