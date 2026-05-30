package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"go.uber.org/zap"

	"github.com/raneet/golver/internal/chainlistener"
	gkafka "github.com/raneet/golver/internal/kafka"
)

func main() {
	logger, _ := zap.NewProduction()
	defer func() { _ = logger.Sync() }()

	configPath := flag.String("config", "config.toml", "path to TOML config file")
	flag.Parse()

	cfg, err := chainlistener.ConfigFromFile(*configPath)
	if err != nil {
		logger.Fatal("failed to load config", zap.Error(err))
	}

	dedup := chainlistener.NewDeduplicator(cfg.RedisAddr, cfg.DedupeExpiry)
	pub := gkafka.NewPublisher(cfg.KafkaBrokers)
	listener := chainlistener.New(cfg, dedup, pub, logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("chain listener starting",
		zap.Uint64("chain_id", cfg.ChainID),
		zap.String("rpc", cfg.RPCURL),
	)

	if err := listener.Run(ctx); err != nil && err != context.Canceled {
		logger.Fatal("listener exited with error", zap.Error(err))
	}

	if err := pub.Close(); err != nil {
		logger.Error("publisher close failed", zap.Error(err))
	}
	if err := dedup.Close(); err != nil {
		logger.Error("dedup close failed", zap.Error(err))
	}

	logger.Info("chain listener stopped")
}
