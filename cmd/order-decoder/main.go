package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"go.uber.org/zap"

	"github.com/raneet/golver/internal/orderdecoder"
	pgrepo "github.com/raneet/golver/internal/repository/postgres"
)

func main() {
	logger, _ := zap.NewProduction()
	defer func() { _ = logger.Sync() }()

	configPath := flag.String("config", "config.toml", "path to TOML config file")
	flag.Parse()

	cfg, err := orderdecoder.ConfigFromFile(*configPath)
	if err != nil {
		logger.Fatal("failed to load config", zap.Error(err))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	repo, err := pgrepo.New(ctx, cfg.PostgresConnStr)
	if err != nil {
		logger.Fatal("failed to connect to postgres", zap.Error(err))
	}
	defer repo.Close()

	consumer := orderdecoder.NewConsumer(cfg, repo, logger)

	logger.Info("order decoder starting",
		zap.Strings("brokers", cfg.KafkaBrokers),
		zap.String("consumer_topic", cfg.ConsumerTopic),
		zap.String("producer_topic", cfg.ProducerTopic),
	)

	if err := consumer.Run(ctx); err != nil && err != context.Canceled {
		logger.Fatal("consumer exited with error", zap.Error(err))
	}

	if err := consumer.Close(); err != nil {
		logger.Error("consumer close failed", zap.Error(err))
	}

	logger.Info("order decoder stopped")
}
