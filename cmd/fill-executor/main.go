package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"go.uber.org/zap"

	"github.com/raneet/golver/internal/fillexecutor"
	gkafka "github.com/raneet/golver/internal/kafka"
	pgrepo "github.com/raneet/golver/internal/repository/postgres"
)

func main() {
	logger, _ := zap.NewProduction()
	defer func() { _ = logger.Sync() }()

	configPath := flag.String("config", "config.toml", "path to TOML config file")
	flag.Parse()

	cfg, err := fillexecutor.ConfigFromFile(*configPath)
	if err != nil {
		logger.Fatal("failed to load config", zap.Error(err))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	repo, err := pgrepo.New(ctx, cfg.PostgresConn)
	if err != nil {
		logger.Fatal("failed to connect to postgres", zap.Error(err))
	}
	defer repo.Close()

	pub := gkafka.NewPublisher(cfg.KafkaBrokers)
	manager := fillexecutor.NewFillManager(repo, pub, cfg, logger)

	if err := manager.Recover(ctx); err != nil {
		logger.Fatal("failed to recover in-flight fills", zap.Error(err))
	}

	monitor := fillexecutor.NewMonitor(cfg, manager, logger)
	consumer := fillexecutor.NewConsumer(cfg, manager, logger)

	go func() {
		if err := monitor.Run(ctx); err != nil && err != context.Canceled {
			logger.Error("monitor exited with error", zap.Error(err))
		}
	}()

	logger.Info("fill executor starting",
		zap.String("consumer_topic", cfg.ConsumerTopic),
		zap.String("producer_topic", cfg.ProducerTopic),
		zap.Uint64("dest_chain_id", cfg.DestChainID),
	)

	if err := consumer.Run(ctx); err != nil && err != context.Canceled {
		logger.Fatal("consumer exited with error", zap.Error(err))
	}

	if err := consumer.Close(); err != nil {
		logger.Error("consumer close failed", zap.Error(err))
	}
	if err := pub.Close(); err != nil {
		logger.Error("publisher close failed", zap.Error(err))
	}

	logger.Info("fill executor stopped")
}
