package main

import (
	"context"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/raneet/golver/internal/auctionservice"
	gkafka "github.com/raneet/golver/internal/kafka"
	pgrepo "github.com/raneet/golver/internal/repository/postgres"
)

func main() {
	logger, _ := zap.NewProduction()
	defer func() { _ = logger.Sync() }()

	configPath := flag.String("config", "config.toml", "path to TOML config file")
	flag.Parse()

	cfg, err := auctionservice.ConfigFromFile(*configPath)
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
	hub := auctionservice.NewHub(logger)
	manager := auctionservice.NewAuctionManager(hub, repo, pub, cfg, logger)
	consumer := auctionservice.NewConsumer(cfg, manager, logger)

	// WebSocket server for solver connections runs alongside the Kafka consumer.
	srv := &http.Server{Addr: cfg.WSAddr, Handler: hub}
	go func() {
		logger.Info("websocket server starting", zap.String("addr", cfg.WSAddr))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("websocket server error", zap.Error(err))
		}
	}()

	logger.Info("auction service starting",
		zap.String("consumer_topic", cfg.ConsumerTopic),
		zap.String("producer_topic", cfg.ProducerTopic),
		zap.Duration("auction_window", cfg.AuctionWindow),
	)

	if err := consumer.Run(ctx); err != nil && err != context.Canceled {
		logger.Fatal("consumer exited with error", zap.Error(err))
	}

	// Explicit shutdown: ctx is already cancelled here, use a fresh timeout.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := consumer.Close(); err != nil {
		logger.Error("consumer close failed", zap.Error(err))
	}
	if err := pub.Close(); err != nil {
		logger.Error("publisher close failed", zap.Error(err))
	}
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown failed", zap.Error(err))
	}

	logger.Info("auction service stopped")
}
