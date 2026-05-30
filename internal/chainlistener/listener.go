package chainlistener

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"go.uber.org/zap"

	gkafka "github.com/raneet/golver/internal/kafka"
	"github.com/raneet/golver/internal/types"
)

// openEventTopic is keccak256 of the canonical ERC-7683 Open event signature.
// Structs are encoded as tuples in event signatures per ABI spec.
var openEventTopic = crypto.Keccak256Hash([]byte(
	"Open(bytes32,(address,uint256,uint32,(bytes32,uint256,bytes32,uint256)[],(bytes32,uint256,bytes32,uint256)[],(uint64,bytes32,bytes)[]))",
))

const (
	initialBackoff      = 1 * time.Second
	maxBackoff          = 30 * time.Second
	stableConnThreshold = 1 * time.Minute
	maxConsecutiveFails = 10
)

// Listener subscribes to EVM chain events and publishes detected ERC-7683 orders to Kafka.
type Listener struct {
	cfg    Config
	dedup  *Deduplicator
	pub    *gkafka.Publisher
	logger *zap.Logger
}

// New creates a Listener with the given config, deduplicator, publisher, and logger.
func New(cfg Config, dedup *Deduplicator, pub *gkafka.Publisher, logger *zap.Logger) *Listener {
	return &Listener{cfg: cfg, dedup: dedup, pub: pub, logger: logger}
}

// Run subscribes to the chain and reconnects with exponential backoff on failure.
// Blocks until ctx is cancelled or maxConsecutiveFails is reached.
func (l *Listener) Run(ctx context.Context) error {
	backoff := initialBackoff
	consecutiveFails := 0
	for {
		start := time.Now()
		err := l.subscribe(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}

		if time.Since(start) > stableConnThreshold {
			backoff = initialBackoff
			consecutiveFails = 0
		} else {
			consecutiveFails++
		}

		if consecutiveFails >= maxConsecutiveFails {
			return fmt.Errorf("giving up after %d consecutive failures: %w", maxConsecutiveFails, err)
		}

		l.logger.Warn("subscription ended, reconnecting",
			zap.Error(err),
			zap.Int("consecutive_fails", consecutiveFails),
			zap.Duration("backoff", backoff),
		)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (l *Listener) subscribe(ctx context.Context) error {
	client, err := ethclient.DialContext(ctx, l.cfg.RPCURL)
	if err != nil {
		return fmt.Errorf("dial rpc: %w", err)
	}
	defer client.Close()

	addresses := make([]common.Address, len(l.cfg.OriginSettlers))
	for i, a := range l.cfg.OriginSettlers {
		addresses[i] = common.HexToAddress(a)
	}

	query := ethereum.FilterQuery{
		Addresses: addresses,
		Topics:    [][]common.Hash{{openEventTopic}},
	}

	logs := make(chan ethtypes.Log, 64)
	sub, err := client.SubscribeFilterLogs(ctx, query, logs)
	if err != nil {
		return fmt.Errorf("subscribe filter logs: %w", err)
	}
	defer sub.Unsubscribe()

	l.logger.Info("subscribed to chain",
		zap.Uint64("chain_id", l.cfg.ChainID),
		zap.Int("settlers", len(addresses)),
	)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-sub.Err():
			return fmt.Errorf("subscription: %w", err)
		case log := <-logs:
			if err := l.handle(ctx, log); err != nil {
				l.logger.Error("failed to handle log",
					zap.Error(err),
					zap.String("tx", log.TxHash.Hex()),
					zap.Uint64("block", log.BlockNumber),
				)
			}
		}
	}
}

func (l *Listener) handle(ctx context.Context, log ethtypes.Log) error {
	// A reorged-out log arrives with Removed=true. Skip it — we only process
	// canonical chain events. Proper reorg recovery requires tracking confirmation
	// depth, which is handled at the order decoder level.
	if log.Removed {
		l.logger.Warn("reorged log received, skipping",
			zap.String("tx", log.TxHash.Hex()),
			zap.Uint64("block", log.BlockNumber),
		)
		return nil
	}

	if len(log.Topics) < 2 {
		return nil // malformed event
	}

	orderID := log.Topics[1].Hex()

	seen, err := l.dedup.Seen(ctx, orderID)
	if err != nil {
		return fmt.Errorf("dedup: %w", err)
	}
	if seen {
		l.logger.Debug("duplicate order, skipping", zap.String("order_id", orderID))
		return nil
	}

	if err := l.dedup.SetChainHead(ctx, l.cfg.ChainID, log.BlockNumber); err != nil {
		// Non-fatal — observability degraded but pipeline continues
		l.logger.Warn("failed to update chain head", zap.Error(err))
	}

	order := types.DetectedOrder{
		OrderID:       orderID,
		OriginSettler: log.Address.Hex(),
		TxHash:        log.TxHash.Hex(),
		BlockNumber:   log.BlockNumber,
		ChainID:       l.cfg.ChainID,
		LogIndex:      log.Index,
		RawData:       hex.EncodeToString(log.Data),
		DetectedAt:    time.Now().UTC(),
	}

	payload, err := json.Marshal(order)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	if err := l.pub.Publish(ctx, l.cfg.KafkaTopic, []byte(order.OrderID), payload); err != nil {
		return fmt.Errorf("publish: %w", err)
	}

	l.logger.Info("order detected",
		zap.String("order_id", orderID),
		zap.String("tx", log.TxHash.Hex()),
		zap.Uint64("block", log.BlockNumber),
	)
	return nil
}

func min(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
