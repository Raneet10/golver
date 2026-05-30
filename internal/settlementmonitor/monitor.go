package settlementmonitor

import (
	"context"
	"fmt"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"go.uber.org/zap"
)

// settledEventTopic is keccak256("Settled(bytes32,address)") — the IOriginSettler
// reimbursement event. topics[1] carries the indexed orderId.
var settledEventTopic = crypto.Keccak256Hash([]byte("Settled(bytes32,address)"))

const (
	initialBackoff      = 1 * time.Second
	maxBackoff          = 30 * time.Second
	stableConnThreshold = 1 * time.Minute
	maxConsecutiveFails = 10
)

// Monitor subscribes to Settled events on the origin chain and notifies the
// SettlementManager when a settlement is confirmed. Safe for concurrent use.
type Monitor struct {
	cfg     Config
	manager *SettlementManager
	logger  *zap.Logger
}

// NewMonitor creates a Monitor wired to the given SettlementManager.
func NewMonitor(cfg Config, manager *SettlementManager, logger *zap.Logger) *Monitor {
	return &Monitor{cfg: cfg, manager: manager, logger: logger}
}

// Run subscribes to the origin chain and reconnects with exponential backoff on
// failure. Blocks until ctx is cancelled or the consecutive failure limit is reached.
func (m *Monitor) Run(ctx context.Context) error {
	backoff := initialBackoff
	consecutiveFails := 0
	for {
		start := time.Now()
		err := m.subscribe(ctx)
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

		m.logger.Warn("origin chain subscription ended, reconnecting",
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

func (m *Monitor) subscribe(ctx context.Context) error {
	client, err := ethclient.DialContext(ctx, m.cfg.OriginRPCURL)
	if err != nil {
		return fmt.Errorf("dial rpc: %w", err)
	}
	defer client.Close()

	addresses := make([]common.Address, len(m.cfg.OriginSettlers))
	for i, a := range m.cfg.OriginSettlers {
		addresses[i] = common.HexToAddress(a)
	}

	query := ethereum.FilterQuery{
		Addresses: addresses,
		Topics:    [][]common.Hash{{settledEventTopic}},
	}

	logs := make(chan ethtypes.Log, 64)
	sub, err := client.SubscribeFilterLogs(ctx, query, logs)
	if err != nil {
		return fmt.Errorf("subscribe filter logs: %w", err)
	}
	defer sub.Unsubscribe()

	m.logger.Info("subscribed to origin chain",
		zap.Uint64("chain_id", m.cfg.OriginChainID),
		zap.Int("settlers", len(addresses)),
	)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-sub.Err():
			return fmt.Errorf("subscription: %w", err)
		case log := <-logs:
			m.handle(log)
		}
	}
}

func (m *Monitor) handle(log ethtypes.Log) {
	if log.Removed {
		return // reorged-out log; the order stays SETTLING and will be retried
	}
	if len(log.Topics) < 2 {
		return
	}
	orderID := log.Topics[1].Hex()
	m.manager.Notify(orderID, log.TxHash.Hex())
}
