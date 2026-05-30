package fillexecutor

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

// filledEventTopic is keccak256("Filled(bytes32,address)") — the IDestinationSettler
// fill confirmation event. topics[1] carries the indexed orderId.
var filledEventTopic = crypto.Keccak256Hash([]byte("Filled(bytes32,address)"))

const (
	monitorInitialBackoff      = 1 * time.Second
	monitorMaxBackoff          = 30 * time.Second
	monitorStableConnThreshold = 1 * time.Minute
	monitorMaxConsecutiveFails = 10
)

// Monitor subscribes to Filled events on the destination chain and notifies the
// FillManager when a fill is confirmed. Safe for concurrent use.
type Monitor struct {
	cfg     Config
	manager *FillManager
	logger  *zap.Logger
}

// NewMonitor creates a Monitor wired to the given FillManager.
func NewMonitor(cfg Config, manager *FillManager, logger *zap.Logger) *Monitor {
	return &Monitor{cfg: cfg, manager: manager, logger: logger}
}

// Run subscribes to the destination chain and reconnects with exponential backoff
// on failure. Blocks until ctx is cancelled or the consecutive failure limit is reached.
func (m *Monitor) Run(ctx context.Context) error {
	backoff := monitorInitialBackoff
	consecutiveFails := 0
	for {
		start := time.Now()
		err := m.subscribe(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}

		if time.Since(start) > monitorStableConnThreshold {
			backoff = monitorInitialBackoff
			consecutiveFails = 0
		} else {
			consecutiveFails++
		}

		if consecutiveFails >= monitorMaxConsecutiveFails {
			return fmt.Errorf("giving up after %d consecutive failures: %w", monitorMaxConsecutiveFails, err)
		}

		m.logger.Warn("destination chain subscription ended, reconnecting",
			zap.Error(err),
			zap.Int("consecutive_fails", consecutiveFails),
			zap.Duration("backoff", backoff),
		)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, monitorMaxBackoff)
	}
}

func (m *Monitor) subscribe(ctx context.Context) error {
	client, err := ethclient.DialContext(ctx, m.cfg.DestRPCURL)
	if err != nil {
		return fmt.Errorf("dial rpc: %w", err)
	}
	defer client.Close()

	addresses := make([]common.Address, len(m.cfg.DestSettlers))
	for i, a := range m.cfg.DestSettlers {
		addresses[i] = common.HexToAddress(a)
	}

	query := ethereum.FilterQuery{
		Addresses: addresses,
		Topics:    [][]common.Hash{{filledEventTopic}},
	}

	logs := make(chan ethtypes.Log, 64)
	sub, err := client.SubscribeFilterLogs(ctx, query, logs)
	if err != nil {
		return fmt.Errorf("subscribe filter logs: %w", err)
	}
	defer sub.Unsubscribe()

	m.logger.Info("subscribed to destination chain",
		zap.Uint64("chain_id", m.cfg.DestChainID),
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
		return // reorged-out log; the fill goroutine's deadline will handle expiry
	}
	if len(log.Topics) < 2 {
		return
	}
	orderID := log.Topics[1].Hex()
	m.manager.Notify(orderID, log.TxHash.Hex())
}

func min(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
