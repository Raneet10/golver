package settlementmonitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	gkafka "github.com/raneet/golver/internal/kafka"
	"github.com/raneet/golver/internal/repository"
	"github.com/raneet/golver/internal/types"
)

type settlementJob struct {
	orderID       string
	solver        string
	originChainID uint64
	// settleCh receives the on-chain tx hash when the Monitor sees the Settled event.
	settleCh chan string
}

// SettlementManager tracks orders waiting for on-chain settlement and routes
// Settled events from the Monitor to the correct waiting goroutine.
// Safe for concurrent use.
type SettlementManager struct {
	active map[string]*settlementJob
	mu     sync.RWMutex
	repo   repository.OrderRepository
	pub    *gkafka.Publisher
	cfg    Config
	logger *zap.Logger
}

// NewSettlementManager creates a SettlementManager wired to the given repo, publisher, and config.
func NewSettlementManager(
	repo repository.OrderRepository,
	pub *gkafka.Publisher,
	cfg Config,
	logger *zap.Logger,
) *SettlementManager {
	return &SettlementManager{
		active: make(map[string]*settlementJob),
		repo:   repo,
		pub:    pub,
		cfg:    cfg,
		logger: logger,
	}
}

// Recover re-registers orders left in SETTLING state from a previous run and
// starts monitoring goroutines for them. Must be called before the consumer and
// monitor start processing new events.
func (m *SettlementManager) Recover(ctx context.Context) error {
	orders, err := m.repo.GetByStatus(ctx, repository.StatusSettling)
	if err != nil {
		return fmt.Errorf("query settling orders: %w", err)
	}
	for _, o := range orders {
		if o.OriginChainID != int64(m.cfg.OriginChainID) {
			continue
		}
		solver := ""
		if o.WinningSolverID != nil {
			solver = *o.WinningSolverID
		}
		job := m.newJob(o.OrderID, solver, uint64(o.OriginChainID))
		go m.run(ctx, job)
		m.logger.Info("recovered in-flight settlement", zap.String("order_id", o.OrderID))
	}
	return nil
}

// Start transitions an order from FILLED to SETTLING and launches a monitoring
// goroutine. Returns nil (and commits the Kafka message) if another instance has
// already taken the order.
func (m *SettlementManager) Start(ctx context.Context, filled types.OrderFilled) error {
	// For a single-origin deployment the fill's dest chain equals this instance's
	// origin chain. Skip orders that belong to a different origin chain.
	if filled.DestChainID != m.cfg.OriginChainID {
		return nil
	}

	if err := m.repo.UpdateStatus(ctx, filled.OrderID, repository.StatusFilled, repository.StatusSettling); err != nil {
		if errors.Is(err, repository.ErrCASFailed) {
			m.logger.Info("order already being settled by another instance, skipping",
				zap.String("order_id", filled.OrderID),
			)
			return nil
		}
		return fmt.Errorf("update status: %w", err)
	}

	job := m.newJob(filled.OrderID, filled.WinningSolver, filled.DestChainID)
	go m.run(ctx, job)
	return nil
}

// Notify is called by the Monitor when a Settled event is observed on-chain.
func (m *SettlementManager) Notify(orderID, txHash string) {
	m.mu.RLock()
	job, ok := m.active[orderID]
	m.mu.RUnlock()
	if !ok {
		return
	}
	select {
	case job.settleCh <- txHash:
	default:
		// Already delivered (duplicate event).
	}
}

func (m *SettlementManager) newJob(orderID, solver string, originChainID uint64) *settlementJob {
	job := &settlementJob{
		orderID:       orderID,
		solver:        solver,
		originChainID: originChainID,
		settleCh:      make(chan string, 1),
	}
	m.mu.Lock()
	m.active[orderID] = job
	m.mu.Unlock()
	return job
}

func (m *SettlementManager) run(ctx context.Context, job *settlementJob) {
	defer func() {
		m.mu.Lock()
		delete(m.active, job.orderID)
		m.mu.Unlock()
	}()

	timer := time.NewTimer(m.cfg.SettlementTimeout)
	defer timer.Stop()

	select {
	case txHash := <-job.settleCh:
		m.onSettled(ctx, job, txHash)
	case <-timer.C:
		// Settlement hasn't arrived within the timeout window. The solver has
		// already filled, so we can't fail the order — the funds are locked in
		// the contract until the proof arrives. Log and leave the order in SETTLING
		// so Recover() picks it up on the next restart.
		m.logger.Warn("settlement timeout, will retry on next restart",
			zap.String("order_id", job.orderID),
			zap.Duration("timeout", m.cfg.SettlementTimeout),
		)
	case <-ctx.Done():
	}
}

func (m *SettlementManager) onSettled(ctx context.Context, job *settlementJob, txHash string) {
	if err := m.repo.UpdateSettled(ctx, job.orderID, txHash); err != nil {
		if errors.Is(err, repository.ErrCASFailed) {
			m.logger.Warn("settlement already recorded by another instance",
				zap.String("order_id", job.orderID),
			)
		} else {
			m.logger.Error("failed to update order to settled",
				zap.Error(err),
				zap.String("order_id", job.orderID),
			)
		}
		return
	}

	settled := types.OrderSettled{
		OrderID:          job.orderID,
		WinningSolver:    job.solver,
		SettlementTxHash: txHash,
		OriginChainID:    job.originChainID,
		SettledAt:        time.Now().UTC(),
	}
	payload, err := json.Marshal(settled)
	if err != nil {
		m.logger.Error("failed to marshal OrderSettled", zap.Error(err))
		return
	}
	if err := m.pub.Publish(ctx, m.cfg.ProducerTopic, []byte(job.orderID), payload); err != nil {
		m.logger.Error("failed to publish OrderSettled", zap.Error(err))
		return
	}

	m.logger.Info("order settled",
		zap.String("order_id", job.orderID),
		zap.String("settlement_tx", txHash),
		zap.String("solver", job.solver),
	)
}
