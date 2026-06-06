package fillexecutor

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

type fillJob struct {
	orderID     string
	solver      string
	destChainID uint64
	// fillCh receives the on-chain tx hash when the Monitor sees the Filled event.
	fillCh chan string
}

// FillManager tracks in-flight fills and routes Filled events from the Monitor
// to the correct waiting goroutine. Safe for concurrent use.
type FillManager struct {
	active     map[string]*fillJob
	txAttempts map[string]int // re-auction retry counter per order, guarded by mu
	mu         sync.RWMutex
	repo       repository.OrderRepository
	pub        *gkafka.Publisher
	cfg        Config
	logger     *zap.Logger
}

// NewFillManager creates a FillManager wired to the given repo, publisher, and config.
func NewFillManager(
	repo repository.OrderRepository,
	pub *gkafka.Publisher,
	cfg Config,
	logger *zap.Logger,
) *FillManager {
	return &FillManager{
		active:     make(map[string]*fillJob),
		txAttempts: make(map[string]int),
		repo:       repo,
		pub:        pub,
		cfg:        cfg,
		logger:     logger,
	}
}

// Recover re-registers any orders left in FILLING state from a previous run and
// starts monitoring goroutines for them. Must be called before the consumer and
// monitor start processing new events.
func (m *FillManager) Recover(ctx context.Context) error {
	orders, err := m.repo.GetByStatus(ctx, repository.StatusFilling)
	if err != nil {
		return fmt.Errorf("query filling orders: %w", err)
	}
	for _, o := range orders {
		if o.DestChainID != int64(m.cfg.DestChainID) {
			continue
		}
		solver := ""
		if o.WinningSolverID != nil {
			solver = *o.WinningSolverID
		}
		job := &fillJob{
			orderID:     o.OrderID,
			solver:      solver,
			destChainID: uint64(o.DestChainID),
			fillCh:      make(chan string, 1),
		}
		m.mu.Lock()
		m.active[o.OrderID] = job
		m.mu.Unlock()
		go m.run(ctx, job)
		m.logger.Info("recovered in-flight fill", zap.String("order_id", o.OrderID))
	}
	return nil
}

// Start transitions an order from AUCTION_WON to FILLING and launches a
// monitoring goroutine. Returns nil (and commits the Kafka message) if another
// instance has already taken the order.
func (m *FillManager) Start(ctx context.Context, won types.AuctionWon) error {
	order, err := m.repo.GetByID(ctx, won.OrderID)
	if err != nil {
		return fmt.Errorf("get order: %w", err)
	}

	// This instance only handles fills for its configured destination chain.
	if order.DestChainID != int64(m.cfg.DestChainID) {
		return nil
	}

	if err := m.repo.UpdateStatus(ctx, won.OrderID, repository.StatusAuctionWon, repository.StatusFilling); err != nil {
		if errors.Is(err, repository.ErrCASFailed) {
			m.logger.Info("order already being filled by another instance, skipping",
				zap.String("order_id", won.OrderID),
			)
			return nil
		}
		return fmt.Errorf("update status: %w", err)
	}

	job := &fillJob{
		orderID:     won.OrderID,
		solver:      won.WinningSolver,
		destChainID: uint64(order.DestChainID),
		fillCh:      make(chan string, 1),
	}

	m.mu.Lock()
	m.active[won.OrderID] = job
	m.mu.Unlock()

	go m.run(ctx, job)
	return nil
}

// Notify is called by the Monitor when a Filled event is observed on-chain.
// It routes the fill tx hash to the waiting goroutine for that order.
func (m *FillManager) Notify(orderID, txHash string) {
	m.mu.RLock()
	job, ok := m.active[orderID]
	m.mu.RUnlock()
	if !ok {
		return
	}
	select {
	case job.fillCh <- txHash:
	default:
		// Already delivered (duplicate event).
	}
}

func (m *FillManager) run(ctx context.Context, job *fillJob) {
	defer func() {
		m.mu.Lock()
		if m.active[job.orderID] == job {
			delete(m.active, job.orderID)
		}
		m.mu.Unlock()
	}()

	timer := time.NewTimer(m.cfg.FillEventTimeout)
	defer timer.Stop()

	select {
	case txHash := <-job.fillCh:
		m.onFilled(ctx, job, txHash)
	case <-timer.C:
		m.onEventTimeout(ctx, job)
	case <-ctx.Done():
	}
}

// onEventTimeout is called when no Filled event arrives within FillEventTimeout.
// Re-auctions the order up to MaxFillAttempts times before declaring failure.
// On-chain deadline enforcement is left to the Auction Service: if fillDeadline
// has passed, auctionWindow() returns ok=false and the order is set to AUCTION_EXPIRED there.
func (m *FillManager) onEventTimeout(ctx context.Context, job *fillJob) {
	m.mu.Lock()
	prev := m.txAttempts[job.orderID]
	if prev < m.cfg.MaxFillAttempts {
		m.txAttempts[job.orderID] = prev + 1
		m.mu.Unlock()
		m.logger.Warn("no fill event observed within timeout, re-auctioning",
			zap.String("order_id", job.orderID),
			zap.Int("attempt", prev+1),
			zap.Int("max_attempts", m.cfg.MaxFillAttempts),
		)
		m.reauction(ctx, job)
		return
	}
	delete(m.txAttempts, job.orderID)
	m.mu.Unlock()

	m.logger.Warn("fill attempts exhausted, marking order failed",
		zap.String("order_id", job.orderID),
		zap.Int("attempts", prev),
	)
	m.onTimeout(ctx, job)
}

// reauction resets the order to DECODED and republishes it to the auction topic
// so the Auction Service can run a fresh bid round with a different solver.
func (m *FillManager) reauction(ctx context.Context, job *fillJob) {
	if err := m.repo.UpdateStatus(ctx, job.orderID, repository.StatusFilling, repository.StatusDecoded); err != nil {
		if !errors.Is(err, repository.ErrCASFailed) {
			m.logger.Error("failed to reset order status for re-auction",
				zap.Error(err),
				zap.String("order_id", job.orderID),
			)
		}
		return
	}

	order, err := m.repo.GetByID(ctx, job.orderID)
	if err != nil {
		m.logger.Error("failed to fetch order payload for re-auction",
			zap.Error(err),
			zap.String("order_id", job.orderID),
		)
		return
	}

	if err := m.pub.Publish(ctx, m.cfg.ReauctionTopic, []byte(job.orderID), order.RawOrder); err != nil {
		m.logger.Error("failed to republish order for re-auction",
			zap.Error(err),
			zap.String("order_id", job.orderID),
		)
		return
	}

	m.logger.Info("order re-queued for auction", zap.String("order_id", job.orderID))
}

func (m *FillManager) onFilled(ctx context.Context, job *fillJob, txHash string) {
	// Clean up any re-auction retry state from previous cycles.
	m.mu.Lock()
	delete(m.txAttempts, job.orderID)
	m.mu.Unlock()

	if err := m.repo.UpdateFilled(ctx, job.orderID, txHash); err != nil {
		if errors.Is(err, repository.ErrCASFailed) {
			m.logger.Warn("fill already recorded by another instance",
				zap.String("order_id", job.orderID),
			)
		} else {
			m.logger.Error("failed to update order to filled",
				zap.Error(err),
				zap.String("order_id", job.orderID),
			)
		}
		return
	}

	filled := types.OrderFilled{
		OrderID:       job.orderID,
		WinningSolver: job.solver,
		FillTxHash:    txHash,
		DestChainID:   job.destChainID,
		FilledAt:      time.Now().UTC(),
	}
	payload, err := json.Marshal(filled)
	if err != nil {
		m.logger.Error("failed to marshal OrderFilled", zap.Error(err))
		return
	}
	if err := m.pub.Publish(ctx, m.cfg.ProducerTopic, []byte(job.orderID), payload); err != nil {
		m.logger.Error("failed to publish OrderFilled", zap.Error(err))
		return
	}

	m.logger.Info("order filled",
		zap.String("order_id", job.orderID),
		zap.String("fill_tx", txHash),
		zap.String("solver", job.solver),
	)
}

func (m *FillManager) onTimeout(ctx context.Context, job *fillJob) {
	// txAttempts may still have an entry if a prior re-auction cycle exhausted the limit;
	// delete it here so the map does not leak.
	m.mu.Lock()
	delete(m.txAttempts, job.orderID)
	m.mu.Unlock()

	m.logger.Warn("fill deadline passed, marking order failed",
		zap.String("order_id", job.orderID),
	)

	if err := m.repo.UpdateStatus(ctx, job.orderID, repository.StatusFilling, repository.StatusFillFailed); err != nil {
		if !errors.Is(err, repository.ErrCASFailed) {
			m.logger.Error("failed to mark order fill-failed", zap.Error(err))
		}
		return
	}

	failure := types.FillFailure{
		OrderID:  job.orderID,
		Reason:   "fill deadline exceeded",
		FailedAt: time.Now().UTC(),
	}
	payload, err := json.Marshal(failure)
	if err != nil {
		m.logger.Error("failed to marshal FillFailure", zap.Error(err))
		return
	}
	if err := m.pub.Publish(ctx, m.cfg.DLQTopic, []byte(job.orderID), payload); err != nil {
		m.logger.Error("failed to publish FillFailure to DLQ", zap.Error(err))
	}
}
