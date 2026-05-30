package auctionservice

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"go.uber.org/zap"

	gkafka "github.com/raneet/golver/internal/kafka"
	"github.com/raneet/golver/internal/repository"
	"github.com/raneet/golver/internal/types"
)

type auction struct {
	order  types.DecodedOrder
	bids   chan Bid
	window time.Duration
}

// AuctionManager starts and tracks in-flight auctions. Each order gets its own
// goroutine; auctions run concurrently. Safe for concurrent use.
type AuctionManager struct {
	hub    *Hub
	active map[string]*auction
	mu     sync.RWMutex
	repo   repository.OrderRepository
	pub    *gkafka.Publisher
	cfg    Config
	logger *zap.Logger
}

// NewAuctionManager creates an AuctionManager wired to the given hub, repository, publisher, and config.
func NewAuctionManager(
	hub *Hub,
	repo repository.OrderRepository,
	pub *gkafka.Publisher,
	cfg Config,
	logger *zap.Logger,
) *AuctionManager {
	m := &AuctionManager{
		hub:    hub,
		active: make(map[string]*auction),
		repo:   repo,
		pub:    pub,
		cfg:    cfg,
		logger: logger,
	}
	hub.setManager(m)
	return m
}

// Start launches an auction for the given order in a background goroutine.
// Returns immediately; the caller should commit the Kafka offset after this.
func (m *AuctionManager) Start(ctx context.Context, order types.DecodedOrder) {
	window, ok := m.auctionWindow(order.FillDeadline)
	if !ok {
		m.logger.Warn("insufficient time before fill_deadline, expiring order",
			zap.String("order_id", order.OrderID),
		)
		if err := m.repo.UpdateStatus(ctx, order.OrderID, repository.StatusDecoded, repository.StatusAuctionExpired); err != nil {
			m.logger.Error("failed to expire order", zap.Error(err), zap.String("order_id", order.OrderID))
		}
		return
	}

	a := &auction{
		order:  order,
		bids:   make(chan Bid, 64),
		window: window,
	}

	m.mu.Lock()
	m.active[order.OrderID] = a
	m.mu.Unlock()

	var destChain uint64
	if len(order.FillInstructions) > 0 {
		destChain = order.FillInstructions[0].DestChainID
	}
	m.hub.Broadcast(order, destChain)

	go m.run(ctx, a)
}

// SubmitBid routes a bid from the hub to the correct in-flight auction.
func (m *AuctionManager) SubmitBid(bid Bid) {
	m.mu.RLock()
	a, ok := m.active[bid.OrderID]
	m.mu.RUnlock()
	if !ok {
		return // auction already closed or unknown order
	}
	select {
	case a.bids <- bid:
	default:
		m.logger.Warn("auction bid channel full", zap.String("order_id", bid.OrderID))
	}
}

func (m *AuctionManager) run(ctx context.Context, a *auction) {
	defer func() {
		m.mu.Lock()
		delete(m.active, a.order.OrderID)
		m.mu.Unlock()
	}()

	timer := time.NewTimer(a.window)
	defer timer.Stop()

	var bids []Bid
	for {
		select {
		case bid := <-a.bids:
			bids = append(bids, bid)
		case <-timer.C:
			m.close(ctx, a, bids)
			return
		case <-ctx.Done():
			return
		}
	}
}

func (m *AuctionManager) close(ctx context.Context, a *auction, bids []Bid) {
	if len(bids) == 0 {
		m.logger.Warn("no bids received, expiring order", zap.String("order_id", a.order.OrderID))
		if err := m.repo.UpdateStatus(ctx, a.order.OrderID, repository.StatusDecoded, repository.StatusAuctionExpired); err != nil {
			m.logger.Error("failed to expire order", zap.Error(err))
		}
		return
	}

	winner := selectWinner(bids)

	// CAS: only one Auction Service instance can win this UPDATE.
	if err := m.repo.UpdateAuctionWinner(ctx, a.order.OrderID, winner.SolverID); err != nil {
		if errors.Is(err, repository.ErrCASFailed) {
			m.logger.Warn("another instance already closed this auction",
				zap.String("order_id", a.order.OrderID),
			)
		} else {
			m.logger.Error("failed to record auction winner",
				zap.Error(err),
				zap.String("order_id", a.order.OrderID),
			)
		}
		return
	}

	won := types.AuctionWon{
		OrderID:       a.order.OrderID,
		WinningSolver: winner.SolverID,
		FeeBps:        winner.FeeBps,
		EstimatedMs:   winner.EstimatedMs,
		WonAt:         time.Now().UTC(),
	}
	payload, err := json.Marshal(won)
	if err != nil {
		m.logger.Error("failed to marshal AuctionWon", zap.Error(err))
		return
	}
	if err := m.pub.Publish(ctx, m.cfg.ProducerTopic, []byte(a.order.OrderID), payload); err != nil {
		m.logger.Error("failed to publish AuctionWon", zap.Error(err))
		return
	}

	m.hub.Notify(winner.SolverID, "won", a.order.OrderID)
	for _, b := range bids {
		if b.SolverID != winner.SolverID {
			m.hub.Notify(b.SolverID, "lost", a.order.OrderID)
		}
	}

	m.logger.Info("auction closed",
		zap.String("order_id", a.order.OrderID),
		zap.String("winner", winner.SolverID),
		zap.Int("fee_bps", winner.FeeBps),
		zap.Int("total_bids", len(bids)),
	)
}

// selectWinner picks the bid with the lowest fee. ETA breaks ties.
func selectWinner(bids []Bid) Bid {
	best := bids[0]
	for _, b := range bids[1:] {
		if b.FeeBps < best.FeeBps || (b.FeeBps == best.FeeBps && b.EstimatedMs < best.EstimatedMs) {
			best = b
		}
	}
	return best
}

// auctionWindow returns how long to collect bids, accounting for the time
// needed after the auction for fill execution (FillBuffer).
func (m *AuctionManager) auctionWindow(fillDeadline uint32) (time.Duration, bool) {
	remaining := time.Until(time.Unix(int64(fillDeadline), 0)) - m.cfg.FillBuffer
	if remaining <= 0 {
		return 0, false
	}
	if remaining < m.cfg.AuctionWindow {
		return remaining, true
	}
	return m.cfg.AuctionWindow, true
}
