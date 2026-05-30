package repository

import (
	"context"
	"errors"
	"time"
)

// ErrCASFailed is returned when an optimistic-lock update finds the row in an
// unexpected state, indicating another instance has already processed it.
var ErrCASFailed = errors.New("status precondition not met")

// OrderStatus represents the lifecycle state of a cross-chain order.
type OrderStatus string

// StatusDetected and its siblings enumerate every valid OrderStatus value.
const (
	StatusDetected       OrderStatus = "DETECTED"
	StatusDecoded        OrderStatus = "DECODED"
	StatusAuctionOpen    OrderStatus = "AUCTION_OPEN"
	StatusAuctionWon     OrderStatus = "AUCTION_WON"
	StatusFilling        OrderStatus = "FILLING"
	StatusFilled         OrderStatus = "FILLED"
	StatusSettling       OrderStatus = "SETTLING"
	StatusSettled        OrderStatus = "SETTLED"
	StatusAuctionExpired OrderStatus = "AUCTION_EXPIRED"
	StatusFillFailed     OrderStatus = "FILL_FAILED"
)

// Order is the persistent record for a cross-chain order tracked through its lifecycle.
type Order struct {
	OrderID          string
	OriginChainID    int64
	DestChainID      int64
	UserAddress      string
	FillDeadline     time.Time
	Status           OrderStatus
	RawOrder         []byte // JSONB — the full DecodedOrder message
	WinningSolverID  *string
	FillTxHash       *string // set when status transitions to FILLED
	SettlementTxHash *string // set when status transitions to SETTLED
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// OrderRepository is the storage interface for order lifecycle state.
// All writes must be idempotent: Upsert and UpdateStatus should be safe to
// call multiple times with the same arguments (Kafka at-least-once delivery).
type OrderRepository interface {
	Upsert(ctx context.Context, order Order) error
	GetByID(ctx context.Context, id string) (Order, error)
	GetByStatus(ctx context.Context, status OrderStatus) ([]Order, error)
	// UpdateStatus transitions an order from `from` to `to`. Returns an error
	// if the order is not currently in the `from` state (CAS semantics).
	UpdateStatus(ctx context.Context, id string, from, to OrderStatus) error

	// UpdateAuctionWinner atomically sets status to AUCTION_WON and records the
	// winning solver address. Returns ErrCASFailed if the order is not in DECODED
	// state — another instance may have already won the race.
	UpdateAuctionWinner(ctx context.Context, orderID, solverAddress string) error

	// UpdateFilled atomically transitions to FILLED and stores the fill transaction
	// hash. Returns ErrCASFailed if the order is not in FILLING state.
	UpdateFilled(ctx context.Context, orderID, txHash string) error

	// UpdateSettled atomically transitions to SETTLED and stores the settlement
	// transaction hash. Returns ErrCASFailed if the order is not in SETTLING state.
	UpdateSettled(ctx context.Context, orderID, txHash string) error
}
