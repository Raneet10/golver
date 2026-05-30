package auctionservice

import "github.com/raneet/golver/internal/types"

// SolverMsg is a message received from a solver over WebSocket.
type SolverMsg struct {
	Type string `json:"type"` // "register" | "bid"

	// register
	SolverID string   `json:"solver_id,omitempty"`
	Chains   []uint64 `json:"chains,omitempty"`

	// bid
	OrderID     string `json:"order_id,omitempty"`
	FeeBps      int    `json:"fee_bps,omitempty"`
	EstimatedMs int    `json:"estimated_ms,omitempty"`
}

// ServiceMsg is a message sent from the auction service to a solver over WebSocket.
type ServiceMsg struct {
	Type    string              `json:"type"` // "order" | "won" | "lost"
	Order   *types.DecodedOrder `json:"order,omitempty"`
	OrderID string              `json:"order_id,omitempty"`
}

// Bid is an internal representation of a solver's bid on an order.
type Bid struct {
	OrderID     string
	SolverID    string
	FeeBps      int
	EstimatedMs int
}
