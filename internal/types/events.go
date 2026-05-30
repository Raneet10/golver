package types

import "time"

// DetectedOrder is the message published to orders.detected after the chain
// listener sees an ERC-7683 Open event. The raw ABI-encoded ResolvedCrossChainOrder
// is carried as-is so the order decoder can decode it independently.
type DetectedOrder struct {
	OrderID       string    `json:"order_id"`       // indexed orderId from topics[1]
	OriginSettler string    `json:"origin_settler"` // IOriginSettler contract address
	TxHash        string    `json:"tx_hash"`
	BlockNumber   uint64    `json:"block_number"`
	ChainID       uint64    `json:"chain_id"`
	LogIndex      uint      `json:"log_index"`
	RawData       string    `json:"raw_data"` // hex-encoded log.Data (ABI-encoded ResolvedCrossChainOrder)
	DetectedAt    time.Time `json:"detected_at"`
}

// DecodedOrder is the message published to orders.decoded after the order decoder
// has successfully ABI-decoded the ResolvedCrossChainOrder. All big.Int and bytes32
// fields are represented as strings to keep the message JSON-safe.
type DecodedOrder struct {
	OrderID          string               `json:"order_id"`
	OriginSettler    string               `json:"origin_settler"`
	TxHash           string               `json:"tx_hash"`
	BlockNumber      uint64               `json:"block_number"`
	ChainID          uint64               `json:"chain_id"`
	User             string               `json:"user"`
	OriginChainID    string               `json:"origin_chain_id"` // uint256 as decimal string
	FillDeadline     uint32               `json:"fill_deadline"`   // unix timestamp
	MaxSpend         []OutputMsg          `json:"max_spend"`
	MinReceived      []OutputMsg          `json:"min_received"`
	FillInstructions []FillInstructionMsg `json:"fill_instructions"`
	DecodedAt        time.Time            `json:"decoded_at"`
}

// OutputMsg is the JSON-safe representation of an ERC-7683 Output used in Kafka messages.
type OutputMsg struct {
	Token     string `json:"token"`     // bytes32 as 0x-prefixed hex
	Amount    string `json:"amount"`    // uint256 as decimal string
	Recipient string `json:"recipient"` // bytes32 as 0x-prefixed hex
	ChainID   string `json:"chain_id"`  // uint256 as decimal string
}

// FillInstructionMsg is the JSON-safe representation of an ERC-7683 FillInstruction used in Kafka messages.
type FillInstructionMsg struct {
	DestChainID        uint64 `json:"dest_chain_id"`
	DestinationSettler string `json:"destination_settler"` // bytes32 as 0x-prefixed hex
	OriginData         string `json:"origin_data"`         // bytes as 0x-prefixed hex
}

// DecodeFailure is published to orders.dlq.decode when the decoder cannot process
// a DetectedOrder. Carries the original message so it can be retried manually.
type DecodeFailure struct {
	Original DetectedOrder `json:"original"`
	Reason   string        `json:"reason"`
	FailedAt time.Time     `json:"failed_at"`
}

// AuctionWon is published to orders.auction.won after the Auction Service has
// selected a winning solver. Consumed by the Fill Executor.
type AuctionWon struct {
	OrderID       string    `json:"order_id"`
	WinningSolver string    `json:"winning_solver"` // solver's Ethereum address
	FeeBps        int       `json:"fee_bps"`
	EstimatedMs   int       `json:"estimated_ms"`
	WonAt         time.Time `json:"won_at"`
}

// OrderFilled is published to orders.filled after the Fill Executor confirms an
// ERC-7683 Filled event on the destination chain. Consumed by the Settlement Monitor.
type OrderFilled struct {
	OrderID       string    `json:"order_id"`
	WinningSolver string    `json:"winning_solver"`
	FillTxHash    string    `json:"fill_tx_hash"`
	DestChainID   uint64    `json:"dest_chain_id"`
	FilledAt      time.Time `json:"filled_at"`
}

// FillFailure is published to orders.dlq.fill when the fill deadline passes without
// a confirmed fill on the destination chain.
type FillFailure struct {
	OrderID  string    `json:"order_id"`
	Reason   string    `json:"reason"`
	FailedAt time.Time `json:"failed_at"`
}

// OrderSettled is published to orders.settled after the Settlement Monitor confirms
// a Settled event on the origin chain, meaning the solver has been reimbursed.
type OrderSettled struct {
	OrderID          string    `json:"order_id"`
	WinningSolver    string    `json:"winning_solver"`
	SettlementTxHash string    `json:"settlement_tx_hash"`
	OriginChainID    uint64    `json:"origin_chain_id"`
	SettledAt        time.Time `json:"settled_at"`
}
