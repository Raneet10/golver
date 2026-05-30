package types

import (
	"math/big"

	"github.com/ethereum/go-ethereum/common"
)

// These types mirror the ERC-7683 on-chain structs.
// The `abi` tags are required for go-ethereum's ABI decoder to map tuple
// component names to struct fields.

// Output mirrors the ERC-7683 Output on-chain struct representing a token transfer leg.
type Output struct {
	Token     [32]byte `abi:"token"`
	Amount    *big.Int `abi:"amount"`
	Recipient [32]byte `abi:"recipient"`
	ChainId   *big.Int `abi:"chainId"`
}

// FillInstruction mirrors the ERC-7683 FillInstruction struct describing how to fill an order on the destination chain.
type FillInstruction struct {
	DestinationChainId uint64   `abi:"destinationChainId"`
	DestinationSettler [32]byte `abi:"destinationSettler"`
	OriginData         []byte   `abi:"originData"`
}

// ResolvedCrossChainOrder mirrors the ERC-7683 ResolvedCrossChainOrder ABI tuple emitted in the Open event.
type ResolvedCrossChainOrder struct {
	User             common.Address    `abi:"user"`
	OriginChainId    *big.Int          `abi:"originChainId"`
	FillDeadline     uint32            `abi:"fillDeadline"` // unix timestamp
	MaxSpend         []Output          `abi:"maxSpend"`
	MinReceived      []Output          `abi:"minReceived"`
	FillInstructions []FillInstruction `abi:"fillInstructions"`
}
