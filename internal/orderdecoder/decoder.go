package orderdecoder

import (
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/ethereum/go-ethereum/accounts/abi"

	"github.com/raneet/golver/internal/types"
)

// openEventABI is the canonical ERC-7683 Open event ABI. Structs are represented
// as tuples. This must match the deployed IOriginSettler contract exactly.
const openEventABI = `[{
	"type": "event",
	"name": "Open",
	"inputs": [
		{"name": "orderId", "type": "bytes32", "indexed": true},
		{"name": "resolvedOrder", "type": "tuple", "indexed": false, "components": [
			{"name": "user",          "type": "address"},
			{"name": "originChainId", "type": "uint256"},
			{"name": "fillDeadline",  "type": "uint32"},
			{"name": "maxSpend",      "type": "tuple[]", "components": [
				{"name": "token",     "type": "bytes32"},
				{"name": "amount",    "type": "uint256"},
				{"name": "recipient", "type": "bytes32"},
				{"name": "chainId",   "type": "uint256"}
			]},
			{"name": "minReceived", "type": "tuple[]", "components": [
				{"name": "token",     "type": "bytes32"},
				{"name": "amount",    "type": "uint256"},
				{"name": "recipient", "type": "bytes32"},
				{"name": "chainId",   "type": "uint256"}
			]},
			{"name": "fillInstructions", "type": "tuple[]", "components": [
				{"name": "destinationChainId", "type": "uint64"},
				{"name": "destinationSettler", "type": "bytes32"},
				{"name": "originData",         "type": "bytes"}
			]}
		]}
	]
}]`

// contractABI is parsed once at startup and reused for every decode call.
var contractABI abi.ABI

func init() {
	var err error
	contractABI, err = abi.JSON(strings.NewReader(openEventABI))
	if err != nil {
		// Invalid ABI is a programming error, not a runtime error.
		panic(fmt.Sprintf("failed to parse ERC-7683 ABI: %v", err))
	}
}

// decode ABI-decodes the raw log data from a DetectedOrder.
// rawHex is the hex-encoded log.Data (non-indexed ABI parameters only).
func decode(rawHex string) (*types.ResolvedCrossChainOrder, error) {
	data, err := hex.DecodeString(rawHex)
	if err != nil {
		return nil, fmt.Errorf("hex decode: %w", err)
	}

	// Wrapper struct matching the single non-indexed event parameter.
	// go-ethereum maps ABI component names to struct fields via `abi` tags,
	// mirroring the pattern used by abigen-generated bindings.
	var out struct {
		ResolvedOrder types.ResolvedCrossChainOrder `abi:"resolvedOrder"`
	}

	if err := contractABI.UnpackIntoInterface(&out, "Open", data); err != nil {
		return nil, fmt.Errorf("abi unpack: %w", err)
	}

	return &out.ResolvedOrder, nil
}
