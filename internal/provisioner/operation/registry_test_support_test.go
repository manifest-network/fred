package operation

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"

	"github.com/google/uuid"

	"github.com/manifest-network/fred/internal/operationid"
)

var errOperationIDSequenceExhausted = errors.New("operation ID sequence exhausted")

func newRegistry(operationSeed, claimSeed uint64) *Registry {
	return newRegistryWithObserver(operationSeed, claimSeed, nil)
}

func newRegistryWithObserver(
	operationSeed, claimSeed uint64,
	observer func(int),
) *Registry {
	registry := newRegistryBase(claimSeed, observer)
	// Deterministic allocation exists only for package tests. Production
	// constructors install randomOperationID so an ID observed by one
	// backend reveals nothing about another backend's current or future ID.
	registry.operationIDSource = func() (OperationID, error) {
		if operationSeed == math.MaxUint64 {
			return OperationID{}, errOperationIDSequenceExhausted
		}
		operationSeed++
		return deterministicOperationID(operationSeed), nil
	}
	return registry
}

// deterministicOperationID is used only by package-private deterministic test
// construction. Production constructors always install randomOperationID.
func deterministicOperationID(sequence uint64) OperationID {
	var input [8]byte
	binary.BigEndian.PutUint64(input[:], sequence)
	digest := sha256.Sum256(input[:])
	var value uuid.UUID
	copy(value[:], digest[:len(value)])
	value[6] = (value[6] & 0x0f) | 0x40
	value[8] = (value[8] & 0x3f) | 0x80
	id, err := operationid.Parse(value.String())
	if err != nil {
		panic(err)
	}
	return id
}

// The methods below give the registry tests short forms of calls production
// makes inline.

// snapshot is the causal boundary of captureReconciliationBoundary without its
// in-flight lease set.
func (registry *Registry) snapshot() TrackerSnapshot {
	return registry.captureReconciliationBoundary().snapshot
}

// tryClaimCallback claims terminal settlement as a callback does. A callback
// may settle while the backend call is executing, but not while its callback
// URL and durable intent are still being prepared.
func (registry *Registry) tryClaimCallback(leaseUUID string, id OperationID) SettlementResult {
	return registry.tryClaimSettlement(leaseUUID, id, SettlementTerminal, settlementCallback)
}

// tryClaimTimeout claims terminal settlement as the timeout loop does: only
// after the synchronous backend call has returned accepted and the operation
// is active.
func (registry *Registry) tryClaimTimeout(leaseUUID string, id OperationID) SettlementResult {
	return registry.tryClaimSettlement(leaseUUID, id, SettlementTerminal, settlementTimeout)
}

// tryClaimDeprovision claims deprovision settlement for the exact operation.
func (registry *Registry) tryClaimDeprovision(leaseUUID string, id OperationID) SettlementResult {
	return registry.tryClaimSettlement(leaseUUID, id, SettlementDeprovision, settlementDeprovision)
}
