package placement

import "fmt"

// confirmRestore consumes the exact live source claim and promotes the target
// attempt after synchronous backend acceptance. If an exact fast callback has
// already settled the target, it leaves that result untouched and still
// consumes the source claim successfully.
func (s *Store) confirmRestore(claim RestoreClaim) (bool, error) {
	outcome, err := s.settleRestore(claim, restoreSettlementConfirm)
	return outcome.consumed(), err
}

// abandonRestore consumes the exact live source claim without changing the
// durable target attempt. Call it for an ambiguous synchronous outcome: the
// exact backend callback or a later matching paired-generation inventory
// observation owns settlement after dispatch.
func (s *Store) abandonRestore(claim RestoreClaim) (bool, error) {
	outcome, err := s.settleRestore(claim, restoreSettlementAbandon)
	return outcome.consumed(), err
}

type restoreSettlement uint8

const (
	restoreSettlementConfirm restoreSettlement = iota + 1
	restoreSettlementRefuse
	restoreSettlementAbandon
	restoreSettlementCallbackOwned
)

// The result binds source consumption to the target observed under the
// same lock. Only an exact positive may supersede a synchronous refusal.
// Releasing the source alone never proves the target was rolled back.
type restoreSettlementResult uint8

const (
	restoreClaimMissing restoreSettlementResult = iota
	restoreSourceConsumed
	restoreTargetConfirmed
	restoreRollbackApplied
)

func (r restoreSettlementResult) consumed() bool {
	return r == restoreSourceConsumed || r == restoreTargetConfirmed || r == restoreRollbackApplied
}

// An exact promotion survives retirement or a sole transient hold. A second
// candidate, even alongside a prior hold, requires independent resolution.
// Caller holds s.mu after runtime authority has been attested.
func (s *Store) settledPromotedRestoreLocked(
	target Placement, token AttemptToken,
) (restoreSettlementResult, error) {
	id, err := lifecycleIDForOperation(token.operationID)
	c, hasCap := s.lifecycleCache[token.leaseUUID]
	if err == nil && hasCap && !c.rawCorrupt && c.backend == token.backendName && c.id == id &&
		!c.quarantined && !s.inventoryDisputedLocked(token.leaseUUID) &&
		(target.State() == StateConfirmed || target.CanResolveUntrustedPositive(token.backendName)) {
		return restoreTargetConfirmed, nil
	}
	return restoreSourceConsumed, ErrOperationSettlementGenerationUnavailable
}

func (s *Store) settleRestore(claim RestoreClaim, settlement restoreSettlement) (restoreSettlementResult, error) {
	switch settlement {
	case restoreSettlementConfirm, restoreSettlementRefuse, restoreSettlementAbandon, restoreSettlementCallbackOwned:
	default:
		return restoreClaimMissing, ErrInvalidRestoreClaim
	}
	if !claim.Valid() || claim.target.issuer != s {
		return restoreClaimMissing, ErrInvalidRestoreClaim
	}
	authorityErr := s.reattestRuntimeAuthority()

	s.mu.Lock()
	defer s.mu.Unlock()
	current, exists := s.restoreClaims[claim.target.restoreSourceLeaseUUID]
	if !exists || current != claim {
		return restoreClaimMissing, nil
	}
	// Source reservations must never leak beyond synchronous dispatch, even if
	// the target settlement write itself fails. The unresolved durable target
	// attempt is the conservative recovery state in that case.
	defer delete(s.restoreClaims, claim.target.restoreSourceLeaseUUID)
	if authorityErr != nil {
		return restoreSourceConsumed, authorityErr
	}

	if settlement == restoreSettlementAbandon {
		return restoreSourceConsumed, nil
	}
	if settlement == restoreSettlementCallbackOwned {
		if s.attemptClaimedLocked(claim.target.leaseUUID) {
			return restoreSourceConsumed, nil
		}
		target := s.cache[claim.target.leaseUUID]
		if target.Backend == claim.target.backendName && target.Attempt == "" &&
			target.matchesOperation(claim.target) {
			return s.settledPromotedRestoreLocked(target, claim.target)
		}
		return restoreSourceConsumed, nil
	}
	if s.attemptClaimedLocked(claim.target.leaseUUID) {
		return restoreSourceConsumed, fmt.Errorf("%w: lease %q", ErrAttemptClaimed, claim.target.leaseUUID)
	}

	if _, matches := s.matchAttemptTokenLocked(claim.target); !matches {
		// An exact callback or a replacement has already settled this
		// target. A disputed or revised attempt that is still present
		// needs recovery. Never report a successful rollback for it.
		target := s.cache[claim.target.leaseUUID]
		if settlement == restoreSettlementRefuse &&
			target.Backend == claim.target.backendName && target.Attempt == "" &&
			target.matchesOperation(claim.target) {
			return s.settledPromotedRestoreLocked(target, claim.target)
		}
		if target.Attempt == claim.target.backendName && target.attemptOperationID == claim.target.operationID {
			if s.inventoryDisputedLocked(claim.target.leaseUUID) ||
				len(s.unprojectedPositives[claim.target.leaseUUID]) != 0 ||
				s.leaseAwaitsAttemptAbsenceLocked(claim.target.leaseUUID) {
				return restoreSourceConsumed, ErrUnprojectedInventoryPositive
			}
			if settlement == restoreSettlementRefuse && target.State() == StateConfirmed &&
				target.Backend == claim.target.backendName {
				// Inventory established a physical owner at a newer revision
				// while the attempt stays live; release the source without
				// rolling back that owner or reporting rollback applied.
				return restoreSourceConsumed, nil
			}
			return restoreSourceConsumed, ErrOperationSettlementGenerationUnavailable
		}
		return restoreSourceConsumed, nil
	}
	switch settlement {
	case restoreSettlementConfirm:
		_, err := s.confirmAttemptLocked(claim.target)
		return restoreSourceConsumed, err

	case restoreSettlementRefuse:
		applied, err := s.refuseAttemptLocked(claim.target, nil)
		if !applied || err != nil {
			return restoreSourceConsumed, err
		}
		return restoreRollbackApplied, nil

	default:
		return restoreSourceConsumed, ErrInvalidRestoreClaim
	}
}
