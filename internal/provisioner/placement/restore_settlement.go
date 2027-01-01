package placement

import "fmt"

// ConfirmRestore consumes the exact live source claim and promotes the target
// attempt after synchronous backend acceptance. If an exact fast callback has
// already settled the target, it leaves that result untouched and still
// consumes the source claim successfully.
func (s *Store) confirmRestore(claim RestoreClaim) (bool, error) {
	outcome, err := s.settleRestore(claim, restoreSettlementConfirm)
	return outcome.consumed(), err
}

// RefuseRestore consumes the exact live source claim and clears the target
// attempt after a definitive synchronous refusal. An exact fast callback wins:
// its already-settled target is never deleted or rewritten.
func (s *Store) refuseRestore(claim RestoreClaim) (bool, error) {
	outcome, err := s.settleRestore(claim, restoreSettlementRefuse)
	return outcome.consumed(), err
}

// AbandonRestore consumes the exact live source claim without changing the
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
)

// The result binds source consumption to the target observed under the
// same lock. Only an exact positive may supersede a synchronous refusal.
type restoreSettlementResult uint8

const (
	restoreClaimMissing restoreSettlementResult = iota
	restoreSourceConsumed
	restoreTargetConfirmed
	restoreTargetPreserved
)

func (r restoreSettlementResult) consumed() bool {
	return r == restoreSourceConsumed || r == restoreTargetConfirmed || r == restoreTargetPreserved
}

// Caller holds s.mu after runtime authority has been attested.
func (s *Store) confirmedRestoreLocked(target Placement, token AttemptToken) bool {
	if target.State() != StateConfirmed || target.Backend != token.backendName ||
		target.Attempt != "" || !target.matchesOperation(token) {
		return false
	}
	id, err := lifecycleIDForOperation(token.operationID)
	if err != nil {
		return false
	}
	auth := s.authorizeLifecycleLocked(token.leaseUUID, id)
	return auth.Authorized() && auth.Backend() == token.backendName
}

// Classify an already-promoted exact restore target independently of later
// transient holds, terminal retirement, disputes, or quarantine so a late
// synchronous refusal can never misreport a live workload as rolled back.
// Caller holds s.mu after runtime authority has been attested.
func (s *Store) settledPromotedRestoreLocked(
	target Placement, token AttemptToken,
) (restoreSettlementResult, error) {
	if s.confirmedRestoreLocked(target, token) {
		return restoreTargetConfirmed, nil
	}
	id, err := lifecycleIDForOperation(token.operationID)
	c, hasCap := s.lifecycleCache[token.leaseUUID]
	if err == nil && hasCap && !c.rawCorrupt && c.backend == token.backendName && c.id == id &&
		!c.quarantined && !s.inventoryDisputedLocked(token.leaseUUID) &&
		(!target.Conflict || target.untrustedPositive) {
		return restoreTargetConfirmed, nil
	}
	return restoreSourceConsumed, ErrOperationSettlementGenerationUnavailable
}

func (s *Store) settleRestore(claim RestoreClaim, settlement restoreSettlement) (restoreSettlementResult, error) {
	switch settlement {
	case restoreSettlementConfirm, restoreSettlementRefuse, restoreSettlementAbandon:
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
				s.attemptAwaitsBackendInventoryLocked(claim.target.leaseUUID, claim.target.backendName, claim.target.operationID) {
				return restoreSourceConsumed, ErrUnprojectedInventoryPositive
			}
			if settlement == restoreSettlementRefuse && target.State() == StateConfirmed &&
				target.Backend == claim.target.backendName {
				// Inventory established a physical owner at a newer revision
				// while the attempt stays live; release the source without
				// rolling back that owner or reporting rollback applied.
				return restoreTargetPreserved, nil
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
		_, err := s.refuseAttemptLocked(claim.target, nil)
		return restoreSourceConsumed, err

	default:
		return restoreSourceConsumed, ErrInvalidRestoreClaim
	}
}
