package placement

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/manifest-network/fred/internal/backendname"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

// attemptAbsenceWait guards one unresolved attempt whose competing conflict
// backend was removed by stopped-store retirement. Until the attempt settles
// or its backend proves the lease absent across both endpoints with its pinned
// storage identity, destructive refusal and chain rejection stay withheld for
// this exact lease, backend, and operation.
type attemptAbsenceWait struct {
	Backend     string `json:"backend"`
	OperationID string `json:"operation_id"`
}

func validateAttemptAbsenceWaits(metadata topologyMetadata) error {
	waits := metadata.AttemptAbsenceWaits
	if waits == nil {
		return nil
	}
	if len(waits) == 0 {
		return errors.New("attempt absence waits require at least one lease")
	}
	for lease, wait := range waits {
		if strings.TrimSpace(lease) == "" || !utf8.ValidString(lease) {
			return errors.New("invalid attempt absence wait lease")
		}
		if err := backendname.Validate(wait.Backend); err != nil {
			return fmt.Errorf("invalid attempt absence wait backend: %w", err)
		}
		if !slices.Contains(metadata.Topology, wait.Backend) {
			return fmt.Errorf("attempt absence wait names inactive backend %q", wait.Backend)
		}
		if _, err := operation.ParseID(wait.OperationID); err != nil {
			return fmt.Errorf("invalid attempt absence wait operation ID: %w", err)
		}
	}
	return nil
}

// Every key is a barrier, including a nil value. Only a provision received
// before a claim can be superseded by that claim's terminal callback. The
// receipt belongs to the first claim even if it releases without settling.
// Neither this ordering nor a committed projection is inferred on reopen.
type inventoryReceipts map[inventoryPositiveObservation]*earlierProvision

type earlierProvision struct {
	nonce      uint64
	projection *inventoryProjectionMarker
}

// Caller holds s.mu. Any other reporter or unresolved boundary rules out
// the exception. Repeated reads of the same endpoint invalidate it too.
func (s *Store) earlierProvisionLocked(claim AttemptClaim) *earlierProvision {
	boundaries := s.unprojectedPositives[claim.leaseUUID]
	reporters := boundaries[s.pendingInventorySweepID]
	if claim.kind != attemptClaimUnresolved || len(boundaries) != 1 || len(reporters) != 1 {
		return nil
	}
	return reporters[inventoryPositiveObservation{backendName: claim.backendName, class: inventoryPositiveProvision}]
}

// Only authenticated recovery after terminal chain settlement can supersede
// an earlier exact observation. Ordinary refusals have no such authority.
type terminalRecovery struct{ claim RecoveryCallbackClaim }

func (s *Store) supersedesProvisionLocked(token AttemptToken, terminal *terminalRecovery) bool {
	if terminal == nil || !terminal.claim.Valid() || terminal.claim.placement.attemptToken() != token {
		return false
	}
	claim := terminal.claim.placement
	earlier := s.earlierProvisionLocked(claim)
	return earlier != nil && earlier.nonce == claim.nonce && earlier.projection != nil &&
		earlier.projection == s.currentInventoryProjection && earlier.projection.epoch == s.authorityEpoch
}

func (s *Store) refuseClaimedAttempt(claim AttemptClaim) (bool, error) {
	return s.refuseUnderClaim(claim, nil)
}

// Caller holds at least s.mu.RLock. Stopped-store retirement can strip a
// competing conflict backend without observing the surviving attempt. Keep
// refusal and chain rejection withheld for that exact attempt until it
// settles or its backend proves absence with its pinned storage identity.
func (s *Store) attemptAwaitsBackendInventoryLocked(
	leaseUUID, backendName string, operationID operation.OperationID,
) bool {
	wait, exists := s.attemptAbsenceWaits[leaseUUID]
	return exists && backendName != "" && operationID.Valid() &&
		wait.Backend == backendName && wait.OperationID == operationID.String()
}

// Caller holds at least s.mu.RLock.
func (s *Store) leaseAwaitsAttemptAbsenceLocked(leaseUUID string) bool {
	wait, exists := s.attemptAbsenceWaits[leaseUUID]
	if !exists {
		return false
	}
	p := s.cache[leaseUUID]
	return p.Attempt == wait.Backend && p.attemptOperationID.Valid() &&
		p.attemptOperationID.String() == wait.OperationID
}

func (s *Store) checkAttemptRejection(claim AttemptClaim) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.matchAttemptClaimLocked(claim) {
		return ErrOperationSettlementGenerationUnavailable
	}
	if claim.kind == attemptClaimUnresolved &&
		s.attemptAwaitsBackendInventoryLocked(claim.leaseUUID, claim.backendName, claim.operationID) {
		return ErrUnprojectedInventoryPositive
	}
	return nil
}

// refuseUnderClaim clears only the exact unresolved attempt reserved by
// claim. An already-confirmed generation is verified without demoting it. The
// live claim is consumed for every valid settlement attempt; a failed durable
// write leaves unresolved authority intact for callback retry.
func (s *Store) refuseUnderClaim(claim AttemptClaim, terminal *terminalRecovery) (bool, error) {
	if !claim.Valid() || claim.issuer != s || (terminal != nil && terminal.claim.placement != claim) {
		return false, ErrInvalidAttemptToken
	}
	if err := s.reattestRuntimeAuthority(); err != nil {
		s.releaseAttemptClaim(claim)
		return false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.consumeAttemptClaimLocked(claim) {
		return false, nil
	}
	if claim.kind == attemptClaimConfirmedGeneration {
		return true, nil
	}
	return s.refuseAttemptLocked(claim.attemptToken(), terminal)
}

// Caller holds s.mu.
func (s *Store) refuseAttemptLocked(token AttemptToken, terminal *terminalRecovery) (bool, error) {
	p, matches := s.matchAttemptTokenLocked(token)
	if !matches {
		return false, nil
	}
	if p.State() == StateUnusable {
		return false, fmt.Errorf("%w: lease %q", ErrUnusablePlacement, token.leaseUUID)
	}
	// Refusal is destructive. A target seen in inventory may already
	// be live, even when the sender or an exact callback says otherwise.
	// Unrelated positives (including a source dispute) do not block it.
	if s.attemptAwaitsBackendInventoryLocked(token.leaseUUID, token.backendName, token.operationID) {
		return false, ErrUnprojectedInventoryPositive
	}
	if len(s.unprojectedPositives[token.leaseUUID]) != 0 && !s.supersedesProvisionLocked(token, terminal) {
		return false, ErrUnprojectedInventoryPositive
	}

	if p.Backend == "" {
		if err := s.deleteLocked(token.leaseUUID, "refuse typed placement attempt"); err != nil {
			return false, err
		}
		return true, nil
	}

	if err := s.clearRefusedAttemptLocked(
		token.leaseUUID, p, token.backendName, token.operationID,
		"refuse typed placement attempt",
	); err != nil {
		return false, err
	}
	return true, nil
}
