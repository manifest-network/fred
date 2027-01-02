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
	Backend     string                `json:"backend"`
	OperationID operation.OperationID `json:"operation_id"`
}

func (wait attemptAbsenceWait) matches(p Placement) bool {
	_, lost := p.LostBackend()
	return !lost && p.Attempt != "" && p.Attempt == wait.Backend &&
		p.attemptOperationID.Valid() && p.attemptOperationID == wait.OperationID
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
		if !wait.OperationID.Valid() {
			return errors.New("invalid attempt absence wait operation ID")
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

// Caller holds at least s.mu.RLock. Any other reporter or unresolved boundary rules out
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

func (s *Store) supersedesEarlierProvisionLocked(claim AttemptClaim) bool {
	earlier := s.earlierProvisionLocked(claim)
	return earlier != nil && earlier.nonce == claim.nonce && earlier.projection != nil &&
		earlier.projection == s.currentInventoryProjection && earlier.projection.epoch == s.authorityEpoch
}

func (s *Store) supersedesProvisionLocked(token AttemptToken, terminal *terminalRecovery) bool {
	if terminal == nil || !terminal.claim.Valid() || terminal.claim.placement.attemptToken() != token {
		return false
	}
	return s.supersedesEarlierProvisionLocked(terminal.claim.placement)
}

func (s *Store) refuseClaimedAttempt(claim AttemptClaim) (bool, error) {
	return s.refuseUnderClaim(claim, nil)
}

// A wait outlives a successful callback or offline repair until the next
// inventory or topology commit. It never applies to a replacement attempt.
// Caller holds at least s.mu.RLock.
func (s *Store) leaseAwaitsAttemptAbsenceLocked(leaseUUID string) bool {
	wait, exists := s.attemptAbsenceWaits[leaseUUID]
	return exists && wait.matches(s.cache[leaseUUID])
}

// Preflight chain rejection with the exact typed claim so an in-flight
// callback cannot borrow recovery's earlier-provision exception.
func (s *Store) checkCallbackAttemptRejection(claim CallbackSettlementClaim) error {
	if !claim.Valid() || claim.placement.issuer != s {
		return ErrInvalidAttemptToken
	}
	return s.checkAttemptRejection(claim.placement, false)
}

func (s *Store) checkRecoveryAttemptRejection(claim RecoveryCallbackClaim) error {
	if !claim.Valid() || claim.placement.issuer != s {
		return ErrInvalidAttemptToken
	}
	return s.checkAttemptRejection(claim.placement, true)
}

func (s *Store) checkAttemptRejection(claim AttemptClaim, allowEarlierRecovery bool) error {
	if err := s.reattestRuntimeAuthority(); err != nil {
		return err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.matchAttemptClaimLocked(claim) {
		return ErrOperationSettlementGenerationUnavailable
	}
	if claim.kind != attemptClaimUnresolved {
		return nil
	}
	maySupersede := allowEarlierRecovery && s.supersedesEarlierProvisionLocked(claim)
	_, matches, err := s.checkAttemptRefusalLocked(claim.attemptToken(), maySupersede)
	if err != nil {
		return err
	}
	if !matches {
		return ErrOperationSettlementGenerationUnavailable
	}
	return nil
}

// Caller holds at least s.mu.RLock.
func (s *Store) checkAttemptRefusalLocked(token AttemptToken, maySupersede bool) (Placement, bool, error) {
	p, matches := s.matchAttemptTokenLocked(token)
	if !matches {
		return Placement{}, false, nil
	}
	if p.State() == StateUnusable || p.Conflict {
		return Placement{}, false, fmt.Errorf("%w: lease %q", ErrUnusablePlacement, token.leaseUUID)
	}
	// Refusal is destructive. A target seen in inventory may already
	// be live, even when the sender or an exact callback says otherwise.
	// Unrelated positives (including a source dispute) do not block it.
	if s.leaseAwaitsAttemptAbsenceLocked(token.leaseUUID) {
		return Placement{}, false, ErrUnprojectedInventoryPositive
	}
	if len(s.unprojectedPositives[token.leaseUUID]) != 0 && !maySupersede {
		return Placement{}, false, ErrUnprojectedInventoryPositive
	}
	return p, true, nil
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
	p, matches, err := s.checkAttemptRefusalLocked(token, s.supersedesProvisionLocked(token, terminal))
	if err != nil || !matches {
		return false, err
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
