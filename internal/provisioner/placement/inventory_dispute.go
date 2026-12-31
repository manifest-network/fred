package placement

import (
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/provisioner/inventory"
)

// inventoryDispute is denial evidence for one existing placement revision.
// Never use it to select an owner or authorize work. A sweep that actually
// commits the denial can release the pending marker in the same transaction.
type inventoryDispute struct {
	Revision uint64   `json:"revision"`
	Backends []string `json:"backends"`
}

// Caller holds at least s.mu.RLock. An outstanding dispute withdraws
// authority immediately, including between reopen and first projection.
func (s *Store) inventoryDisputedLocked(lease string) bool {
	dispute, present := s.inventoryDisputes[lease]
	return present && dispute.Revision == s.cache[lease].revision
}

func validateInventoryDisputes(metadata topologyMetadata) error {
	disputes := metadata.InventoryDisputes
	if disputes == nil {
		return nil
	}
	if metadata.PendingInventorySweepID == 0 || len(disputes) == 0 {
		return errors.New("inventory disputes require a pending sweep and at least one disputed lease")
	}
	for lease, dispute := range disputes {
		if strings.TrimSpace(lease) == "" || !utf8.ValidString(lease) || dispute.Revision == 0 ||
			validateCanonicalBackendNames(dispute.Backends, false) != nil {
			return errors.New("invalid inventory dispute")
		}
		for _, name := range dispute.Backends {
			if !slices.Contains(metadata.KnownBackends, name) {
				return errors.New("inventory dispute names an unknown backend")
			}
		}
	}
	return nil
}

// A stale sweep cannot dispute a newer placement or a generation retired
// since it began. Only a positive from the sealed, identity-checked pair can
// establish a contradiction. Silence and malformed reads do not suffice.
// Caller holds s.mu through the projection commit.
func (s *Store) fencedOwnerDisputeLocked(
	fence inventoryFence, snapshot inventory.Snapshot, lease string,
) (inventoryDispute, bool) {
	record := s.cache[lease]
	if s.mutationRevisionLocked(lease) > fence.revision || !s.contradictsOwnerLocked(snapshot, lease) {
		return inventoryDispute{}, false
	}
	names := append(snapshot.LeaseReporters(s.inventoryEvidence, lease), record.Backend, record.Attempt)
	if prior := s.inventoryDisputes[lease]; prior.Revision == record.revision {
		names = append(names, prior.Backends...)
	}
	return inventoryDispute{Revision: record.revision, Backends: normalizeBackendNames(names)}, true
}

// The same facts refute an owner during an exclusion and during ordinary
// projection. A missing lifecycle cannot excuse a second physical owner.
// Only affirmative identity evidence can turn a same-backend rejected read
// into a permanent dispute. Caller holds at least s.mu.RLock.
func (s *Store) contradictsOwnerLocked(snapshot inventory.Snapshot, lease string) bool {
	record := s.cache[lease]
	if _, lost := record.LostBackend(); lost || record.revision == 0 || record.unusable ||
		(record.Backend == "" && record.Attempt == "") || (record.Conflict && !record.untrustedPositive) {
		return false
	}
	for _, name := range snapshot.LeaseReporters(s.inventoryEvidence, lease) {
		if !snapshot.TrustedReporter(s.inventoryEvidence, name, lease) {
			continue
		}
		if name != record.Backend && name != record.Attempt {
			return true
		}
		if row, ok := snapshot.Provision(s.inventoryEvidence, name, lease); ok &&
			s.compareOwnerLocked(lease, s.lifecycleCache[lease], row) == ownerContradiction {
			return true
		}
	}
	return s.pairedOwnerEvidenceLocked(snapshot, lease) == ownerContradiction
}

// An outstanding attempt or an owner with no independent generation needs
// placement quarantine. For a known live generation withdraw only lifecycle
// authority, retaining the teardown owner and all evidence for adoption.
func (s *Store) projectDisputeLocked(lease string, names []string, now time.Time) Placement {
	record := s.cache[lease]
	c := s.lifecycleCache[lease]
	candidates := normalizeBackendNames(append(slices.Clone(names), record.Backend, record.Attempt))
	if len(candidates) > 1 {
		return projectConflict(record, true, candidates, now)
	}
	if record.Attempt != "" || c.retired || (c.backend == "" && !record.attemptOperationID.Valid()) {
		return disputedOwner(record, candidates[0], now)
	}
	return record
}

// Preserve the teardown owner and every piece of generation evidence.
// The lifecycle quarantine cannot authorize a later transition to retention.
func (c lifecycleCapability) withoutRestoreLineage() lifecycleCapability {
	c.quarantined = true
	c.retainedOn = backendidentity.ID{}
	return c
}
