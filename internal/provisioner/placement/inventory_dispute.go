package placement

import (
	"errors"
	"slices"
	"strings"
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
	c := s.lifecycleCache[lease]
	if s.mutationRevisionLocked(lease) > fence.revision || record.revision == 0 ||
		record.Attempt != "" || record.Backend == "" || record.unusable ||
		(record.Conflict && !record.CanResolveUntrustedPositive(record.Backend)) ||
		c.backend != record.Backend || (!c.usable() && !c.retainedOn.Valid()) {
		return inventoryDispute{}, false
	}
	reporters := snapshot.LeaseReporters(s.inventoryEvidence, lease)
	contradiction := s.ownerEvidenceLocked(snapshot, lease, c) == ownerContradiction ||
		s.pairedOwnerEvidenceLocked(snapshot, lease) == ownerContradiction
	for _, name := range reporters {
		if name != record.Backend && snapshot.TrustedReporter(s.inventoryEvidence, name, lease) {
			contradiction = true
		}
	}
	if !contradiction {
		return inventoryDispute{}, false
	}
	names := append(slices.Clone(reporters), record.Backend)
	if prior := s.inventoryDisputes[lease]; prior.Revision == record.revision {
		names = append(names, prior.Backends...)
	}
	return inventoryDispute{Revision: record.revision, Backends: normalizeBackendNames(names)}, true
}

// Preserve the teardown owner and every piece of generation evidence.
// The lifecycle quarantine cannot authorize a later transition to retention.
func (c lifecycleCapability) withoutRestoreLineage() lifecycleCapability {
	c.quarantined = true
	c.retainedOn = backendidentity.ID{}
	return c
}
