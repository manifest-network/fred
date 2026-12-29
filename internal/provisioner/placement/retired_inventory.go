package placement

import (
	"time"

	"github.com/manifest-network/fred/internal/provisioner/inventory"
)

// A retained source can still be reserved for restore after its callback has
// been consumed. For an attached tombstone with no newer attempt, inventory
// may preserve that placement or quarantine it, never replace the generation.
// The caller holds s.mu and has checked the inventory and live claim fences.
func (s *Store) projectRetiredOwnerLocked(
	fence inventoryFence, snapshot inventory.Snapshot, leaseUUID, backendName string, now time.Time,
) (Placement, bool) {
	record := s.cache[leaseUUID]
	capability := s.lifecycleCache[leaseUUID]
	if record.Backend == "" || record.Attempt != "" || record.unusable ||
		!capability.retired || !capability.usable() || capability.backend != record.Backend {
		return Placement{}, false
	}
	if record.Conflict {
		if !record.CanResolveUntrustedPositive(backendName) {
			// Ordinary and multi-owner conflicts still accumulate new reporters.
			return Placement{}, false
		}
		// An idle registry after restart gives no stronger evidence than a live
		// operation. Only the same complete, typed reaffirmation can clear a hold.
		proof := s.observeQuarantineReaffirmationLocked(fence, snapshot, leaseUUID)
		if restored, ok := proof.placementLocked(s); ok {
			return restored, true
		}
		return record, true
	}
	if backendName == record.Backend {
		// Retention alone carries no generation. Treat complete and partial
		// reports alike, without masking a contradictory provision in the pair.
		if _, provisioned := snapshot.Provision(s.inventoryEvidence, backendName, leaseUUID); provisioned {
			if s.trustedProvisionDurablyRepresentedLocked(snapshot, backendName, leaseUUID) {
				return record, true
			}
		} else if snapshot.RetentionReporter(s.inventoryEvidence, backendName, leaseUUID) {
			return record, true
		}
	}
	return projectUntrustedPositive(record, true, []string{backendName}, now), true
}
