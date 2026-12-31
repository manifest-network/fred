package placement

import (
	"strings"
	"time"

	"github.com/manifest-network/fred/internal/provisioner/inventory"
)

// Inventory has three ways to fall short of reaffirming an existing owner.
// Silence can preserve an existing route. A truncated read withholds it
// until exact evidence returns. An affirmative contradiction cannot be
// resolved by a later report from the same endpoint.
type ownerEvidence uint8

const (
	ownerRejected ownerEvidence = iota
	ownerNeutral
	ownerMatching
	ownerContradiction
)

// The caller holds s.mu and checked the inventory and live claim fences.
// Return false only for an ordinary projection or a newer attempt.
func (s *Store) projectRetiredOwnerLocked(
	fence inventoryFence, snapshot inventory.Snapshot, leaseUUID, backendName string, now time.Time,
) (Placement, bool) {
	record := s.cache[leaseUUID]
	c := s.lifecycleCache[leaseUUID]
	if record.Attempt != "" {
		return Placement{}, false
	}
	// A detached, spent or unreadable record is never a new owner. Keep
	// the sole rejected reporter eligible for terminal absence proof.
	// This branch also runs after reopen, while the record has no owner.
	if record.Backend == "" && (c.retired || c.rawCorrupt) {
		reporters := []string{backendName}
		if c.backend != "" && c.backend != backendName {
			reporters = append(reporters, c.backend)
		}
		return projectUntrustedPositive(record, true, reporters, now), true
	}
	// A damaged placement alone is not evidence of retirement. The ordinary
	// projection can recover a matching live owner while preserving any
	// unresolved attempt quarantine in the independent lifecycle row.
	missingOwner := record.attemptOperationID.Valid() && c.backend == ""
	if !c.retired {
		// A corrupt or missing generation cannot transfer custody to a
		// different backend. The known owner still needs teardown and repair.
		if (c.rawCorrupt || missingOwner) && record.Backend != "" && record.Backend != backendName {
			return projectConflict(record, true, []string{backendName}, now), true
		}
		return Placement{}, false
	}
	if record.Backend != backendName || record.unusable || !c.usable() || !c.routesRestore(record) {
		return disputedOwner(record, backendName, now), true
	}
	switch s.ownerEvidenceLocked(snapshot, leaseUUID, c) {
	case ownerContradiction:
		return disputedOwner(record, backendName, now), true
	case ownerRejected:
		if !record.Conflict {
			return projectUntrustedPositive(record, true, []string{backendName}, now), true
		}
	case ownerMatching:
		if record.CanResolveUntrustedPositive(backendName) {
			proof := s.observeQuarantineReaffirmationLocked(fence, snapshot, leaseUUID)
			if restored, ok := proof.placementLocked(s); ok {
				return restored, true
			}
		}
	case ownerNeutral:
		// A matching retention or missing information cannot lift a hold.
	}
	return record, true
}

func disputedOwner(record Placement, backendName string, now time.Time) Placement {
	conflict := projectConflict(record, true, []string{backendName}, now)
	// A contradictory identity on a single endpoint leaves the true owner
	// unresolved. Keep the canonical on-disk classification across reopen.
	if len(conflict.ConflictBackends) < 2 {
		conflict.ConflictOwnersUnknown = true
	}
	return conflict
}

// Caller holds at least s.mu.RLock. The supplied generation belongs to
// the placement. An exact comparison does not grant any callback rights.
func (s *Store) ownerEvidenceLocked(snapshot inventory.Snapshot, lease string, c lifecycleCapability) ownerEvidence {
	if !snapshot.TrustedReporter(s.inventoryEvidence, c.backend, lease) {
		return ownerRejected
	}
	row, ok := snapshot.Provision(s.inventoryEvidence, c.backend, lease)
	if !ok {
		if snapshot.RetentionReporter(s.inventoryEvidence, c.backend, lease) {
			return ownerNeutral
		}
		return ownerRejected
	}
	return s.compareOwnerLocked(lease, c, row)
}

// compareOwnerLocked only compares an existing identity with a sealed row.
// Even a pinned overlap cannot install a new owner or clear quarantine.
func (s *Store) compareOwnerLocked(lease string, c lifecycleCapability, row inventory.ProvisionObservation) ownerEvidence {
	generation := sealedLifecycleObservation(row.LifecycleGeneration())
	if !lifecycleObservationConsistent(generation, true, c) {
		return ownerContradiction
	}
	principal := runtimePrincipal{tenant: row.Tenant(), providerUUID: row.ProviderUUID()}
	if principal == (runtimePrincipal{}) {
		return ownerNeutral
	}
	// A truncated row cannot supply a principal. An independently
	// contradictory field still refutes the saved identity.
	record := s.cache[lease]
	if strings.TrimSpace(principal.providerUUID) != "" && principal.providerUUID != s.providerUUID {
		return ownerContradiction
	}
	if strings.TrimSpace(principal.tenant) != "" &&
		((c.principal.valid() && c.principal.tenant != principal.tenant) ||
			(record.attemptOperationID.Valid() && record.attemptRequestSnapshot.Tenant() != principal.tenant)) {
		return ownerContradiction
	}
	if !principal.valid() {
		return ownerRejected
	}
	if !c.matchesRestorePrincipal(record, principal) {
		return ownerContradiction
	}
	if generation.Kind == LifecycleObservationUnknown {
		return ownerNeutral
	}
	return ownerMatching
}

// A validated provision/retention overlap can contradict a known owner,
// or preserve an intact one. It cannot establish a missing principal or
// lift even a transient hold. Both projection and barrier discharge use
// this comparison under the Store lock.
func (s *Store) pairedOwnerEvidenceLocked(snapshot inventory.Snapshot, lease string) ownerEvidence {
	record := s.cache[lease]
	c := s.lifecycleCache[lease]
	if record.Attempt != "" || record.Backend == "" || c.backend != record.Backend {
		return ownerRejected
	}
	overlap, present := snapshot.PairedOverlap(s.inventoryEvidence, record.Backend, lease, s.backendStorageIDs[record.Backend])
	if !present {
		return ownerRejected
	}
	evidence := s.compareOwnerLocked(lease, c, overlap.Provision())
	if evidence == ownerMatching && (record.State() != StateConfirmed || !c.principal.valid() || !c.routesRestore(record)) {
		return ownerRejected
	}
	return evidence
}
