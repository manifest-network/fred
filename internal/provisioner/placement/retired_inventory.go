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
	record, exists := s.cache[leaseUUID]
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
		return projectUntrustedPositive(record, exists, reporters, now), true
	}
	// A damaged placement alone is not evidence of retirement. The ordinary
	// projection can recover a matching live owner while preserving any
	// unresolved attempt quarantine in the independent lifecycle row.
	if !c.retired {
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
	record := s.cache[lease]
	generation := sealedLifecycleObservation(row.LifecycleGeneration())
	principal := runtimePrincipal{tenant: row.Tenant(), providerUUID: row.ProviderUUID()}
	if record.Attempt != "" {
		return s.compareAttemptOwner(record, c, row.BackendName(), generation, principal)
	}
	// A local retention-only route has no saved generation. It is still
	// bound to this provider and to any preserved original request.
	if c.backend != "" && (c.backend != row.BackendName() || !lifecycleObservationConsistent(generation, true, c)) {
		return ownerContradiction
	}
	if principal == (runtimePrincipal{}) {
		return ownerNeutral
	}
	// A truncated row cannot supply a principal. An independently
	// contradictory field still refutes the saved identity.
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
	if c.backend == "" || generation.Kind == LifecycleObservationUnknown {
		return ownerNeutral
	}
	return ownerMatching
}

// An outstanding attempt and its previous owner can both be represented on
// one backend. A report matching the older generation cannot settle the new
// attempt. Compare the principal only to the generation that was reported.
func (s *Store) compareAttemptOwner(
	record Placement, c lifecycleCapability, name string, generation LifecycleObservation, observed runtimePrincipal,
) ownerEvidence {
	request := record.attemptRequestSnapshot
	id, err := lifecycleIDForOperation(record.attemptOperationID)
	knownAttempt := err == nil && record.Attempt == name && c.attemptBackend == name &&
		c.attemptID == id && request.Valid()
	unknown := generation.Kind == LifecycleObservationUnknown
	current := c.backend == name && lifecycleObservationConsistent(generation, true, c)
	attempt := knownAttempt && (unknown || (generation.Kind == LifecycleObservationTyped && generation.ID == id))
	// A duplicate request may discover a previously unknown generation
	// already installed on the same backend. Keep that teardown owner and
	// the outstanding attempt separate. This cannot undo a prior hold.
	earlier := knownAttempt && !record.Conflict && record.Backend == "" && c.backend == "" &&
		!attempt && (generation.Kind == LifecycleObservationTyped || generation.Kind == LifecycleObservationLegacy)
	if earlier {
		if (strings.TrimSpace(observed.tenant) != "" && observed.tenant != request.Tenant()) ||
			(strings.TrimSpace(observed.providerUUID) != "" && observed.providerUUID != s.providerUUID) {
			return ownerContradiction
		}
		// This row is neither redundant with the durable marker nor a
		// contradiction. A skipped projection must keep recovery pending.
		return ownerRejected
	}
	if !current && !attempt {
		if !knownAttempt && c.backend != name {
			return ownerRejected
		}
		return ownerContradiction
	}
	if strings.TrimSpace(observed.providerUUID) != "" && observed.providerUUID != s.providerUUID {
		return ownerContradiction
	}
	if strings.TrimSpace(observed.tenant) != "" {
		current = current && (!c.principal.valid() || observed.tenant == c.principal.tenant)
		attempt = attempt && observed.tenant == request.Tenant()
		if !current && !attempt {
			return ownerContradiction
		}
	}
	if observed == (runtimePrincipal{}) {
		return ownerNeutral
	}
	if !observed.valid() {
		return ownerRejected
	}
	if !attempt || unknown {
		return ownerNeutral
	}
	if request.ProviderUUID() != observed.providerUUID {
		return ownerContradiction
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
	name := record.Backend
	if record.Attempt != "" {
		name = record.Attempt
	}
	if name == "" {
		return ownerRejected
	}
	overlap, present := snapshot.PairedOverlap(s.inventoryEvidence, name, lease, s.backendStorageIDs[name])
	if !present {
		return ownerRejected
	}
	evidence := s.compareOwnerLocked(lease, c, overlap.Provision())
	if evidence == ownerMatching && (record.Attempt != "" || record.State() != StateConfirmed ||
		!c.principal.valid() || !c.routesRestore(record)) {
		return ownerRejected
	}
	return evidence
}
