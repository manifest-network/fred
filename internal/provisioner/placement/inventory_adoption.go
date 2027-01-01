package placement

import "time"

// A first rejected read can create a placement before any owner exists.
// This is the only such row that may lack a lifecycle on disk. A known
// owner, an attempt, lost storage and an ordinary conflict cannot be one.
func (p Placement) unownedHoldReporter() string {
	if p.unusable || p.revision == 0 || p.SetAt.IsZero() || p.lostBackend != "" ||
		p.Backend != "" || p.Attempt != "" || p.attemptOperationID.Valid() ||
		len(p.ConflictBackends) != 1 || !p.CanResolveUntrustedPositive(p.ConflictBackends[0]) {
		return ""
	}
	return p.ConflictBackends[0]
}

// A clean first provision can follow an unowned hold. The presence of
// any lifecycle row, even a quarantine sentinel, rules out discovery.
func (owner inventoryOwner) firstDiscovery(name string) bool {
	return name != "" && !owner.hasCapability && (!owner.exists || owner.record.unownedHoldReporter() == name)
}

// adopt is reached only for a trusted provision or retention after the
// owner, hold and dispute checks. Decide the placement and the lifecycle
// together so that an attempt and its marker cannot be promoted separately.
func (owner inventoryOwner) adopt(report assessedReport, complete bool, now time.Time) *inventoryChange {
	record, c := owner.record, owner.capability
	name := report.name
	change := &inventoryChange{placement: projectPositivePlacement(record, owner.exists, name, now)}
	if c.rawCorrupt {
		return change // Preserve the undecodable row verbatim.
	}
	change.lifecycle = &c
	switch {
	case report.kind == retentionReport:
		// There is no live observation. An attempt-only marker can
		// still settle, but retention cannot establish its generation.
		if record.Attempt != "" && c.backend == "" && owner.hasAttemptMarker(name) {
			return change
		}
		if owner.canPinRetention(report, change.placement, complete) {
			c.localStorage = report.storageID
		}
		c.quarantined = true
		change.retained = record.Attempt == "" && c.localStorage.Valid()
	case record.Attempt != "":
		switch report.identity {
		case ownerMatching:
			c = promoteAttemptLifecycle(name, record.attemptOperationID, record.attemptRequestSnapshot)
			change.placement.Attempt = "" // Preserve the request for callback recovery.
			return change
		case ownerEarlier:
			c.backend, c.id = name, report.generation.ID
		case ownerNeutral:
			if !owner.hasAttemptMarker(name) {
				c.quarantined = true
			}
		default:
			c.quarantined = true
		}
	case owner.firstDiscovery(name):
		switch report.generation.Kind {
		case LifecycleObservationLegacy:
			c = lifecycleCapability{backend: name}
		case LifecycleObservationTyped:
			c = lifecycleCapability{backend: name, id: report.generation.ID}
		case LifecycleObservationUnknown:
			c = lifecycleCapability{quarantined: true, localStorage: report.storageID}
		default:
			c = quarantinedLifecycle()
		}
	case !c.usable() || c.backend != name:
		c.quarantined = true
	}

	if report.kind == provisionReport && complete && record.Attempt == "" &&
		c.usable() && !c.retired && c.attemptBackend == "" && c.backend == name &&
		canonicalLeaseUUID(owner.lease) && (report.generation.Kind == LifecycleObservationLegacy ||
		report.generation.Kind == LifecycleObservationTyped) && report.principal.valid() &&
		report.principal.providerUUID == owner.providerUUID && c.principal == (runtimePrincipal{}) {
		c.principal = report.principal
	}
	if tenant := report.incumbentTenant; tenant != "" &&
		!c.principal.valid() && c.localTenant == "" && (c.backend == name || c.localStorage.Valid()) {
		c.localTenant = tenant
	}
	return change
}

// A storage pin survives restart, but a fresh committed projection is
// required to use a retained generation. Never overwrite a different pin.
// An attempt blocks use even if the older owner's tenant can be identified.
func (owner inventoryOwner) canPinRetention(report assessedReport, candidate Placement, complete bool) bool {
	prior, record := owner.capability, owner.record
	if record.unusable || prior.localStorage.Valid() || !report.storageID.Valid() {
		return false
	}
	if prior.backend == "" {
		return complete && record.Attempt == "" && !record.attemptOperationID.Valid() && prior.attemptBackend == "" &&
			(!owner.exists || record.Backend == report.name || record.CanResolveUntrustedPositive(report.name))
	}
	if !prior.usable() || prior.backend != report.name || !prior.matchesRetentionIdentity(candidate, owner.providerUUID) {
		return false
	}
	if record.Attempt != "" {
		return complete && report.sole && record.Backend == report.name && report.incumbentTenant != "" &&
			owner.hasAttemptMarker(report.name)
	}
	return record.Backend == report.name || (record.Backend == "" && complete && report.sole)
}
