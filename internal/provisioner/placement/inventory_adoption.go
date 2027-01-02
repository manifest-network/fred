package placement

import (
	"time"

	"github.com/manifest-network/fred/internal/backendidentity"
)

// A first rejected read can create a placement before any owner exists.
// This is the only such row that may lack a lifecycle on disk. A known
// owner, an attempt, lost storage and an ordinary conflict cannot be one.
func (p Placement) isUnownedHold() bool {
	return !p.unusable && !p.SetAt.IsZero() && p.lostBackend == "" &&
		p.Backend == "" && p.Attempt == "" && !p.attemptOperationID.Valid() &&
		len(p.ConflictBackends) == 1 && p.CanResolveUntrustedPositive(p.ConflictBackends[0])
}

func (p Placement) unownedHoldReporter() string {
	if p.revision == 0 || !p.isUnownedHold() {
		return ""
	}
	return p.ConflictBackends[0]
}

// A clean first provision can follow an unowned hold. The presence of
// any lifecycle row, even a quarantine sentinel, rules out discovery.
func (owner inventoryOwner) firstDiscovery(name string) bool {
	return name != "" && !owner.hasCapability && (!owner.exists || owner.record.unownedHoldReporter() == name)
}

// A competing backend can later be retired. Keep any narrower rights
// established by the incumbent in the same sweep or a later one.
func (owner inventoryOwner) preserveSurvivor(report assessedReport, conflict Placement, complete bool) *inventoryChange {
	if owner.withdrawsAmbiguousAttemptLineage(report) {
		if !conflict.ConflictOwnersUnknown {
			conflict.untrustedPositive = true
		}
		withdrawn := owner.capability.withoutRestoreLineage()
		return &inventoryChange{placement: conflict, lifecycle: &withdrawn}
	}
	retiredAttached := owner.record.Backend == report.name && owner.capability.backend == report.name && owner.capability.retired
	needHold := report.survivor == survivorHeld ||
		(report.survivor == survivorRetained && !owner.capability.quarantined && !retiredAttached)
	if report.survivor == survivorRetained && complete && owner.record.Backend == report.name &&
		owner.capability.backend == report.name && !owner.capability.retired {
		if owner.record.Attempt == "" || owner.capability.quarantined ||
			owner.canPinRetention(report, conflict, complete) {
			return owner.retain(report, complete, conflict)
		}
		needHold = true
	}
	if needHold && !conflict.ConflictOwnersUnknown {
		conflict.untrustedPositive = true
	}
	return &inventoryChange{placement: conflict}
}

// adopt is reached only for a trusted provision or retention after the
// owner, hold and dispute checks. Decide the placement and the lifecycle
// together so that an attempt and its marker cannot be promoted separately.
func (owner inventoryOwner) adopt(report assessedReport, complete bool, now time.Time) *inventoryChange {
	record, c := owner.record, owner.capability
	name := report.name
	candidate := projectPositivePlacement(record, owner.exists, name, now)
	if report.kind == retentionReport {
		return owner.retain(report, complete, candidate)
	}
	change := &inventoryChange{placement: candidate}
	if c.rawCorrupt {
		return change // Preserve the undecodable row verbatim.
	}
	change.lifecycle = &c
	switch {
	case record.Attempt != "":
		switch report.identity {
		case ownerMatching:
			c = promoteAttemptLifecycle(name, record.attemptOperationID, record.attemptRequestSnapshot)
			change.placement.Attempt = "" // Preserve the request for callback recovery.
			return change
		case ownerEarlier:
			c.backend, c.id = name, report.generation.ID
			// An earlier generation discovered alongside an unowned attempt
			// must agree with that attempt's tenant even when the first read
			// omits its legacy principal, matching a direct cross-tenant read.
			// Without backend tenant attestation, quarantine c so the unverified
			// earlier generation cannot be pinned or routed for the attempt's tenant.
			if report.incumbentTenant == "" {
				c.quarantined = true
			}
			if !c.principal.valid() && c.localTenant == "" && record.attemptRequestSnapshot.Valid() &&
				record.attemptRequestSnapshot.ProviderUUID() == owner.providerUUID {
				c.localTenant = record.attemptRequestSnapshot.Tenant()
			}
		case ownerNeutral:
			if owner.attemptMarker(name) != markerUsable {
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
			if !report.storageID.Valid() {
				c.backend = name
			}
		default:
			c = quarantinedLifecycle()
		}
	case !c.usable() || c.backend != name:
		c.quarantined = true
	}

	if report.kind == provisionReport && complete && record.Attempt == "" &&
		c.usable() && !c.retired && c.attemptBackend == "" && c.backend == name &&
		report.storageID.Valid() &&
		canonicalLeaseUUID(owner.lease) && (report.generation.Kind == LifecycleObservationLegacy ||
		report.generation.Kind == LifecycleObservationTyped) && report.principal.valid() &&
		report.principal.providerUUID == owner.providerUUID && c.principal == (runtimePrincipal{}) {
		c.principal = report.principal
		c.localTenant = ""
	}
	report.narrow(&c)
	return change
}

func (owner inventoryOwner) incumbentRetentionBound(report assessedReport) bool {
	prior, record := owner.capability, owner.record
	if prior.localTenant == "" && !prior.principal.valid() && report.priorTenant != "" && report.namesOwner(prior) {
		prior.localTenant = report.priorTenant
	}
	tenantMatch := (report.principal.tenant == "" && prior.acceptsTenant(record.attemptRequestSnapshot.Tenant())) ||
		(report.principal.tenant != "" && prior.acceptsTenant(report.principal.tenant))
	return report.incumbentTenant != "" ||
		((prior.principal.valid() || prior.localTenant != "") && tenantMatch)
}

// matchesRestorePin reports whether capability carries an active storage-bound
// restore pin matching storageID.
func (capability lifecycleCapability) matchesRestorePin(storageID backendidentity.ID) bool {
	return capability.hasRestorePin() && storageID == capability.localStorage
}

// boundAttemptRetention reports whether a retention report on report.name
// belongs to an unretired attached incumbent with an intact restore route
// whose tenant binds safely to the pending attempt.
func (owner inventoryOwner) boundAttemptRetention(report assessedReport) bool {
	record, c := owner.record, owner.capability
	return (record.Backend == report.name || record.Backend == "") && record.Attempt == report.name &&
		c.backend == report.name && !c.retired &&
		lifecycleBindingProblem(record, c) == "" &&
		(c.usable() || c.matchesRestorePin(report.storageID)) &&
		owner.incumbentRetentionBound(report)
}

// withdrawsAmbiguousAttemptLineage reports whether a trusted retention or
// Unknown provision observation on the attempted backend cannot be separated
// from a pending attempt, requiring immediate restore-lineage withdrawal.
func (owner inventoryOwner) withdrawsAmbiguousAttemptLineage(report assessedReport) bool {
	record, c := owner.record, owner.capability
	if record.Attempt == "" || record.Attempt != report.name || c.rawCorrupt ||
		(!c.usable() && !c.hasRestorePin()) {
		return false
	}
	if c.backend != report.name && (!owner.storageIncumbent(report.inventoryReport) || !c.hasRestorePin()) {
		return false
	}
	return (report.survivor == survivorRetained || report.ambiguousUnknown) &&
		!owner.incumbentRetentionBound(report)
}

func (report assessedReport) narrow(c *lifecycleCapability) {
	if report.incumbentTenant != "" && !c.principal.valid() && c.localTenant == "" && report.namesOwner(*c) {
		c.localTenant = report.incumbentTenant
	}
}

// Retention can preserve an attempt marker, never promote its generation.
func (owner inventoryOwner) retain(report assessedReport, complete bool, candidate Placement) *inventoryChange {
	record, c := owner.record, owner.capability
	change := &inventoryChange{placement: candidate}
	if c.rawCorrupt {
		return change
	}
	change.lifecycle = &c
	if record.Attempt != "" && owner.attemptMarker(report.name) == markerUsable &&
		(c.backend == "" || (c.retired && c.backend == report.name)) {
		report.narrow(&c)
		return change
	}
	if owner.canPinRetention(report, candidate, complete) {
		c.localStorage = report.storageID
	} else if owner.firstDiscovery(report.name) && c.backend == "" && !c.localStorage.Valid() {
		c.backend = report.name
	}
	c.quarantined = true
	report.narrow(&c)
	change.retained = complete && !record.unusable && !candidate.Conflict &&
		c.pinnedRetention(candidate, owner.providerUUID, report.storageID)
	return change
}

// A storage pin survives restart, but a fresh committed projection is
// required to use a retained generation. Never overwrite a different pin.
// An attempt blocks use even if the older owner's tenant can be identified.
func (owner inventoryOwner) canPinRetention(report assessedReport, candidate Placement, complete bool) bool {
	prior, record := owner.capability, owner.record
	if record.unusable || candidate.ConflictOwnersUnknown || prior.localStorage.Valid() || !report.storageID.Valid() {
		return false
	}
	if prior.backend == "" {
		return complete && owner.firstDiscovery(report.name) && prior.attemptBackend == ""
	}
	if !prior.usable() || prior.backend != report.name || !prior.matchesRetentionIdentity(candidate, owner.providerUUID) {
		return false
	}
	if record.Attempt != "" {
		return report.sole && (record.Backend == report.name || (record.Backend == "" && complete)) &&
			owner.incumbentRetentionBound(report) &&
			owner.attemptMarker(report.name) == markerUsable
	}
	return record.Backend == report.name || (record.Backend == "" && complete && report.sole)
}
