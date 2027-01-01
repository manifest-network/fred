package placement

import (
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// These are disjoint results of deciding one lease. A deferred denial
// cannot carry writable rows. A placement update cannot keep the old
// denial pending. Unknown results abort the transaction.
type inventoryDecision interface{ inventoryDecision() }
type inventoryPreserved struct{}
type inventoryFenced struct{ dispute inventoryDispute }
type inventoryUnresolved struct{ dispute inventoryDispute }
type inventoryChange struct {
	placement Placement
	lifecycle *lifecycleCapability // nil preserves the existing lifecycle
	retained  bool
}

func (inventoryPreserved) inventoryDecision()  {}
func (inventoryFenced) inventoryDecision()     {}
func (inventoryUnresolved) inventoryDecision() {}
func (*inventoryChange) inventoryDecision()    {}

// Only one protection applies. The locked capture chooses the strongest
// one before handing the decision to the pure transition. Zero is invalid.
type inventoryProtection uint8

const (
	inventoryWritable inventoryProtection = iota + 1
	inventoryOperationActive
	inventoryMaintenancePending
	inventoryClaimed
	inventorySuperseded
)

// The reducer has no Store, mutable session, clock or persistence handle.
type inventoryInput struct {
	owner      inventoryOwner
	report     inventoryReport
	prior      inventoryDispute
	observed   bool
	only       inventoryPositiveObservation
	protection inventoryProtection
	complete   bool
	now        time.Time
}

func (input inventoryInput) decide() inventoryDecision {
	owner, report := input.owner, input.report
	switch report.kind {
	case noReport, rejectedReport, multipleReporters, overlapReport,
		unpairedProvisionReport, unpairedRetentionReport, retentionReport, provisionReport:
	default:
		return nil // Unknown evidence must abort the whole batch.
	}
	switch input.protection {
	case inventoryWritable, inventoryOperationActive, inventoryMaintenancePending,
		inventoryClaimed, inventorySuperseded:
	default:
		return nil
	}
	record, c := owner.record, owner.capability
	if _, lost := record.LostBackend(); lost {
		return inventoryPreserved{}
	}
	report.identity = owner.compare(report, input.prior.RestrictTenant)
	denial := owner.reconcileDispute(input.prior, report)
	pending := input.prior.Revision != 0
	var inFlight bool
	switch input.protection {
	case inventorySuperseded:
		if !pending && !denial.stronger() && input.represented(report) {
			return inventoryFenced{}
		}
		return inventoryUnresolved{dispute: input.prior}
	case inventoryMaintenancePending:
		// Preserve the exact command rows. Its durable denial fences
		// only this lease, leaving other leases free to make progress.
		if denial.Revision != 0 && denial.RestrictTenant == "" {
			return inventoryFenced{dispute: denial}
		}
		return input.deferObservation(report, denial)
	case inventoryClaimed:
		return input.deferObservation(report, denial)
	case inventoryOperationActive:
		inFlight = true
	case inventoryWritable:
	default:
		return nil
	}
	if (!pending || denial.RestrictTenant != "") && (inFlight || (c.retired && record.Attempt == "")) && report.canReaffirm(owner.lease, record, c) {
		record.Conflict, record.ConflictOwnersUnknown, record.untrustedPositive = false, false, false
		record.ConflictBackends = nil
		return owner.restrictTenant(&inventoryChange{placement: record}, denial.RestrictTenant)
	}
	// An active operation can only delay a positive on the same owner.
	// A different backend, a partial retention, or a contradiction on an
	// absent placement row (which has no revision to defer a dispute on)
	// is denial-only evidence.
	conflictingName := (record.Backend != "" && record.Backend != report.name) ||
		(record.Attempt != "" && record.Attempt != report.name) ||
		(record.Backend == "" && record.Attempt == "" && c.backend != "" && c.backend != report.name)
	active := inFlight && !conflictingName && (record.revision != 0 || len(denial.Backends) == 0) &&
		(report.kind == provisionReport ||
			(report.kind == retentionReport && (input.complete || record.CanResolveUntrustedPositive(report.name))))
	if active && (!pending || denial.RestrictTenant != "") {
		return input.deferObservation(report, denial)
	}
	if inFlight && report.kind == noReport && denial.RestrictTenant != "" {
		return input.deferObservation(report, denial)
	}
	if len(denial.Backends) != 0 && denial.RestrictTenant == "" {
		return disputeInventory(record, c, denial, input.now)
	}
	var change *inventoryChange
	if !active && report.kind != noReport {
		change = owner.project(report, input.complete, input.now)
	}
	return owner.restrictTenant(change, denial.RestrictTenant)
}

func (dispute inventoryDispute) stronger() bool {
	return dispute.RestrictTenant != "" || dispute.RequireConflict || len(dispute.Backends) > 1
}

// A prior withdrawal can cover a repeated contradiction. It cannot
// cover a new tenant limit or a physical ownership dispute.
func (input inventoryInput) deferObservation(report inventoryReport, denial inventoryDispute) inventoryDecision {
	if input.prior.Revision == 0 && !denial.stronger() && input.represented(report) {
		return inventoryFenced{}
	}
	return inventoryUnresolved{dispute: denial}
}

// A failed read or later omission cannot broaden an established route.
// The restriction also applies when no other field would change.
func (owner inventoryOwner) restrictTenant(change *inventoryChange, tenant string) inventoryDecision {
	if change == nil && tenant == "" {
		return inventoryPreserved{}
	}
	if tenant != "" && (change == nil || ((!change.placement.Conflict || change.placement.untrustedPositive) &&
		(change.lifecycle == nil || !change.lifecycle.principal.valid()))) {
		if change == nil {
			change = &inventoryChange{placement: owner.record}
		}
		if change.lifecycle == nil {
			change.lifecycle = &owner.capability
		}
		change.lifecycle.localTenant = tenant
	}
	return change
}

func validRetentionTenant(tenant string) bool {
	return tenant != "" && strings.TrimSpace(tenant) != "" && utf8.ValidString(tenant)
}

func (report inventoryReport) retentionTenantForOwner(record Placement, tenant string) string {
	if !validRetentionTenant(tenant) {
		return ""
	}
	if record.Attempt != "" && (!record.attemptRequestSnapshot.Valid() ||
		tenant == record.attemptRequestSnapshot.Tenant()) {
		return ""
	}
	return tenant
}

// A newly learned restriction is not redundant while an operation owns
// the record, even if the reporting backend is unchanged.
// tenantForOwner excludes an observation of the new attempt itself.
// It can narrow only the generation that survives a refusal.
func (report inventoryReport) tenantForOwner(record Placement) string {
	if report.identity == ownerContradiction {
		return ""
	}
	switch report.kind {
	case retentionReport, unpairedRetentionReport:
		if report.identity != ownerNeutral {
			return ""
		}
		return report.retentionTenantForOwner(record, report.principal.tenant)
	case provisionReport, unpairedProvisionReport:
		if report.identity == ownerNeutral || report.identity == ownerMatching || report.identity == ownerEarlier {
			if report.principal.valid() && (record.Attempt == "" ||
				(report.identity != ownerMatching && report.generation.Kind != LifecycleObservationUnknown)) {
				return report.principal.tenant
			}
		}
		if report.kind == unpairedProvisionReport && report.hasRetention {
			return report.retentionTenantForOwner(record, report.retention.tenant)
		}
		return ""
	case overlapReport:
		if report.principal.valid() && report.generation.validKind() && (record.Attempt == "" ||
			(report.generation.Kind != LifecycleObservationUnknown &&
				record.attemptRequestSnapshot.Valid() &&
				report.principal.tenant != record.attemptRequestSnapshot.Tenant())) {
			return report.principal.tenant
		}
		return report.retentionTenantForOwner(record, report.retention.tenant)
	default:
		return ""
	}
}

func (report inventoryReport) newTenant(record Placement, c lifecycleCapability) string {
	if record.Backend != report.name || (record.Attempt == "" && record.attemptOperationID.Valid()) ||
		c.localTenant != "" || c.principal.valid() || c.rawCorrupt || (c.backend == "" && !c.localStorage.Valid()) {
		return ""
	}
	return report.tenantForOwner(record)
}

func (owner inventoryOwner) project(report inventoryReport, complete bool, now time.Time) *inventoryChange {
	record, exists, c := owner.record, owner.exists, owner.capability
	if record.unusable && !record.Conflict && (c.backend == "" || c.backend != report.name) {
		// A damaged placement needs a surviving independent owner before
		// a single reporter can repair it.
		return &inventoryChange{placement: projectConflict(record, true, report.reporters, now)}
	}
	if report.kind == multipleReporters || (record.Conflict && !record.CanResolveUntrustedPositive(report.name)) {
		return &inventoryChange{placement: projectConflict(record, exists, report.reporters, now)}
	}
	hold := func() *inventoryChange {
		return &inventoryChange{placement: projectUntrustedPositive(record, exists, report.reporters, now)}
	}
	switch report.kind {
	case overlapReport:
		if report.reaffirmsOwner() {
			return nil
		}
		return hold()
	case rejectedReport, unpairedProvisionReport:
		return hold()
	case unpairedRetentionReport:
		if !report.untrusted && report.identity == ownerNeutral && record.representsRetention(report.reporters) {
			return nil
		}
		return hold()
	case retentionReport:
		known := record.Backend == report.name && record.CanResolveUntrustedPositive(report.name) && report.sole
		if !complete && !known {
			if record.representsRetention(report.reporters) {
				return nil
			}
			return hold()
		}
	case provisionReport:
		// Only a live row can supply a generation.
	default:
		return nil
	}
	if record.Attempt == "" && record.Backend == "" && (c.retired || c.rawCorrupt) {
		// Preserve terminal absence proof for a detached, spent owner.
		return hold()
	}
	switch report.identity {
	case ownerNeutral, ownerMatching, ownerEarlier, ownerUnbound:
		// Only these observations can reach adoption.
	default:
		return hold()
	}
	if c.retired && record.Attempt == "" {
		if record.unusable || record.Backend != report.name || !c.routesRestore(record) {
			conflict := projectConflict(record, true, report.reporters, now)
			if len(conflict.ConflictBackends) < 2 {
				conflict.ConflictOwnersUnknown = true
			}
			return &inventoryChange{placement: conflict}
		}
		if record.Conflict && report.sole && report.releasesHold(record, c, complete) {
			record.Conflict, record.ConflictOwnersUnknown, record.untrustedPositive = false, false, false
			record.ConflictBackends = nil
			return &inventoryChange{placement: record}
		}
		return nil
	}
	if record.Conflict && !report.releasesHold(record, c, complete) {
		return nil
	}
	return owner.adopt(report, complete, now)
}

func (report inventoryReport) reaffirmsOwner() bool {
	return report.identity == ownerMatching && report.principal.valid()
}

// A sole reporter can account for the endpoint named by an existing
// transient hold. Resolving that hold also needs evidence of the owner.
func (report inventoryReport) coversHold(record Placement, c lifecycleCapability) bool {
	return report.sole && !record.unusable && record.CanResolveUntrustedPositive(report.name) &&
		c.usable() && lifecycleBindingProblem(record, c) == ""
}

// A busy operation may recover from an observation-only hold without
// replacing any owner, principal, operation field or generation. This
// decision and its consumption both occur under the Store lock.
func (report inventoryReport) canReaffirm(lease string, record Placement, c lifecycleCapability) bool {
	if report.kind != provisionReport || !report.reaffirmsOwner() || !report.coversHold(record, c) {
		return false
	}
	if record.Attempt != "" {
		return validAttemptMetadata(lease, record.attemptOperationID, record.attemptOperationKind,
			record.attemptRestoreSourceLeaseUUID, record.attemptPayloadFingerprint,
			record.attemptRequestSnapshot, record.attemptCallbackPair)
	}
	return record.Backend == report.name && (c.retired ||
		(report.generation.Kind == LifecycleObservationTyped && report.principal == c.principal))
}

func (report inventoryReport) refutes(record Placement) bool {
	if record.Conflict && !record.untrustedPositive {
		return false
	}
	if report.kind == multipleReporters {
		return true
	}
	return report.identity == ownerContradiction
}

// Only an already known retention owner may be reaffirmed on a partial
// sweep. A retained row cannot settle or establish an attempt.
func (report inventoryReport) releasesHold(record Placement, c lifecycleCapability, complete bool) bool {
	if !record.CanResolveUntrustedPositive(report.name) || (!complete && !report.sole) {
		return false
	}
	if report.kind == retentionReport {
		return record.Backend == report.name || (complete && record.Attempt == "")
	}
	if record.Backend == "" && record.Attempt == "" {
		return true
	}
	return report.reaffirmsOwner() ||
		(c.backend == "" && !record.attemptOperationID.Valid() && report.identity == ownerNeutral)
}

// Look only at the issued barriers for this sweep and the same comparison
// used by the ordinary transition. A reversible hold does not cover a
// contradictory identity, even if the reporter name is unchanged.
func (input inventoryInput) represented(report inventoryReport) bool {
	record := input.owner.record
	if !input.observed || len(report.reporters) == 0 {
		return false
	}
	if record.Conflict && !record.untrustedPositive {
		candidates := placementCandidateBackends(record)
		for _, name := range report.reporters {
			if _, covered := candidates[name]; !covered {
				return false
			}
		}
		return true
	}
	if report.kind == overlapReport {
		return report.reaffirmsOwner()
	}
	if input.only.class == 0 || len(report.reporters) != 1 {
		return false
	}
	// A committed lifecycle withdrawal cannot be undone by this or a
	// later positive. A repeated contradiction adds no new authority.
	c, present := input.owner.capability, input.owner.hasCapability
	if report.identity == ownerContradiction && record.Backend == report.name && record.Attempt == "" &&
		c.backend == report.name && c.quarantined && !c.retired && c.attemptBackend == "" &&
		!c.localStorage.Valid() && !c.needsPersistence {
		return true
	}
	// A busy confirmed owner may keep the same durable hold across
	// arbitrarily many incomplete identity reads. The hold already
	// denies use of this lease. It must not stall unrelated leases.
	held := input.protection == inventoryOperationActive && record.Attempt == "" &&
		record.Backend == report.name && report.coversHold(record, c)
	switch report.identity {
	case ownerMatching, ownerNeutral:
	case ownerRejected:
		if !held {
			return false
		}
	default:
		return false
	}
	switch report.kind {
	case unpairedRetentionReport:
		if report.untrusted {
			return false
		}
		seen := input.only == (inventoryPositiveObservation{backendName: report.name, class: inventoryPositiveRetention})
		return seen && record.representsRetention(report.reporters)
	case retentionReport:
		seen := input.only == (inventoryPositiveObservation{backendName: report.name, class: inventoryPositiveRetention})
		return seen && (held || record.representsRetention(report.reporters))
	case provisionReport:
		seen := input.only == (inventoryPositiveObservation{backendName: report.name, class: inventoryPositiveProvision})
		if !seen || !present {
			return false
		}
		if record.Attempt != "" {
			// An unsettled attempt is not represented until projected; only
			// an explicit observation of the already-confirmed incumbent
			// generation on the same backend is already represented.
			return record.Backend == report.name && report.identity == ownerNeutral &&
				report.generation.Kind != LifecycleObservationUnknown &&
				c.usable() && !c.retired && c.backend == report.name &&
				lifecycleObservationConsistent(report.generation, true, c)
		}
		return record.Backend == report.name || slices.Contains(record.ConflictBackends, report.name)
	}
	return false
}

func (owner inventoryOwner) adopt(report inventoryReport, complete bool, now time.Time) *inventoryChange {
	record, exists := owner.record, owner.exists
	prior, hadLifecycle := owner.capability, owner.hasCapability
	name := report.name
	candidate := projectPositivePlacement(record, exists, name, now)
	c, persist, settled := owner.positiveLifecycle(report)
	if settled {
		// Preserve the exact operation fields for callback recovery.
		candidate.Attempt = ""
	}
	if report.kind == provisionReport && complete &&
		c.usable() && !c.retired && c.attemptBackend == "" && c.backend == name &&
		(!exists || record.Attempt == "" || settled) && canonicalLeaseUUID(owner.lease) &&
		(report.generation.Kind == LifecycleObservationLegacy || report.generation.Kind == LifecycleObservationTyped) &&
		report.principal.valid() && report.principal.providerUUID == owner.providerUUID &&
		lifecycleObservationConsistent(report.generation, true, c) && c.principal == (runtimePrincipal{}) {
		c.principal = report.principal
		persist = true
	}
	if persist && record.Attempt == "" && !record.unusable && !prior.rawCorrupt {
		// Local routing is positive evidence. A generic quarantine, a
		// missing lifecycle, or an outstanding operation never suffices.
		// A clean retention read can bind an older anonymous placement.
		switch {
		case report.kind == retentionReport && prior.backend == name &&
			record.Backend == name && prior.usable() && prior.boundRetentionOwner(record, owner.providerUUID):
			c.localStorage = report.storageID
		case report.kind == retentionReport && complete &&
			!record.attemptOperationID.Valid() && prior.backend == "" && prior.attemptBackend == "" &&
			(!exists || record.Backend == name || record.CanResolveUntrustedPositive(name)):
			c.localStorage = report.storageID
		case report.kind == provisionReport && report.generation.Kind == LifecycleObservationUnknown &&
			!exists && !hadLifecycle:
			c.localStorage = report.storageID
		}
	}
	// A newly discovered incumbent can predate the outstanding attempt.
	// Only its own observed tenant may constrain its future local route.
	if tenant := report.tenantForOwner(record); tenant != "" && persist && !settled &&
		!c.principal.valid() && c.localTenant == "" && (c.backend == name || c.localStorage.Valid()) {
		c.localTenant = tenant
	}
	change := &inventoryChange{placement: candidate, retained: report.kind == retentionReport && c.localStorage.Valid()}
	if persist {
		change.lifecycle = &c
	}
	return change
}
