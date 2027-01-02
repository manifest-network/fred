package placement

import (
	"slices"
	"time"
)

// These are disjoint results of deciding one lease. A deferred denial
// cannot carry writable rows. A placement update cannot keep the old
// denial pending. Unknown results abort the transaction.
type inventoryDecision interface{ inventoryDecision() }
type inventoryPreserved struct{}
type inventoryFenced struct {
	dispute  inventoryDispute
	retained bool
}
type inventoryUnresolved struct {
	dispute inventoryDispute
	barrier inventoryBarrier
}
type inventoryChange struct {
	placement     Placement
	lifecycle     *lifecycleCapability // nil preserves the existing lifecycle
	lifecycleOnly bool                 // persist lifecycle only without creating a placement row
	retained      bool
	keepPositive  inventoryBarrier // same attempt survives a non-settling update
	dispute       inventoryDispute // carried on an unowned hold before any lifecycle row exists
}

// Every unresolved observation keeps its lease fenced. An exact attempt
// is already journaled, so only that lease needs to wait in this process.
// The receipt exception is narrower and requires an actual Store claim.
type inventoryBarrier uint8

const (
	noBarrier inventoryBarrier = iota // only a row change can release a barrier
	unaccountedPositive
	identifiedAttempt
	identifiedRetention
	claimedAttempt
)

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
	owner := input.owner
	switch input.report.kind {
	case noReport, rejectedReport, multipleReporters, overlapReport,
		unpairedProvisionReport, unpairedRetentionReport, retentionReport, provisionReport:
	default:
		return nil // Unknown evidence must abort the whole batch.
	}
	if input.report.attemptReport != nil {
		if input.report.attemptReport.attemptReport != nil {
			return nil
		}
		switch input.report.attemptReport.kind {
		case rejectedReport, overlapReport, unpairedProvisionReport, unpairedRetentionReport, retentionReport, provisionReport:
		default:
			return nil
		}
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
	report := owner.assess(input.report, input.prior.RestrictTenant)
	denial := owner.reconcileDispute(input.prior, report)
	pending := input.prior.active()
	var deferAdoption bool
	switch input.protection {
	case inventorySuperseded:
		if !pending && !denial.active() && input.represented(report) {
			return inventoryFenced{}
		}
		return inventoryUnresolved{dispute: input.prior, barrier: unaccountedPositive}
	case inventoryMaintenancePending:
		// Preserve the exact command rows. Its durable denial fences
		// only this lease, leaving other leases free to make progress,
		// unless a tenant restriction accompanies an unprojected hold or
		// retention transition on this owner.
		if denial.active() && (denial.kind() != disputeTenant ||
			(!input.independentSurvivor(report) && (report.kind == noReport || input.represented(report)))) {
			return inventoryFenced{dispute: input.deferDispute(denial, report)}
		}
		return input.deferObservation(report, denial)
	case inventoryClaimed:
		return input.deferObservation(report, denial)
	case inventoryOperationActive:
		deferAdoption = true
	case inventoryWritable:
		// As with an active operation, keep the exact request and its
		// refusal barrier until settlement. Only a reversible observation
		// hold may be lifted here. The lifecycle stays quarantined.
		deferAdoption = report.kind == provisionReport && report.identity == ownerPending
	default:
		return nil
	}
	if deferAdoption && !owner.exists && owner.hasCapability && denial.narrowsOnly() {
		if report.kind == noReport {
			return inventoryFenced{dispute: denial}
		}
		// A detached generation has no placement revision to fence. Bind
		// its restriction to a hold without reattaching a busy owner.
		hold := projectUntrustedPositive(record, false, denial.Backends, input.now)
		return owner.applyNarrowing(&inventoryChange{placement: hold}, denial.RestrictTenant, denial.WithdrawRestore)
	}
	if deferAdoption && (!pending || denial.narrowsOnly()) && report.canReaffirm(owner.lease, record, c) {
		record.Conflict, record.ConflictOwnersUnknown, record.untrustedPositive = false, false, false
		record.ConflictBackends = nil
		change := &inventoryChange{placement: record}
		if record.Attempt != "" {
			change.keepPositive = input.attemptBarrier(report, denial)
		}
		return owner.applyNarrowing(change, denial.RestrictTenant, denial.WithdrawRestore)
	}
	// An active operation can only delay a positive on the same owner.
	// A different backend, a partial retention, a rejected read on a
	// non-resolvable conflict or quarantined unconflicted owner, a retention
	// on a non-resolvable conflict, or a contradiction on an absent row
	// is denial-only or survivor-preservation evidence.
	nonResolvableConflict := record.Conflict && !record.CanResolveUntrustedPositive(report.name)
	quarantinedUnconflicted := !record.Conflict && record.Attempt == "" && owner.hasCapability &&
		(c.quarantined || c.retired) && !denial.active()
	active := deferAdoption && !report.foreignBackend &&
		(report.identity != ownerRejected || (!nonResolvableConflict && !quarantinedUnconflicted)) &&
		(!nonResolvableConflict || (denial.active() && !denial.narrowsOnly()) || report.kind != retentionReport) &&
		(record.revision != 0 || len(denial.Backends) == 0 || denial.narrowsOnly()) &&
		(report.kind == provisionReport ||
			(report.kind == retentionReport && (input.complete || record.CanResolveUntrustedPositive(report.name))))
	if deferAdoption && record.Attempt != "" && denial.narrowsOnly() &&
		(active || report.kind == noReport) &&
		(report.kind == noReport || !nonResolvableConflict || record.ConflictOwnersUnknown || !input.independentSurvivor(report)) {
		// A pending restriction denies claimAttempt for the callback that
		// ends an unsettled attempt; confirmed owners with an active
		// operation either already carry a principal (attemptOperationID
		// valid) or hold a synchronous lease claim that finishes without a
		// callback. With no Store claim, commit only the narrowing and
		// never let that consume evidence of an unsettled target.
		change := &inventoryChange{placement: record}
		if active && !input.represented(report) {
			change.keepPositive = input.attemptBarrier(report, denial)
		}
		if report.identity == ownerRejected && report.kind != noReport {
			change.placement = projectUntrustedPositive(record, owner.exists, report.reporters, input.now)
		}
		return owner.applyNarrowing(change, denial.RestrictTenant, denial.WithdrawRestore)
	}
	if active && (!pending || denial.narrowsOnly()) {
		return input.deferObservation(report, denial)
	}
	if len(denial.Backends) != 0 && !denial.narrowsOnly() {
		return input.disputeInventory(report, denial)
	}
	deferCrossBackendAttempt := (!record.Conflict || record.CanResolveUntrustedPositive(report.name)) &&
		!report.sole && record.Attempt == report.name &&
		report.kind == provisionReport && report.identity == ownerMatching &&
		((c.backend != "" && c.backend != report.name) || (record.Backend != "" && record.Backend != report.name))
	if !active && ((!input.complete && owner.defersPartialAttemptRetention(report)) || deferCrossBackendAttempt) {
		if denial.narrowsOnly() {
			return owner.applyNarrowing(&inventoryChange{
				placement:    record,
				keepPositive: unaccountedPositive,
			}, denial.RestrictTenant, denial.WithdrawRestore)
		}
		return input.deferObservation(report, denial)
	}
	var change *inventoryChange
	if !active && report.kind != noReport {
		change = owner.project(report, input.complete, denial.WithdrawRestore, input.now)
		if change != nil && record.Attempt != "" &&
			(record.Conflict || deferAdoption) && change.placement.Conflict && input.observed && !input.represented(report) {
			if record.Conflict && !record.CanResolveUntrustedPositive(report.name) &&
				input.complete && !input.prior.active() && !denial.active() &&
				!report.refutes(record) && candidatesCover(record, report.reporters) {
				change.keepPositive = identifiedAttempt
			} else {
				change.keepPositive = unaccountedPositive
			}
		}
		if change == nil && record.Attempt != "" && (record.Conflict || record.unusable) && input.observed && !input.represented(report) {
			barrier := unaccountedPositive
			if !record.unusable && input.complete && !input.prior.active() && !denial.active() &&
				!report.refutes(record) && candidatesCover(record, report.reporters) {
				barrier = identifiedAttempt
			}
			if denial.narrowsOnly() {
				return owner.applyNarrowing(&inventoryChange{
					placement:    record,
					keepPositive: barrier,
				}, denial.RestrictTenant, denial.WithdrawRestore)
			}
			return inventoryUnresolved{dispute: denial, barrier: barrier}
		}
	}
	if deferAdoption && change == nil && denial.narrowsOnly() {
		return input.deferObservation(report, denial)
	}
	if denial.narrowsOnly() {
		if change == nil && !owner.exists && owner.hasCapability && report.kind == noReport {
			needsTenant := denial.RestrictTenant != "" && !c.principal.valid() && !c.rawCorrupt && c.localTenant == "" && (c.backend != "" || c.localStorage.Valid())
			needsWithdraw := denial.WithdrawRestore && !c.rawCorrupt && (c.usable() || c.hasRestorePin())
			if needsTenant || needsWithdraw {
				return owner.applyNarrowing(&inventoryChange{lifecycleOnly: true}, denial.RestrictTenant, denial.WithdrawRestore)
			}
			if denial.RestrictTenant == "" || (c.principal.valid() && c.principal.tenant == denial.RestrictTenant) || c.localTenant == denial.RestrictTenant {
				return inventoryPreserved{}
			}
		}
		if change == nil && (!owner.exists || (!owner.hasCapability && owner.record.unownedHoldReporter() != "")) {
			// An unowned absent lease or unowned hold has no lifecycle row
			// to store localTenant; keep the restriction across silence so a
			// transient omission cannot erase it (siblings still progress).
			return inventoryFenced{dispute: denial}
		}
		if change != nil && !owner.hasCapability && change.lifecycle == nil {
			if change.placement.isUnownedHold() {
				change.dispute = denial
			}
			return change
		}
	}
	return owner.applyNarrowing(change, denial.RestrictTenant, denial.WithdrawRestore)
}

func (owner inventoryOwner) defersPartialAttemptRetention(report assessedReport) bool {
	record, c := owner.record, owner.capability
	if record.Conflict || record.unusable || report.kind != retentionReport ||
		report.identity != ownerNeutral || record.Attempt != report.name ||
		owner.withdrawsAmbiguousAttemptLineage(report) {
		return false
	}
	if !c.rawCorrupt && lifecycleBindingProblem(record, c) == "" && owner.incumbentRetentionBound(report) &&
		((record.Backend == report.name && c.retired && c.backend == report.name) ||
			(c.matchesRestorePin(report.storageID) &&
				((record.Backend == report.name && c.backend == report.name) ||
					((record.Backend == "" || record.Backend == report.name) && c.backend == "")))) {
		return true
	}
	return (record.Backend == "" || record.Backend == report.name) &&
		((c.backend == "" && owner.attemptMarker(report.name) == markerUsable) ||
			(!c.retired && c.quarantined && !c.hasRestorePin() && owner.attemptMarker(report.name) == markerQuarantined))
}

// A prior withdrawal can cover a repeated contradiction. It cannot
// cover a new tenant limit or a physical ownership dispute.
func (input inventoryInput) deferObservation(report assessedReport, denial inventoryDispute) inventoryDecision {
	if !input.prior.active() && !denial.stronger() &&
		!denial.unknownOwners(input.owner.record, input.owner.capability) && input.represented(report) {
		return inventoryFenced{
			dispute:  input.deferDispute(denial, report),
			retained: !denial.active() && input.complete && report.kind == retentionReport && input.preservesRetention(report),
		}
	}
	return inventoryUnresolved{dispute: input.deferDispute(denial, report), barrier: input.attemptBarrier(report, denial)}
}

// A fresh, complete report from the only endpoint can identify the
// attempt or a claimed live owner's retention without stalling unrelated
// leases. A disputed revision, an incomplete pair or a different incumbent
// still requires store-wide recovery.
func (input inventoryInput) attemptBarrier(report assessedReport, denial inventoryDispute) inventoryBarrier {
	p, c := input.owner.record, input.owner.capability
	if !input.complete || !input.observed || input.prior.active() || denial.active() ||
		!input.owner.exists || p.unusable || p.revision == 0 {
		return unaccountedPositive
	}
	if p.Attempt != "" && p.Conflict && !p.CanResolveUntrustedPositive(report.name) &&
		(input.protection == inventoryOperationActive || (input.protection == inventoryWritable && report.identity == ownerPending)) &&
		!report.refutes(p) && candidatesCover(p, report.reporters) &&
		(p.ConflictOwnersUnknown || !input.independentSurvivor(report)) {
		return identifiedAttempt
	}
	if !report.sole {
		return unaccountedPositive
	}
	if p.Attempt == "" && p.Backend == report.name && report.kind == retentionReport &&
		report.identity == ownerNeutral && !c.retired && !c.quarantined && c.backend == report.name &&
		input.only == (inventoryPositiveObservation{backendName: report.name, class: inventoryPositiveRetention}) {
		if input.protection == inventoryClaimed && p.representsRetentionFrom(report.name) {
			return identifiedRetention
		}
		if input.protection == inventoryOperationActive && (!p.Conflict || p.CanResolveUntrustedPositive(report.name)) {
			return identifiedAttempt
		}
	}
	protected := input.protection == inventoryClaimed || input.protection == inventoryOperationActive ||
		(input.protection == inventoryWritable && report.identity == ownerPending)
	if !protected || p.Attempt == "" || p.Attempt != report.name ||
		(p.Backend != "" && p.Backend != report.name) ||
		report.kind != provisionReport || !report.principal.valid() ||
		(report.identity != ownerMatching && report.identity != ownerPending) ||
		input.only != (inventoryPositiveObservation{backendName: report.name, class: inventoryPositiveProvision}) {
		return unaccountedPositive
	}
	if input.protection == inventoryClaimed && !p.Conflict && report.identity == ownerMatching {
		return claimedAttempt
	}
	return identifiedAttempt
}

// A failed read or later omission cannot broaden an established route.
// Deferred narrowing (tenant restriction or restore-lineage withdrawal) also
// applies when no other field would change, except after attempt promotion.
func (owner inventoryOwner) applyNarrowing(change *inventoryChange, tenant string, withdraw bool) inventoryDecision {
	if change == nil && tenant == "" && !withdraw {
		return inventoryPreserved{}
	}
	if tenant != "" || withdraw {
		if change == nil {
			change = &inventoryChange{placement: owner.record}
		}
		if !owner.hasCapability && change.lifecycle == nil {
			return change
		}
		c := change.lifecycle
		if c == nil {
			copied := owner.capability
			c = &copied
		}
		promoted := owner.record.Attempt != "" && change.placement.Attempt == ""
		if withdraw && !promoted && !c.rawCorrupt {
			*c = c.withoutRestoreLineage()
			change.lifecycle = c
		}
		if tenant != "" && !promoted && !c.principal.valid() && !c.rawCorrupt && c.localTenant == "" && (c.backend != "" || c.localStorage.Valid()) {
			c.localTenant = tenant
			change.lifecycle = c
		}
	}
	return change
}

// A detached generation can outlive an attempt on another backend.
// Only the generation's own reporter can restrict it.
func (report inventoryReport) namesOwner(c lifecycleCapability) bool {
	if c.backend != "" {
		return c.backend == report.name
	}
	return report.name != "" && c.localStorage.Valid() && c.localStorage == report.storageID
}

// Deletion can leave a durable generation behind. A reversible hold
// must preserve a tenant restriction on that generation through recovery.
func (report assessedReport) newTenant(record Placement, c lifecycleCapability) string {
	known := record.Backend == "" || record.Backend == report.name
	if !known || (record.Attempt == "" && record.attemptOperationID.Valid()) ||
		c.localTenant != "" || c.principal.valid() || c.rawCorrupt || !report.namesOwner(c) {
		return ""
	}
	return report.incumbentTenant
}

func (owner inventoryOwner) project(report assessedReport, complete, withdraw bool, now time.Time) *inventoryChange {
	record, exists, c := owner.record, owner.exists, owner.capability
	if record.unusable && !record.Conflict {
		if c.backend == "" || c.backend != report.name || report.kind != provisionReport ||
			c.rawCorrupt || c.retired || c.localStorage.Valid() ||
			(!c.usable() && !c.needsPersistence) ||
			(c.usable() && report.generation.Kind == LifecycleObservationUnknown) {
			// A damaged placement cannot be repaired by retention, a retired or
			// storage-pinned capability, an already-persisted quarantine, or an
			// unknown generation on a usable owner.
			return &inventoryChange{placement: projectConflict(record, true, report.reporters, now)}
		}
		if !report.sole || (c.usable() && c.principal.valid() && !report.reaffirmsOwner()) {
			return nil
		}
	}
	if report.kind == multipleReporters || (record.Conflict && !record.CanResolveUntrustedPositive(report.name)) {
		conflict := projectConflict(record, exists, report.reporters, now)
		// Retirement can remove a competing reporter. Preserve independent
		// evidence that the owner's generation already moved to retention.
		return owner.preserveSurvivor(report, conflict, complete)
	}
	hold := func() *inventoryChange {
		return &inventoryChange{placement: projectUntrustedPositive(record, exists, report.reporters, now)}
	}
	switch report.kind {
	case overlapReport, unpairedRetentionReport:
		if report.repeatsOwner(record) {
			return nil
		}
		return hold()
	case rejectedReport, unpairedProvisionReport:
		return hold()
	case retentionReport:
		// Only a bound unretired incumbent with an intact route may settle
		// retention while an attempt shares its backend; attempt-only,
		// storage-only, retired, unbound, cross-tenant, or withdrawn owners
		// cannot lift a hold on retention.
		known := record.Backend == report.name && record.CanResolveUntrustedPositive(report.name) && report.sole &&
			(record.Attempt == "" || owner.boundAttemptRetention(report))
		if !complete && !known {
			if report.identity == ownerNeutral && record.representsRetentionFrom(report.name) {
				return nil
			}
			return hold()
		}
	case provisionReport:
		// Only a live row can supply a generation.
	default:
		return nil
	}
	if ((record.Backend == "" && (c.retired || c.rawCorrupt ||
		(record.Attempt == "" && !record.unusable && c.quarantined && !c.hasRestorePin()) ||
		(c.backend != "" && c.backend != report.name) ||
		(c.backend == "" && c.localStorage.Valid() && (!report.storageID.Valid() || c.localStorage != report.storageID)))) ||
		(record.Backend != "" && record.Backend != report.name)) &&
		(record.Attempt == "" || report.identity != ownerMatching) {
		// Preserve terminal absence proof for a detached spent owner, and never
		// bind Backend to a different endpoint than a surviving detached owner.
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
				conflict.ConflictOwnersUnknown, conflict.untrustedPositive = true, false
			}
			return &inventoryChange{placement: conflict}
		}
		if record.Conflict && report.sole && owner.releasesHold(report, complete, withdraw) {
			record.Conflict, record.ConflictOwnersUnknown, record.untrustedPositive = false, false, false
			record.ConflictBackends = nil
			return &inventoryChange{placement: record}
		}
		return nil
	}
	if record.Conflict && !owner.releasesHold(report, complete, withdraw) {
		return nil
	}
	return owner.adopt(report, complete, now)
}

func (report assessedReport) reaffirmsOwner() bool {
	return report.identity == ownerMatching && report.principal.valid()
}

// A sole reporter can account for the endpoint named by an existing
// transient hold. Resolving that hold also needs evidence of the owner.
func (report assessedReport) coversHold(record Placement, c lifecycleCapability) bool {
	// A quarantined marker alone does not identify an owner. The
	// retained incumbent must still be named in c without contradicting
	// the placement's backend binding.
	incumbent := report.identity == ownerPending &&
		(record.Backend == "" || record.Backend == report.name) && report.namesOwner(c)
	return report.sole && !record.unusable && record.CanResolveUntrustedPositive(report.name) &&
		(c.usable() || incumbent) && lifecycleBindingProblem(record, c) == ""
}

// A busy operation may recover from an observation-only hold without
// replacing any owner, principal, operation field or generation. This
// decision and its consumption both occur under the Store lock.
func (report assessedReport) canReaffirm(lease string, record Placement, c lifecycleCapability) bool {
	if report.kind != provisionReport || !report.principal.valid() ||
		(report.identity != ownerMatching && report.identity != ownerPending) || !report.coversHold(record, c) {
		return false
	}
	if record.Attempt != "" {
		return validAttemptMetadata(lease, record.attemptOperationID, record.attemptOperationKind,
			record.attemptRestoreSourceLeaseUUID, record.attemptPayloadFingerprint,
			record.attemptRequestSnapshot, record.attemptCallbackPair)
	}
	return record.Backend == report.name && ((c.retired && c.routesRestore(record)) ||
		(report.generation.Kind == LifecycleObservationTyped && report.principal == c.principal))
}

func candidatesCover(record Placement, reporters []string) bool {
	if len(reporters) == 0 {
		return false
	}
	candidates := placementCandidateBackends(record)
	for _, name := range reporters {
		if _, covered := candidates[name]; !covered {
			return false
		}
	}
	return true
}

// permanentConflict reports a committed conflict that no single endpoint
// observation can lift (multi-backend conflict or unknown historical owners).
func (p Placement) permanentConflict() bool {
	return p.Conflict && (len(p.ConflictBackends) != 1 || !p.CanResolveUntrustedPositive(p.ConflictBackends[0]))
}

func (report assessedReport) refutes(record Placement) bool {
	if record.permanentConflict() {
		if len(report.reporters) > 0 && !candidatesCover(record, report.reporters) {
			return true
		}
		return !record.ConflictOwnersUnknown &&
			(report.requireConflict || report.survivor == survivorRefuted ||
				(report.name != "" && !report.foreignBackend && report.identity == ownerContradiction))
	}
	return report.kind == multipleReporters || report.identity == ownerContradiction
}

// Only an already known retention owner may be reaffirmed on a partial
// sweep. A retained row cannot settle or establish an attempt.
func (owner inventoryOwner) releasesHold(report assessedReport, complete, withdraw bool) bool {
	record, c := owner.record, owner.capability
	if !record.CanResolveUntrustedPositive(report.name) || (!complete && !report.sole) {
		return false
	}
	if report.kind == retentionReport {
		if record.Attempt != "" {
			return !withdraw && (record.Backend == report.name || complete) && owner.boundAttemptRetention(report)
		}
		return !withdraw && (record.Backend == report.name || complete) && !c.rawCorrupt &&
			lifecycleBindingProblem(record, c) == "" &&
			(!owner.hasCapability || c.usable() || c.matchesRestorePin(report.storageID))
	}
	if report.reaffirmsOwner() && c.usable() && lifecycleBindingProblem(record, c) == "" {
		return true
	}
	if withdraw {
		return false
	}
	// A live confirmed incumbent with a pending attempt may lift an
	// observation-only hold on its exact generation and matching principal
	// without promoting or clearing the pending attempt.
	if record.Backend == report.name && record.Attempt == report.name &&
		c.usable() && !c.retired && c.backend == report.name &&
		c.principal.valid() && report.principal == c.principal &&
		report.generation.Kind != LifecycleObservationUnknown &&
		lifecycleObservationConsistent(report.generation, true, c) &&
		report.identity == ownerNeutral && lifecycleBindingProblem(record, c) == "" {
		return true
	}
	// An attached or detached non-attempt-backed owner originally discovered
	// without a principal can recover on its exact observed generation (never
	// Unknown), preserving any learned localTenant; a principal-bound or
	// operation-backed owner requires full reaffirmation.
	if (record.Backend == "" || record.Backend == report.name) && record.Attempt == "" &&
		!record.attemptOperationID.Valid() && c.usable() && c.backend == report.name &&
		!c.principal.valid() && report.generation.Kind != LifecycleObservationUnknown &&
		report.identity == ownerNeutral && lifecycleBindingProblem(record, c) == "" {
		return true
	}
	return (!owner.hasCapability || c.matchesRestorePin(report.storageID)) && !c.rawCorrupt &&
		lifecycleBindingProblem(record, c) == "" &&
		c.backend == "" && record.Attempt == "" && !record.attemptOperationID.Valid() &&
		report.identity == ownerNeutral
}

// Look only at the issued barriers for this sweep and the same comparison
// used by the ordinary transition. A reversible hold does not cover a
// contradictory identity, even if the reporter name is unchanged.
func (input inventoryInput) represented(report assessedReport) bool {
	record := input.owner.record
	if !input.observed || len(report.reporters) == 0 || (record.unusable && !record.Conflict) {
		return false
	}
	if record.permanentConflict() && !report.refutes(record) {
		if record.Attempt != "" {
			return false
		}
		if !record.ConflictOwnersUnknown && input.independentSurvivor(report) {
			return false
		}
		return candidatesCover(record, report.reporters)
	}
	if report.kind == overlapReport {
		return report.repeatsOwner(record)
	}
	if input.only.class == 0 || len(report.reporters) != 1 {
		return false
	}
	// A committed lifecycle withdrawal cannot be undone by this or a
	// later positive. A repeated contradiction, hold, or retention adds
	// no new authority and must not stall unrelated sibling leases.
	c, present := input.owner.capability, input.owner.hasCapability
	withdrawn := (!record.Conflict || record.CanResolveUntrustedPositive(report.name)) &&
		record.Backend == report.name && record.Attempt == "" &&
		(c.backend == report.name || (c.backend == "" && c.restoreWithdrawn && report.namesOwner(c))) &&
		!c.retired && c.quarantined && c.attemptBackend == "" &&
		!c.hasRestorePin() && !c.needsPersistence
	if withdrawn && report.identity == ownerContradiction {
		return true
	}
	// A busy confirmed owner may keep the same durable hold across
	// arbitrarily many incomplete identity reads. The hold already
	// denies use of this lease. It must not stall unrelated leases.
	held := input.protection == inventoryOperationActive && record.Attempt == "" &&
		record.Backend == report.name && report.coversHold(record, c)
	heldPinned := record.CanResolveUntrustedPositive(report.name) &&
		record.Backend == report.name && record.Attempt == "" &&
		((c.backend == "" && c.localRoute(record, input.owner.providerUUID, report.storageID)) ||
			c.pinnedRetention(record, input.owner.providerUUID, report.storageID))
	heldRetired := record.CanResolveUntrustedPositive(report.name) &&
		record.Backend == report.name && record.Attempt == "" &&
		c.backend == report.name && c.retired && c.quarantined &&
		c.attemptBackend == "" && !c.hasRestorePin() && !c.needsPersistence
	switch report.identity {
	case ownerMatching, ownerNeutral:
	case ownerRejected:
		if !held && !heldPinned && !heldRetired && (!withdrawn || !record.CanResolveUntrustedPositive(report.name)) {
			return false
		}
	default:
		return false
	}
	switch report.kind {
	case unpairedRetentionReport:
		seen := input.only == (inventoryPositiveObservation{backendName: report.name, class: inventoryPositiveRetention})
		return seen && report.repeatsOwner(record)
	case retentionReport:
		seen := input.only == (inventoryPositiveObservation{backendName: report.name, class: inventoryPositiveRetention})
		if !seen {
			return false
		}
		if !input.complete {
			return held || heldPinned || withdrawn || record.representsRetentionFrom(report.name)
		}
		return (held && c.retired) || heldPinned || withdrawn || input.preservesRetention(report)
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
				!input.prior.WithdrawRestore &&
				report.generation.Kind != LifecycleObservationUnknown &&
				c.usable() && !c.retired && !c.needsPersistence && c.backend == report.name &&
				lifecycleObservationConsistent(report.generation, true, c)
		}
		return !c.needsPersistence && (!c.retired || c.usable() || record.Conflict) &&
			(record.Backend == report.name || slices.Contains(record.ConflictBackends, report.name))
	}
	return false
}
