package placement

import (
	"errors"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/manifest-network/fred/internal/backendidentity"
)

// inventoryDispute is denial evidence for one existing placement revision.
// Never use it to select an owner or authorize work. A sweep that actually
// commits the denial can release the pending marker in the same transaction.
type inventoryDispute struct {
	Revision uint64 `json:"revision"`
	// Absent marks a denial or tenant restriction recorded while the lease
	// had no durable placement row (Revision == 0).
	Absent bool `json:"absent,omitempty"`
	// Legacy marks a denial or tenant restriction recorded against an
	// existing legacy placement row whose revision is 0.
	Legacy bool `json:"legacy,omitempty"`
	// A contradictory paired overlap makes even the physical owner uncertain.
	// A newly observed tenant only narrows an already established route.
	// Any contradictory evidence supersedes the restriction.
	RestrictTenant  string   `json:"restrict_tenant,omitempty"`
	WithdrawRestore bool     `json:"withdraw_restore,omitempty"`
	Refuted         bool     `json:"refuted,omitempty"`
	RequireConflict bool     `json:"require_conflict,omitempty"`
	Backends        []string `json:"backends"`
}

func (d inventoryDispute) active() bool {
	return d.Revision != 0 || d.Absent || d.Legacy
}

func (d inventoryDispute) matches(record Placement, exists bool) bool {
	switch {
	case d.Absent:
		return !exists
	case d.Legacy:
		return exists && record.revision == 0
	default:
		return exists && d.Revision != 0 && d.Revision == record.revision
	}
}

// The persisted fields predate this distinction. Interpret them once, before
// filtering a retired peer. A zero revision can still describe an immediate
// denial on a detached lifecycle.
type disputeKind uint8

const (
	disputeNone disputeKind = iota
	disputeTenant
	disputeIncumbent
	disputePeers
	disputeOwnership
)

func (d inventoryDispute) kind() disputeKind {
	switch {
	case d.RequireConflict:
		return disputeOwnership
	case d.Refuted:
		return disputeIncumbent
	case d.RestrictTenant != "" || d.WithdrawRestore:
		return disputeTenant
	case len(d.Backends) == 0:
		return disputeNone
	case len(d.Backends) == 1:
		return disputeIncumbent
	default:
		return disputePeers
	}
}

func (d inventoryDispute) narrowsOnly() bool {
	return d.kind() == disputeTenant
}

func (d inventoryDispute) stronger() bool {
	kind := d.kind()
	return kind != disputeNone && kind != disputeIncumbent
}

// unknownOwners reports whether committing this dispute leaves physical
// ownership unresolved independently of any later backend retirement.
func (d inventoryDispute) unknownOwners(record Placement, c lifecycleCapability) bool {
	switch d.kind() {
	case disputeOwnership:
		return true
	case disputeIncumbent:
		return record.Attempt != "" || record.Backend == "" || c.retired ||
			(c.backend == "" && !record.attemptOperationID.Valid()) ||
			(record.Conflict && !record.CanResolveUntrustedPositive(d.Backends[0]))
	default:
		return false
	}
}

// Caller holds at least s.mu.RLock. An outstanding dispute withdraws
// authority immediately, including between reopen and first projection.
func (s *Store) inventoryDisputedLocked(lease string) bool {
	dispute, present := s.inventoryDisputes[lease]
	if !present {
		return false
	}
	record, exists := s.cache[lease]
	return dispute.matches(record, exists)
}

func validateInventoryDisputes(metadata topologyMetadata) error {
	disputes := metadata.InventoryDisputes
	if disputes == nil {
		return nil
	}
	if len(disputes) == 0 {
		return errors.New("inventory disputes require at least one disputed lease")
	}
	for lease, dispute := range disputes {
		modes := 0
		if dispute.Revision != 0 {
			modes++
		}
		if dispute.Absent {
			modes++
		}
		if dispute.Legacy {
			modes++
		}
		if strings.TrimSpace(lease) == "" || !utf8.ValidString(lease) ||
			modes != 1 ||
			validateCanonicalBackendNames(dispute.Backends, false) != nil {
			return errors.New("invalid inventory dispute")
		}
		if dispute.RestrictTenant != "" && (strings.TrimSpace(dispute.RestrictTenant) == "" ||
			!utf8.ValidString(dispute.RestrictTenant) || (!dispute.RequireConflict && len(dispute.Backends) != 1)) {
			return errors.New("invalid deferred inventory tenant restriction")
		}
		if dispute.Refuted && (dispute.RequireConflict || dispute.WithdrawRestore || len(dispute.Backends) != 1) {
			return errors.New("invalid deferred inventory refutation")
		}
		if dispute.WithdrawRestore && (dispute.RequireConflict || dispute.Refuted || len(dispute.Backends) != 1) {
			return errors.New("invalid deferred inventory restore withdrawal")
		}
		for _, name := range dispute.Backends {
			if !slices.Contains(metadata.Topology, name) {
				return errors.New("inventory dispute names an inactive backend")
			}
		}
	}
	return nil
}

// Merge only refutations of this exact revision. The eventual denial must
// be at least as strong as an immediate projection of the same reporters.
func (owner inventoryOwner) reconcileDispute(prior inventoryDispute, report assessedReport) inventoryDispute {
	record, c := owner.record, owner.capability
	limit := report.newTenant(record, c)
	if limit == "" && owner.firstDiscovery(report.name) && report.incumbentTenant != "" {
		limit = report.incumbentTenant
	}
	hadLimit := limit != ""
	withdraw := owner.withdrawsAmbiguousAttemptLineage(report)
	refuted := report.refutes(record)
	pending := prior.active()
	if !pending && !refuted && limit == "" && !withdraw {
		return inventoryDispute{}
	}
	hard := report.requireConflict
	if pending {
		hard = hard || prior.RequireConflict
		withdraw = withdraw || prior.WithdrawRestore
		if !prior.narrowsOnly() ||
			(limit != "" && prior.RestrictTenant != "" && limit != prior.RestrictTenant) ||
			(report.name != "" && !slices.Contains(prior.Backends, report.name) &&
				(!record.permanentConflict() || report.refutes(record))) {
			refuted = true
		}
		if prior.RestrictTenant != "" {
			limit = prior.RestrictTenant
		}
	}
	absent, legacy := !owner.exists, owner.exists && record.revision == 0
	if !refuted && (limit != "" || withdraw) {
		incumbent := record.Backend
		if incumbent == "" {
			incumbent = c.backend
		}
		if incumbent == "" {
			incumbent = record.unownedHoldReporter()
		}
		if incumbent == "" && pending && len(prior.Backends) == 1 {
			incumbent = prior.Backends[0]
		}
		if incumbent == "" && (owner.firstDiscovery(report.name) || report.namesOwner(c)) {
			incumbent = report.name
		}
		return inventoryDispute{
			Revision: record.revision, Absent: absent, Legacy: legacy, Backends: []string{incumbent},
			RestrictTenant: limit, WithdrawRestore: withdraw,
		}
	}
	names := append(slices.Clone(report.reporters), record.Backend, record.Attempt)
	if record.Backend == "" && c.backend != "" {
		names = append(names, c.backend)
	}
	if record.Conflict && !record.ConflictOwnersUnknown {
		names = append(names, record.ConflictBackends...)
	}
	if pending {
		names = append(names, prior.Backends...)
	}
	d := inventoryDispute{
		Revision: record.revision, Absent: absent, Legacy: legacy, Backends: normalizeBackendNames(names), RequireConflict: hard,
	}
	// A contradiction about this owner remains a contradiction even
	// when a peer appears first or last while the revision is claimed.
	priorRefuted := pending && prior.kind() == disputeIncumbent
	if d.kind() == disputePeers &&
		(priorRefuted || report.survivor == survivorRefuted ||
			(!report.foreignBackend && report.identity == ownerContradiction) ||
			(!owner.hasCapability && (prior.RestrictTenant != "" || hadLimit))) {
		d.RequireConflict = true
	}
	if limit != "" {
		switch d.kind() {
		case disputeOwnership:
			d.RestrictTenant = limit
		case disputeIncumbent:
			d.Refuted = true
			d.RestrictTenant = limit
		}
	}
	return d
}

// Retention on the same confirmed owner is deliberately treated as
// already represented during partial sweeps (!complete) and clean
// unpaired retention reads so an unreachable peer or provision endpoint
// does not rewrite a stable revision or stall healthy sibling admission;
// live-to-retention withdrawal and pinning occur on a complete sweep
// (see TestRepresentedCausalRetentionKeepsHealthySiblingAdmission and
// TestIncompleteRetentionIdentity).
func (p Placement) representsRetentionFrom(name string) bool {
	return p.State() == StateConfirmed && p.Attempt == "" && p.Backend == name
}

// retentionRepresented reports whether c already carries the exact storage-local
// or pinned-retention route for report without needing a quarantine or pin write.
func (input inventoryInput) retentionRepresented(report assessedReport) bool {
	p, c := input.owner.record, input.owner.capability
	if report.identity != ownerNeutral || !report.storageID.Valid() {
		return false
	}
	if c.retired || c.backend == "" {
		return c.localRoute(p, input.owner.providerUUID, report.storageID)
	}
	return c.pinnedRetention(p, input.owner.providerUUID, report.storageID)
}

// Repeated retention can leave a retired, storage-local or previously
// pinned owner unchanged. It must never withdraw a live generation or
// establish a new pin; a clean complete sole retention read can still
// renew the current projection's retention proof for an already-pinned owner.
func (input inventoryInput) preservesRetention(report assessedReport) bool {
	return input.owner.record.representsRetentionFrom(report.name) && input.retentionRepresented(report)
}

// An observation that would quarantine retention or create a hold on
// the incumbent carries independent state beyond narrowing its tenant.
func (input inventoryInput) independentSurvivor(report assessedReport) bool {
	if report.survivor == survivorUnchanged {
		return false
	}
	p, c := input.owner.record, input.owner.capability
	multiPeer := p.Conflict && !p.ConflictOwnersUnknown && len(p.ConflictBackends) > 1
	if multiPeer && report.survivor == survivorHeld && p.untrustedPositive &&
		!input.owner.withdrawsAmbiguousAttemptLineage(report) {
		return false
	}
	if report.survivor == survivorRetained && !p.unusable &&
		!input.owner.withdrawsAmbiguousAttemptLineage(report) {
		if p.Attempt == "" && p.Backend == report.name {
			withdrawn := (c.backend == report.name || (c.backend == "" && c.restoreWithdrawn && report.namesOwner(c))) &&
				c.quarantined && !c.retired && c.attemptBackend == "" && !c.hasRestorePin() && !c.needsPersistence && !c.rawCorrupt
			heldPartial := multiPeer && p.untrustedPositive && !input.complete &&
				c.localRoute(p, input.owner.providerUUID, report.storageID)
			if withdrawn || input.retentionRepresented(report) || heldPartial {
				return false
			}
		} else {
			retiredBound := p.Backend == report.name && c.backend == report.name && c.retired &&
				!c.quarantined && !c.needsPersistence && !c.rawCorrupt &&
				lifecycleBindingProblem(p, c) == "" &&
				(!c.principal.valid() || c.principal.providerUUID == input.owner.providerUUID) &&
				input.owner.incumbentRetentionBound(report)
			settledQuarantined := c.quarantined && !c.retired && !c.needsPersistence && !c.rawCorrupt &&
				report.namesOwner(c) && lifecycleBindingProblem(p, c) == "" &&
				(!c.principal.valid() || c.principal.providerUUID == input.owner.providerUUID) &&
				(!c.hasRestorePin() || c.matchesRestorePin(report.storageID))
			if retiredBound ||
				(p.Backend == "" && report.namesOwner(c) && ((multiPeer && p.untrustedPositive) || settledQuarantined)) ||
				(p.Attempt != "" && (!input.complete || !input.owner.canPinRetention(report, p, input.complete)) &&
					((multiPeer && p.untrustedPositive) || settledQuarantined)) {
				return false
			}
		}
	}
	return report.survivor != survivorRetained || !input.preservesRetention(report)
}

// If a claim prevents recording an independent restriction, retiring a
// peer alone cannot prove the survivor's rights.
func (input inventoryInput) deferDispute(d inventoryDispute, report assessedReport) inventoryDispute {
	p, c := input.owner.record, input.owner.capability
	limit := d.RestrictTenant
	if limit == "" {
		limit = input.prior.RestrictTenant
	}
	if limit == "" {
		limit = report.newTenant(p, c)
	}
	if p.Conflict && !p.ConflictOwnersUnknown && len(p.ConflictBackends) > 1 && input.independentSurvivor(report) {
		names := append(slices.Clone(p.ConflictBackends), report.reporters...)
		names = append(names, d.Backends...)
		d.Revision = p.revision
		d.Absent = !input.owner.exists
		d.Legacy = input.owner.exists && p.revision == 0
		d.RestrictTenant = limit
		d.WithdrawRestore = false
		d.Refuted = false
		d.Backends = normalizeBackendNames(names)
		d.RequireConflict = true
		return d
	}
	if d.kind() != disputePeers {
		return d
	}
	if input.independentSurvivor(report) || input.prior.RestrictTenant != "" || input.prior.WithdrawRestore ||
		report.newTenant(p, c) != "" {
		d.RestrictTenant = limit
		d.WithdrawRestore = false
		d.Refuted = false
		d.RequireConflict = true
	}
	return d
}

// A known live generation can preserve a teardown owner while losing
// lifecycle authority. An ambiguous placement instead requires resolution.
func (input inventoryInput) disputeInventory(report assessedReport, dispute inventoryDispute) inventoryDecision {
	owner := input.owner
	record, c := owner.record, owner.capability
	switch kind := dispute.kind(); {
	case kind == disputePeers:
		conflict := projectConflict(record, owner.exists, dispute.Backends, input.now)
		change := owner.preserveSurvivor(report, conflict, input.complete)
		limit := report.newTenant(record, c)
		if input.prior.RestrictTenant != "" {
			limit = input.prior.RestrictTenant
		}
		if input.prior.WithdrawRestore && !change.placement.ConflictOwnersUnknown {
			change.placement.untrustedPositive = true
		}
		return owner.applyNarrowing(change, limit, input.prior.WithdrawRestore)
	case dispute.unknownOwners(record, c):
		record = projectConflict(record, owner.exists, dispute.Backends, input.now)
		// This reporter's own identity is disputed independently of
		// any competing backend that might later be retired.
		record.ConflictOwnersUnknown, record.untrustedPositive = true, false
	}
	result := &inventoryChange{placement: record}
	// Skip orphaned historical attempt markers on rows without a placement attempt
	// (already quarantined by lifecycleBindingProblem on open).
	if !c.rawCorrupt && (c.attemptBackend == "" || record.Attempt != "") && c != (lifecycleCapability{}) {
		withdrawn := c.withoutRestoreLineage()
		limit := dispute.RestrictTenant
		if limit == "" {
			limit = input.prior.RestrictTenant
		}
		if limit == "" {
			limit = report.newTenant(record, c)
		}
		if limit != "" && !withdrawn.principal.valid() && withdrawn.localTenant == "" &&
			(withdrawn.backend != "" || withdrawn.localStorage.Valid()) {
			withdrawn.localTenant = limit
		}
		result.lifecycle = &withdrawn
	}
	return result
}

// Preserve the teardown owner and every piece of generation evidence.
// The lifecycle quarantine cannot authorize a later transition to retention.
func (c lifecycleCapability) withoutRestoreLineage() lifecycleCapability {
	c.quarantined = true
	switch {
	case c.backend != "":
		c.localStorage = backendidentity.ID{}
		c.restoreWithdrawn = false
	case c.localStorage.Valid():
		c.restoreWithdrawn = true
	default:
		c.localTenant = ""
	}
	return c
}
