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
	// A contradictory paired overlap makes even the physical owner uncertain.
	// A newly observed tenant only narrows an already established route.
	// Any contradictory evidence supersedes the restriction.
	RestrictTenant  string   `json:"restrict_tenant,omitempty"`
	RequireConflict bool     `json:"require_conflict,omitempty"`
	Backends        []string `json:"backends"`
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
	if len(disputes) == 0 {
		return errors.New("inventory disputes require at least one disputed lease")
	}
	for lease, dispute := range disputes {
		if strings.TrimSpace(lease) == "" || !utf8.ValidString(lease) || dispute.Revision == 0 ||
			validateCanonicalBackendNames(dispute.Backends, false) != nil {
			return errors.New("invalid inventory dispute")
		}
		if dispute.RestrictTenant != "" && (metadata.PendingInventorySweepID == 0 || dispute.RequireConflict || len(dispute.Backends) != 1 ||
			strings.TrimSpace(dispute.RestrictTenant) == "" || !utf8.ValidString(dispute.RestrictTenant)) {
			return errors.New("invalid deferred inventory tenant restriction")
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
	refuted := report.refutes(record)
	pending := prior.Revision != 0
	if !pending && !refuted && limit == "" {
		return inventoryDispute{}
	}
	hard := report.requireConflict
	if pending {
		hard = hard || prior.RequireConflict
		if prior.RestrictTenant == "" || (limit != "" && limit != prior.RestrictTenant) {
			refuted = true
		}
		limit = prior.RestrictTenant
	}
	if !refuted && limit != "" {
		incumbent := record.Backend
		if incumbent == "" {
			incumbent = c.backend
		}
		return inventoryDispute{
			Revision: record.revision, Backends: []string{incumbent}, RestrictTenant: limit,
		}
	}
	names := append(slices.Clone(report.reporters), record.Backend, record.Attempt)
	if record.Backend == "" && c.backend != "" {
		names = append(names, c.backend)
	}
	if pending {
		names = append(names, prior.Backends...)
	}
	names = normalizeBackendNames(names)
	// A contradiction about this owner remains a contradiction even
	// when a peer appears first or last while the revision is claimed.
	priorRefuted := pending && prior.RestrictTenant == "" && len(prior.Backends) == 1
	if len(names) > 1 && (priorRefuted || report.survivor == survivorRefuted) {
		hard = true
	}
	return inventoryDispute{
		Revision: record.revision, Backends: names, RequireConflict: hard,
	}
}

// If a claim prevents recording an independent restriction, retiring a
// peer alone cannot prove the survivor's rights.
func (input inventoryInput) deferDispute(d inventoryDispute, report assessedReport) inventoryDispute {
	if len(d.Backends) > 1 && (report.survivor != survivorUnchanged || input.prior.RestrictTenant != "" ||
		report.newTenant(input.owner.record, input.owner.capability) != "") {
		d.RequireConflict = true
	}
	return d
}

// A known live generation can preserve a teardown owner while losing
// lifecycle authority. An ambiguous placement instead requires resolution.
func (input inventoryInput) disputeInventory(report assessedReport, dispute inventoryDispute) inventoryDecision {
	owner := input.owner
	record, c := owner.record, owner.capability
	switch {
	case len(dispute.Backends) > 1 && !dispute.RequireConflict:
		conflict := projectConflict(record, owner.exists, dispute.Backends, input.now)
		change := owner.preserveSurvivor(report, conflict, input.complete)
		limit := report.newTenant(record, c)
		if input.prior.RestrictTenant != "" {
			limit = input.prior.RestrictTenant
		}
		return owner.restrictTenant(change, limit)
	case dispute.RequireConflict || record.Attempt != "" || record.Backend == "" || c.retired ||
		(c.backend == "" && !record.attemptOperationID.Valid()):
		record = projectConflict(record, owner.exists, dispute.Backends, input.now)
		// This reporter's own identity is disputed independently of
		// any competing backend that might later be retired.
		record.ConflictOwnersUnknown, record.untrustedPositive = true, false
	}
	result := &inventoryChange{placement: record}
	if len(dispute.Backends) == 1 && !c.rawCorrupt && !c.retired && c.attemptBackend == "" && c != (lifecycleCapability{}) {
		withdrawn := c.withoutRestoreLineage()
		result.lifecycle = &withdrawn
	}
	return result
}

// Preserve the teardown owner and every piece of generation evidence.
// The lifecycle quarantine cannot authorize a later transition to retention.
func (c lifecycleCapability) withoutRestoreLineage() lifecycleCapability {
	c.quarantined = true
	c.localStorage = backendidentity.ID{}
	if c.backend == "" {
		c.localTenant = ""
	}
	return c
}
