package placement

import (
	"errors"
	"slices"
	"strings"
	"time"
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
func (owner inventoryOwner) reconcileDispute(prior inventoryDispute, report inventoryReport) inventoryDispute {
	record, c := owner.record, owner.capability
	limit := report.newTenant(record, c)
	refuted := report.refutes(record)
	pending := prior.Revision != 0
	if !pending && !refuted && limit == "" {
		return inventoryDispute{}
	}
	hard := (report.kind == overlapReport || (report.kind == unpairedProvisionReport && report.hasRetention)) &&
		report.identity == ownerContradiction
	if pending {
		hard = hard || prior.RequireConflict
		if prior.RestrictTenant == "" || (limit != "" && limit != prior.RestrictTenant) {
			refuted = true
		}
		limit = prior.RestrictTenant
	}
	if !refuted && limit != "" {
		return inventoryDispute{
			Revision: record.revision, Backends: []string{record.Backend}, RestrictTenant: limit,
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
	return inventoryDispute{
		Revision: record.revision, Backends: names, RequireConflict: hard,
	}
}

// A known live generation can preserve a teardown owner while losing
// lifecycle authority. An ambiguous placement instead requires resolution.
func disputeInventory(record Placement, c lifecycleCapability, dispute inventoryDispute, now time.Time) *inventoryChange {
	switch {
	case len(dispute.Backends) > 1:
		record = projectConflict(record, true, dispute.Backends, now)
	case dispute.RequireConflict || record.Attempt != "" || record.Backend == "" || c.retired ||
		(c.backend == "" && !record.attemptOperationID.Valid()):
		record = projectConflict(record, true, dispute.Backends, now)
		if len(record.ConflictBackends) < 2 {
			record.ConflictOwnersUnknown = true
		}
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
