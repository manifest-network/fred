package placement

import (
	"errors"
	"fmt"
	"slices"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/inventory"
	"github.com/manifest-network/fred/internal/provisioner/lifecycle"
)

var errInventoryProjectorConflict = errors.New("placement inventory projector is already bound")

type inventoryProjectorMarker struct{ _ byte }

// inventoryProjector is the single construction boundary joining an inventory
// collector to the exact Store that consumes its snapshots. Its zero value is
// invalid, and a Store can bind only one topology-exact projector.
type inventoryProjector struct {
	store     *Store
	collector *inventory.Collector
	marker    *inventoryProjectorMarker
}

// bindInventoryProjector creates or returns the Store's one topology-bound
// inventory authority. Repeating the exact topology is idempotent; attempting
// to splice another topology into the same Store is rejected.
func (s *Store) bindInventoryProjector(backendNames []string) (*inventoryProjector, error) {
	if s == nil {
		return nil, errors.New("placement Store is required")
	}
	collector, err := inventory.NewCollector(backendNames)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inventoryProjector != nil {
		if s.inventoryProjector.valid() &&
			s.inventoryProjector.collector.Binding().MatchesTopology(backendNames) {
			return s.inventoryProjector, nil
		}
		return nil, errInventoryProjectorConflict
	}
	if !collector.Binding().MatchesTopology(s.backendTopology) {
		return nil, fmt.Errorf(
			"%w: collector topology does not match the configured Store topology",
			errInventoryProjectorConflict,
		)
	}
	projector := &inventoryProjector{
		store: s, collector: collector, marker: &inventoryProjectorMarker{},
	}
	s.inventoryProjector = projector
	s.inventoryEvidence = collector.Binding()
	return projector, nil
}

// Valid reports whether projector is the exact instance retained by its Store.
func (projector *inventoryProjector) valid() bool {
	return projector != nil && projector.store != nil &&
		projector.collector != nil && projector.marker != nil &&
		projector.collector.Binding().Valid()
}

// beginCollection invalidates all older snapshots and returns the only mutable
// sink capable of issuing evidence accepted by this projector.
func (projector *inventoryProjector) beginCollection() *inventory.Session {
	if !projector.valid() {
		return nil
	}
	// Epoch changes cannot split a Store decision across two snapshots.
	projector.store.mu.RLock()
	defer projector.store.mu.RUnlock()
	return projector.collector.Begin()
}

// complete classifies snapshot only against this exact Store-bound collector.
func (projector *inventoryProjector) complete(snapshot inventory.Snapshot) bool {
	return projector.valid() && snapshot.Complete(projector.collector.Binding())
}

func sealedLifecycleObservation(
	observation *backend.LifecycleGenerationObservation,
) LifecycleObservation {
	if observation == nil {
		return LifecycleObservation{Kind: LifecycleObservationUnknown}
	}
	switch observation.Kind {
	case backend.LifecycleGenerationUnknown:
		if observation.ID == "" {
			return LifecycleObservation{Kind: LifecycleObservationUnknown}
		}
	case backend.LifecycleGenerationLegacy:
		if observation.ID == "" {
			return LifecycleObservation{Kind: LifecycleObservationLegacy}
		}
	case backend.LifecycleGenerationTyped:
		id, err := lifecycle.ParseID(observation.ID)
		if err == nil {
			return LifecycleObservation{Kind: LifecycleObservationTyped, ID: id}
		}
	case backend.LifecycleGenerationUnusable:
		if observation.ID == "" {
			return LifecycleObservation{Kind: LifecycleObservationUnusable}
		}
	}
	// A malformed upgraded observation is itself evidence that lifecycle
	// authority cannot be interpreted safely for this lease.
	return LifecycleObservation{Kind: LifecycleObservationUnusable}
}

func (projector *inventoryProjector) matchesStore(store *Store) bool {
	return projector.valid() && store != nil && projector.store == store &&
		store.inventoryProjector == projector
}

func (s *Store) inspectInventoryLocked(projection inventoryProjection, lease string) inventoryReport {
	rows := projection.AbsenceEvidence.Lease(s.inventoryEvidence, lease)
	report := inventoryReport{reporters: rows.Reporters()}
	switch len(report.reporters) {
	case 0:
		return report
	case 1:
		report.name = report.reporters[0]
	default:
		// A competing reporter cannot erase independent evidence from
		// the incumbent. Keep all candidates, never elect a winner.
		p := s.cache[lease]
		for _, name := range [...]string{p.Backend, p.Attempt, s.lifecycleCache[lease].backend} {
			if name != "" && slices.Contains(report.reporters, name) {
				report.name = name
				break
			}
		}
		if report.name == "" {
			report.kind = multipleReporters
			return report
		}
	}
	name := report.name
	report.sole = projection.coverage.SingleReporter(lease).Matches(s.inventoryEvidence, lease, name)
	provision, live := rows.Provision(name)
	retention, retained := rows.Retention(name)
	switch {
	case live:
		report.kind = provisionReport
	case retained:
		report.kind = retentionReport
	default:
		if pair, ok := rows.PairedOverlap(name, s.backendStorageIDs[name]); ok {
			report.kind = overlapReport
			provision, retention = pair.Provision(), pair.Retention()
			break
		}
		report.untrusted = projection.AbsenceEvidence.UntrustedReporter(s.inventoryEvidence, name, lease)
		unpairedProv, hasProv := rows.UnpairedProvision(name, s.backendStorageIDs[name])
		unpairedRet, hasRet := rows.UnpairedRetention(name, s.backendStorageIDs[name])
		// A rejected half can identify an existing pin, never create one.
		if hasProv || hasRet {
			report.storageID = s.backendStorageIDs[name]
		}
		switch {
		case hasProv && hasRet:
			report.kind = unpairedProvisionReport
			report.hasRetention = true
			report.generation = sealedLifecycleObservation(unpairedProv.LifecycleGeneration())
			report.principal = runtimePrincipal{tenant: unpairedProv.Tenant(), providerUUID: unpairedProv.ProviderUUID()}
			report.retention = runtimePrincipal{tenant: unpairedRet.Tenant(), providerUUID: unpairedRet.ProviderUUID()}
			return report
		case hasProv:
			report.kind = unpairedProvisionReport
			report.generation = sealedLifecycleObservation(unpairedProv.LifecycleGeneration())
			report.principal = runtimePrincipal{tenant: unpairedProv.Tenant(), providerUUID: unpairedProv.ProviderUUID()}
			return report
		case hasRet:
			report.kind = unpairedRetentionReport
			report.retention = runtimePrincipal{tenant: unpairedRet.Tenant(), providerUUID: unpairedRet.ProviderUUID()}
			report.principal = report.retention
			return report
		}
		report.kind = rejectedReport
		return report
	}
	report.storageID = projection.backendStorageIdentities[name]
	report.retention = runtimePrincipal{tenant: retention.Tenant(), providerUUID: retention.ProviderUUID()}
	if report.kind == retentionReport {
		report.principal = report.retention
	} else {
		report.generation = sealedLifecycleObservation(provision.LifecycleGeneration())
		report.principal = runtimePrincipal{tenant: provision.Tenant(), providerUUID: provision.ProviderUUID()}
	}
	return report
}
