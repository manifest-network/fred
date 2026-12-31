package placement

import (
	"fmt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/provisioner/inventory"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

// Preserve concise legacy assertions while production consumes the closed
// placement observation, which keeps inventory waits distinct from errors.
func (s *Store) placementForDeprovision(leaseUUID string) (Placement, error) {
	observation := s.observeDeprovisionPlacement(leaseUUID)
	return observation.placement, observation.err
}

// RecordProvision, RecordRetention, and RecordUntrusted deliberately exist
// only in the placement package's white-box test binary. Production and
// dependent-package tests must consume opaque responses collected by the
// exact reconciliation sweep.
func (sweep *ReconciliationSweep) RecordProvision(
	backendName string,
	storageID backendidentity.ID,
	provisions []backend.ProvisionInfo,
) error {
	if sweep == nil {
		return inventory.ErrInvalidSession
	}
	sweep.mu.Lock()
	defer sweep.mu.Unlock()
	if !sweep.validLocked() || sweep.sealed.Present() || sweep.collecting != 0 {
		return inventory.ErrInvalidSession
	}
	if len(provisions) != 0 {
		sweep.positive = true
		leaseUUIDs := make([]string, 0, len(provisions))
		for _, provision := range provisions {
			leaseUUIDs = append(leaseUUIDs, provision.LeaseUUID)
		}
		if err := sweep.coordinator.coordinator.store.recordUnprojectedPositives(
			sweep.fence, backendName, inventoryPositiveProvision,
			sweep.provisionAttributionLocked(BackendProvisionInventory{
				backendName: backendName, provisions: provisions, storageID: storageID,
			}), leaseUUIDs,
		); err != nil {
			return err
		}
	}
	return sweep.collection.RecordProvision(backendName, storageID, provisions)
}

func (sweep *ReconciliationSweep) RecordRetention(
	backendName string,
	storageID backendidentity.ID,
	leaseUUIDs []string,
) error {
	if sweep == nil {
		return inventory.ErrInvalidSession
	}
	sweep.mu.Lock()
	defer sweep.mu.Unlock()
	if !sweep.validLocked() || sweep.sealed.Present() || sweep.collecting != 0 {
		return inventory.ErrInvalidSession
	}
	if len(leaseUUIDs) != 0 {
		sweep.positive = true
		retentions := make([]backend.RetainedLease, 0, len(leaseUUIDs))
		for _, leaseUUID := range leaseUUIDs {
			retentions = append(retentions, backend.RetainedLease{LeaseUUID: leaseUUID})
		}
		if err := sweep.coordinator.coordinator.store.recordUnprojectedPositives(
			sweep.fence, backendName, inventoryPositiveRetention,
			sweep.retentionAttributionLocked(BackendRetentionInventory{
				backendName: backendName, retentions: retentions, storageID: storageID,
			}), leaseUUIDs,
		); err != nil {
			return err
		}
	}
	return sweep.collection.RecordRetention(backendName, storageID, leaseUUIDs)
}

func (sweep *ReconciliationSweep) RecordUntrusted(
	backendName string,
	leaseUUIDs []string,
) error {
	if sweep == nil {
		return inventory.ErrInvalidSession
	}
	sweep.mu.Lock()
	defer sweep.mu.Unlock()
	if !sweep.validLocked() || sweep.sealed.Present() || sweep.collecting != 0 {
		return inventory.ErrInvalidSession
	}
	if len(leaseUUIDs) != 0 {
		sweep.positive = true
		if err := sweep.coordinator.coordinator.store.recordUnprojectedPositives(
			sweep.fence, backendName, inventoryPositiveUntrusted, inventoryUnattributed, leaseUUIDs,
		); err != nil {
			return err
		}
	}
	return sweep.collection.RecordUntrusted(backendName, leaseUUIDs)
}

// White-box placement tests intentionally exercise the package-private
// projection machinery. These aliases and wrappers are compiled only into the
// placement package's own test binary; dependent packages must compose a real
// ReconciliationCoordinator and ReconciliationSweep.
type InventoryFence = inventoryFence
type InventoryProjector = inventoryProjector

// InventoryProjection describes backend rows for white-box fixtures.
// The Store can see only their sealed receipts.
type InventoryProjection struct {
	Placements               map[string]string
	Conflicts                map[string][]string
	UntrustedPositives       map[string][]string
	AbsenceEvidence          inventory.Snapshot
	complete                 bool
	backendStorageIdentities map[string]backendidentity.ID
	emptyBackends            []string
	lifecycles               map[string]LifecycleObservation
	runtimePrincipals        map[string]runtimePrincipal
}
type ProjectionResult = projectionResult

var ErrInventoryProjectorConflict = errInventoryProjectorConflict

// reserveRestoreSource atomically selects and fences current source ownership.
// This grants no dispatch authority: baseline, inventory barriers, exact
// reservation, namespace and target admission are rechecked at consumption.
func (s *Store) reserveRestoreSource(leaseUUID string) (*restoreSourceReservation, error) {
	return s.reserveRestoreSourceFor(leaseUUID, operation.LeasePairID{})
}

// Store-focused tests compose the production source-reservation stages without
// exporting the application coordinator's authenticated chain boundary.
func (s *Store) beginRestore(
	baseline AdmissionBaseline,
	sourceLeaseUUID, targetLeaseUUID string,
	operationID operation.OperationID,
	request BackendRequestSnapshot,
	callbacks CallbackPair,
) (RestoreClaim, error) {
	source, err := s.reserveRestoreSource(sourceLeaseUUID)
	if err != nil {
		return RestoreClaim{}, err
	}
	defer s.releaseRestoreSource(source)
	return s.beginReservedRestore(baseline, source, targetLeaseUUID, operationID, request, callbacks)
}

func (s *Store) beginAuthorizedRestore(
	baseline AdmissionBaseline,
	revision RecordRevision,
	targetLeaseUUID string,
	operationID operation.OperationID,
	request BackendRequestSnapshot,
	callbacks CallbackPair,
) (RestoreClaim, error) {
	if !revision.Valid() || revision.issuer != s.recordIssuer {
		return RestoreClaim{}, ErrInvalidRecordRevision
	}
	source, err := s.reserveRestoreSource(revision.leaseUUID)
	if err != nil {
		return RestoreClaim{}, err
	}
	defer s.releaseRestoreSource(source)
	if source.revision != revision {
		return RestoreClaim{}, ErrRestoreSourceUnavailable
	}
	return s.beginReservedRestore(baseline, source, targetLeaseUUID, operationID, request, callbacks)
}

func (fence inventoryFence) Valid() bool { return fence.valid() }

func (s *Store) BeginInventorySession() inventoryFence {
	fence, _ := s.beginInventorySession()
	return fence
}

func (s *Store) EndInventorySession(fence inventoryFence) {
	s.endInventorySession(fence, inventorySessionReport{})
}

// deleteRecord permits white-box tests to invalidate an exact record revision
// without granting production code a deletion path around PruneAbsenceProof.
func (s *Store) deleteRecord(revision RecordRevision) (bool, error) {
	if !revision.Valid() || revision.issuer != s.recordIssuer {
		return false, ErrInvalidRecordRevision
	}
	if err := s.reattestRuntimeAuthority(); err != nil {
		return false, err
	}
	leaseUUID := revision.leaseUUID

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.restoreSourceClaimedLocked(leaseUUID) {
		return false, fmt.Errorf("%w: lease %q", ErrRestoreSourceClaimed, leaseUUID)
	}
	if s.attemptClaimedLocked(leaseUUID) {
		return false, fmt.Errorf("%w: lease %q", ErrAttemptClaimed, leaseUUID)
	}
	p, exists := s.cache[leaseUUID]
	if !exists || p.revision != revision.value {
		return false, nil
	}
	if err := s.deleteLocked(leaseUUID, "delete typed placement record"); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) BindInventoryProjector(
	backendNames []string,
) (*inventoryProjector, error) {
	return s.bindInventoryProjector(backendNames)
}

func (projector *inventoryProjector) Valid() bool { return projector.valid() }

func (projector *inventoryProjector) BeginCollection() *inventory.Session {
	return projector.beginCollection()
}

func (projector *inventoryProjector) Complete(snapshot inventory.Snapshot) bool {
	return projector.complete(snapshot)
}

func (projector *inventoryProjector) Project(
	fence inventoryFence,
	projection InventoryProjection,
) (ProjectionResult, error) {
	if !projector.valid() {
		return ProjectionResult{}, errInventoryProjectorConflict
	}
	snapshot := projection.AbsenceEvidence
	if !snapshot.Present() {
		if len(projection.Placements)+len(projection.UntrustedPositives)+len(projection.Conflicts) != 0 {
			return ProjectionResult{}, ErrInvalidInventoryEvidence
		}
		var err error
		snapshot, err = projector.BeginCollection().Seal()
		if err != nil {
			return ProjectionResult{}, err
		}
	}
	return projector.store.projectInventory(fence, snapshot, operation.ReconciliationBoundary{})
}

func (result projectionResult) PruneAbsence(
	leaseUUID string,
) (PruneAbsenceProof, bool) {
	return result.pruneAbsence(leaseUUID)
}

// ConfigureBackendTopologyWithStorageIdentities atomically verifies and pins
// every proposed active name to the storage UUID observed before a topology
// change. It exists only for same-package fixtures: identity-only input is not
// sufficient production authority for a topology change, and production
// callers must submit complete provision and retention observations
// (ConfigureBackendTopologyWithCompleteObservations).
func (s *Store) ConfigureBackendTopologyWithStorageIdentities(
	names []string,
	identities map[string]backendidentity.ID,
) error {
	return s.configureBackendTopology(names, identities, nil, false)
}

// fenced reports whether the projection fenced leaseUUID.
func (projected *ProjectedReconciliationSweep) fenced(leaseUUID string) bool {
	_, fenced := projected.result.Fenced[leaseUUID]
	return fenced
}

// ScopeAdmission preserves white-box Store tests while production admission
// scopes are minted only inside purpose coordinators.
func (s *Store) ScopeAdmission(
	baseline AdmissionBaseline,
	backendNames []string,
) (AdmissionScope, error) {
	return s.scopeAdmission(baseline, backendNames)
}

// NoBillingOnlySKUs returns the policy of a provider that lists no
// billing-only SKU: every lease is deployable. Tests of other packages have
// the same helper in internal/testsupport/placementstore.
func NoBillingOnlySKUs() *BillingPolicy {
	policy, err := NewBillingPolicy(nil)
	if err != nil {
		panic(err)
	}
	return policy
}
