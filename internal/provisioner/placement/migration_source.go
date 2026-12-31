package placement

import (
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/chain"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/provisioner/lifecycle"
)

// migrationSourcePlan describes one confirmed operation. It carries no
// reservation, callback route, chain observation or dispatch authority.
// Compare the whole value again under the claims before any durable use.
type migrationSourcePlan struct {
	intent     migration.Intent
	generation lifecycle.ID
	original   BackendRequestSnapshot
}

// migrationSource reads the exact original request under a live source
// reservation. A retained record may name a consumed callback generation.
// Its immutable request can still be compared, but a legacy placement
// or inventory observation alone cannot supply one.
func (s *Store) migrationSource(baseline AdmissionBaseline, held *restoreSourceReservation, intent migration.Intent) (migrationSourcePlan, error) {
	return s.readMigrationPlacement(baseline, held, intent, nil)
}

// A pre-creation read has no target yet. Once the creation is known,
// require an empty target and the same original source in a single view.
// This observation cannot reserve the target or release either lease.
func (s *Store) readMigrationPlacement(
	baseline AdmissionBaseline, held *restoreSourceReservation, intent migration.Intent, created *chain.LeaseCreation,
) (migrationSourcePlan, error) {
	var none migrationSourcePlan
	if !held.validFor(s) || intent.Validate() != nil ||
		held.revision.leaseUUID != intent.SourceLease || held.revision.value != intent.PlacementRevision {
		return none, ErrInvalidRestoreClaim
	}
	if err := s.reattestRuntimeAuthority(); err != nil {
		return none, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.validateAdmissionBaselineLocked(baseline); err != nil {
		return none, err
	}
	if err := s.recordlessAdmissionErrorLocked(); err != nil {
		return none, err
	}
	p, err := s.reservedSourceLocked(held)
	if err != nil {
		return none, err
	}
	if err := s.unprojectedPositiveErrorLocked(intent.SourceLease); err != nil {
		return none, err
	}
	if s.attemptClaimedLocked(intent.SourceLease) {
		return none, ErrAttemptClaimed
	}
	if err := s.validateConfiguredBackendLocked(intent.Destination.Backend); err != nil {
		return none, err
	}
	destination := s.backendStorageIDs[intent.Destination.Backend]
	if !held.storageID.Valid() || !destination.Valid() ||
		s.providerUUID != intent.ProviderUUID || p.Backend != intent.Source.Backend ||
		held.storageID.String() != intent.Source.StorageID ||
		destination.String() != intent.Destination.StorageID ||
		held.principal != (runtimePrincipal{tenant: intent.Tenant, providerUUID: intent.ProviderUUID}) {
		return none, ErrRestoreSourceUnavailable
	}
	// AttemptMetadata intentionally hides completed operations. Check the
	// typed fields retained for exact callback recovery on this same row.
	capability := s.lifecycleCache[intent.SourceLease]
	if !capability.usable() || !capability.id.Valid() || lifecycleBindingProblem(p, capability) != "" ||
		!validAttemptMetadata(intent.SourceLease, p.attemptOperationID, p.attemptOperationKind,
			p.attemptRestoreSourceLeaseUUID, p.attemptPayloadFingerprint, p.attemptRequestSnapshot, p.attemptCallbackPair) {
		return none, ErrRestoreSourceUnavailable
	}
	placementBytes, err := encodePlacement(p)
	if err != nil {
		return none, err
	}
	lifecycleBytes, err := encodeLifecycleCapability(capability)
	if err != nil {
		return none, err
	}
	if err := s.viewRuntimeAuthority(func(tx *bolt.Tx) error {
		if err := requireGenerationRowsTx(tx, intent.SourceLease, placementBytes, lifecycleBytes); err != nil {
			return err
		}
		if created != nil {
			return s.unplacedMigrationTargetTx(tx, created.LeaseUUID())
		}
		return nil
	}); err != nil {
		return none, err
	}
	return migrationSourcePlan{intent: intent, generation: capability.id, original: p.attemptRequestSnapshot}, nil
}

// Caller holds at least s.mu.RLock. Detached lifecycle state, including
// a consumed row, is evidence of past use. Never reclaim it as a fresh ID.
func (s *Store) unplacedMigrationTargetTx(tx *bolt.Tx, target string) error {
	if target == "" {
		return ErrInvalidRestoreClaim
	}
	if err := s.unprojectedPositiveErrorLocked(target); err != nil {
		return err
	}
	if s.restoreSourceClaimedLocked(target) || s.attemptClaimedLocked(target) {
		return ErrRestoreTargetClaimed
	}
	_, placed := s.cache[target]
	_, tracked := s.lifecycleCache[target]
	if placed || tracked {
		return ErrRestoreTargetUnavailable
	}
	key := []byte(target)
	for _, name := range [][]byte{bucketName, lifecycleCapabilityBucketName} {
		b := tx.Bucket(name)
		if b == nil || b.Get(key) != nil || b.Bucket(key) != nil {
			return ErrRestoreTargetUnavailable
		}
	}
	return rejectPendingMaintenanceTx(tx, target)
}
