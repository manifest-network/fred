package placement

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/provisioner/lifecycle"
)

type migrationPlacementFixture struct {
	store    *Store
	path     string
	baseline AdmissionBaseline
	held     *restoreSourceReservation
	plan     migrationSourcePlan
}

func newMigrationPlacement(t *testing.T) migrationPlacementFixture {
	t.Helper()
	path := filepath.Join(t.TempDir(), "placements.db")
	s, err := newStoreForTest(path, WithCallbackRouteFactory(testCallbackRoutes(t)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	baseline := requireAdmissionBaseline(t, s, "backend-a", "backend-b", "backend-c")
	scope, err := s.ScopeAdmission(baseline, []string{"backend-a"})
	require.NoError(t, err)
	op := requireOperationID(t, "2319")
	lease := uuid.NewString()
	request, err := newBackendRequestSnapshot("tenant", freshTestProviderUUID, []backend.LeaseItem{
		{ServiceName: "web", SKU: uuid.Must(uuid.NewV7()).String(), Quantity: 2, CustomDomain: "a.example"},
		{ServiceName: "db", SKU: uuid.Must(uuid.NewV7()).String(), Quantity: 1},
	})
	require.NoError(t, err)
	token, applied, err := s.beginNewAttempt(scope, lease, "backend-a", op, PayloadFingerprint{}, request, testCallbackPair(op))
	require.NoError(t, err)
	require.True(t, applied)
	confirmed, err := confirmAttemptForTest(s, token)
	require.NoError(t, err)
	require.True(t, confirmed)
	record := s.Lookup(lease)
	require.False(t, record.AttemptMetadata().Valid())
	held, err := s.reserveRestoreSource(lease)
	require.NoError(t, err)
	t.Cleanup(func() { s.releaseRestoreSource(held) })
	migrationID, err := migration.ParseID(uuid.NewString())
	require.NoError(t, err)
	intent := migration.Intent{
		Version: migration.Version, MigrationID: migrationID, SourceLease: lease,
		Tenant: request.Tenant(), ProviderUUID: request.ProviderUUID(), PlacementRevision: record.Revision(),
		Source:       migration.Peer{Backend: "backend-a", StorageID: testBackendStorageID("backend-a").String()},
		Destination:  migration.Peer{Backend: "backend-b", StorageID: testBackendStorageID("backend-b").String()},
		IntentSHA256: strings.Repeat("1", 64),
	}
	require.NoError(t, intent.Validate())
	return migrationPlacementFixture{store: s, path: path, baseline: baseline, held: held, plan: migrationSourcePlan{intent: intent, generation: lifecycleIDFromOperation(t, op), original: request}}
}

func (f migrationPlacementFixture) read() (migrationSourcePlan, error) {
	return f.store.migrationSource(f.baseline, f.held, f.plan.intent)
}

func TestMigrationSourceRequestAcrossRetirement(t *testing.T) {
	f := newMigrationPlacement(t)
	lease := f.plan.intent.SourceLease
	before := f.store.Lookup(lease)
	got, err := f.read()
	require.NoError(t, err)
	require.Equal(t, f.plan, got)
	got.original.Items()[0].ServiceName = "caller-edited"
	require.Equal(t, before, f.store.Lookup(lease))
	require.Same(t, f.held, f.store.restoreClaims[lease])
	f.store.releaseRestoreSource(f.held)
	retired, err := f.store.retireLifecycle(lease, got.generation)
	require.NoError(t, err)
	require.True(t, retired.RetiredNow())
	current, err := f.store.reserveRestoreSource(lease)
	require.NoError(t, err)
	// Pointer identity, not the unchanged revision, owns this reservation.
	stale, err := f.read()
	require.ErrorIs(t, err, ErrInvalidRestoreClaim)
	require.Zero(t, stale)
	f.held = current
	actual, err := f.read()
	require.NoError(t, err)
	require.Equal(t, got, actual)
	require.Equal(t, "web", actual.original.Items()[0].ServiceName)
	f.store.releaseRestoreSource(current)
	require.NoError(t, f.store.Close())
	reopened, err := newStoreForTest(f.path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	require.NoError(t, configureBackendTopologyForTest(reopened, []string{"backend-a", "backend-b", "backend-c"}))
	next, err := reopened.reserveRestoreSource(lease)
	require.NoError(t, err)
	t.Cleanup(func() { reopened.releaseRestoreSource(next) })
	f.store = reopened
	f.held = next
	stale, err = f.read()
	require.ErrorIs(t, err, ErrInvalidAdmissionBaseline)
	require.Zero(t, stale)
	f.baseline = reopened.CurrentAdmissionBaseline()
	require.True(t, f.baseline.Valid())
	actual, err = f.read()
	require.NoError(t, err)
	require.Equal(t, got, actual)
	requireLifecycleVerdict(t, reopened, lease, got.generation, LifecycleVerdictRetired)
	require.False(t, maintenanceAuthorityAvailable(reopened.cache[lease], reopened.lifecycleCache[lease], f.plan.intent.ProviderUUID))
}

func TestMigrationSourceRequestRejectsDrift(t *testing.T) {
	for _, what := range []string{
		"nil-store", "nil-hold", "copied-hold", "foreign-hold", "released", "zero-baseline",
		"bad-intent", "tenant", "provider", "source", "revision", "source-backend",
		"source-storage", "destination-backend", "destination-storage", "foreign-destination",
		"record", "source-replaced", "lost", "pending-attempt", "claimed", "principal",
		"missing-generation", "quarantine", "moved-source", "moved-destination",
		"fence", "inventory", "pending-maintenance", "disk-placement", "disk-lifecycle", "closed",
		"changed-placement", "changed-lifecycle", "released-claimed", "released-inventory",
	} {
		t.Run(what, func(t *testing.T) {
			f := newMigrationPlacement(t)
			s := f.store
			i := &f.plan.intent
			lease := i.SourceLease
			p, c := s.cache[lease], s.lifecycleCache[lease]
			switch what {
			case "nil-store":
				f.store = nil
			case "nil-hold":
				f.held = nil
			case "copied-hold":
				other := *f.held
				f.held = &other
			case "foreign-hold":
				f.held = newMigrationPlacement(t).held
				i.SourceLease = f.held.revision.leaseUUID
				i.PlacementRevision = f.held.revision.value
				s.restoreClaims[i.SourceLease] = f.held
			case "released", "released-claimed", "released-inventory":
				s.releaseRestoreSource(f.held)
				if what == "released-claimed" {
					s.attemptClaims[lease] = AttemptClaim{}
				}
				if what == "released-inventory" {
					s.unprojectedPositives = map[string]map[uint64]map[inventoryPositiveObservation]struct{}{lease: {42: {}}}
				}
			case "zero-baseline":
				f.baseline = AdmissionBaseline{}
			case "bad-intent":
				i.Version++
			case "tenant":
				i.Tenant = "someone-else"
			case "provider":
				i.ProviderUUID = uuid.NewString()
			case "source":
				i.SourceLease = uuid.NewString()
			case "revision":
				i.PlacementRevision++
			case "source-backend":
				i.Source.Backend = "backend-c"
			case "source-storage":
				i.Source.StorageID = testBackendStorageID("other").String()
			case "destination-backend":
				i.Destination.Backend = "backend-c"
			case "destination-storage":
				i.Destination.StorageID = testBackendStorageID("other").String()
			case "foreign-destination":
				i.Destination = migration.Peer{Backend: "removed", StorageID: testBackendStorageID("removed").String()}
				s.backendStorageIDs["removed"] = testBackendStorageID("removed")
			case "record":
				p.revision++
			case "source-replaced":
				p.Backend = "backend-c"
			case "lost":
				p = Placement{unusable: true, lostBackend: p.Backend, revision: p.revision}
			case "pending-attempt":
				p.Attempt = p.Backend
			case "claimed":
				s.attemptClaims[lease] = AttemptClaim{}
			case "principal":
				c.principal = runtimePrincipal{}
			case "missing-generation":
				c.id = lifecycle.ID{}
			case "quarantine":
				c.quarantined = true
			case "moved-source":
				s.backendStorageIDs[i.Source.Backend] = testBackendStorageID("new")
			case "moved-destination":
				s.backendStorageIDs[i.Destination.Backend] = testBackendStorageID("new")
			case "fence":
				s.unprojectedFencedReporters = map[string]struct{}{"removed": {}}
			case "inventory":
				s.unprojectedPositives = map[string]map[uint64]map[inventoryPositiveObservation]struct{}{lease: {42: {}}}
			case "pending-maintenance", "disk-placement", "disk-lifecycle", "changed-placement", "changed-lifecycle":
				require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
					switch what {
					case "changed-placement":
						altered := p
						altered.revision++
						b, err := encodePlacement(altered)
						if err != nil {
							return err
						}
						return tx.Bucket(bucketName).Put([]byte(lease), b)
					case "changed-lifecycle":
						altered := c
						altered.retired = true
						b, err := encodeLifecycleCapability(altered)
						if err != nil {
							return err
						}
						return tx.Bucket(lifecycleCapabilityBucketName).Put([]byte(lease), b)
					case "disk-placement":
						return tx.Bucket(bucketName).Delete([]byte(lease))
					case "disk-lifecycle":
						return tx.Bucket(lifecycleCapabilityBucketName).Delete([]byte(lease))
					default:
						pending, _, err := maintenanceCommandBuckets(tx)
						if err != nil {
							return err
						}
						return pending.Put([]byte(lease), []byte("in-flight"))
					}
				}))
			case "closed":
				require.NoError(t, s.Close())
			default:
				t.Fatal("missing schedule")
			}
			s.cache[lease] = p
			s.lifecycleCache[lease] = c
			if what != "bad-intent" {
				require.NoError(t, i.Validate())
			}
			got, err := f.read()
			require.Error(t, err)
			require.Zero(t, got)
			switch what {
			case "foreign-hold", "copied-hold", "released", "nil-store", "nil-hold",
				"bad-intent", "source", "revision", "released-claimed", "released-inventory":
				require.ErrorIs(t, err, ErrInvalidRestoreClaim)
			case "zero-baseline":
				require.ErrorIs(t, err, ErrInvalidAdmissionBaseline)
			case "claimed":
				require.ErrorIs(t, err, ErrAttemptClaimed)
			case "foreign-destination":
				require.ErrorIs(t, err, ErrBackendNotInTopology)
			case "changed-placement", "disk-placement":
				require.ErrorContains(t, err, "durable placement row differs")
			case "changed-lifecycle", "disk-lifecycle":
				require.ErrorContains(t, err, "durable lifecycle row differs")
			case "record", "source-replaced", "lost", "pending-attempt", "principal", "missing-generation", "quarantine",
				"source-backend", "destination-backend", "tenant", "provider", "source-storage",
				"destination-storage", "moved-source", "moved-destination":
				require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
			case "pending-maintenance":
				require.ErrorIs(t, err, ErrMaintenanceCommandConflict)
			case "closed":
				require.ErrorIs(t, err, errRuntimeAuthorityClosed)
			case "inventory":
				require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)
			case "fence":
				require.ErrorIs(t, err, ErrRecordlessAdmissionWithheld)
			default:
				t.Fatal("missing refusal assertion")
			}
		})
	}
}

func TestMigrationSourceRequestAfterOrdinaryRestore(t *testing.T) {
	f := newMigrationPlacement(t)
	s := f.store
	id := requireOperationID(t, "2327")
	target := uuid.NewString()
	request, err := newBackendRequestSnapshot(f.plan.original.Tenant(), f.plan.original.ProviderUUID(),
		[]backend.LeaseItem{{ServiceName: "new", SKU: uuid.NewString(), Quantity: 1}})
	require.NoError(t, err)
	claim, err := s.beginReservedRestore(f.baseline, f.held, target, id, request, testCallbackPair(id))
	require.NoError(t, err)
	// Conversion of the pending pointer to a claim must invalidate reads.
	got, err := f.read()
	require.ErrorIs(t, err, ErrInvalidRestoreClaim)
	require.Zero(t, got)
	settled, err := s.confirmRestore(claim)
	require.NoError(t, err)
	require.True(t, settled)

	next, err := s.reserveRestoreSource(target)
	require.NoError(t, err)
	defer s.releaseRestoreSource(next)
	intent := f.plan.intent
	intent.SourceLease = target
	intent.PlacementRevision = s.Lookup(target).Revision()
	got, err = s.migrationSource(f.baseline, next, intent)
	require.NoError(t, err)
	require.Equal(t, migrationSourcePlan{intent: intent, generation: lifecycleIDFromOperation(t, id), original: request}, got)
}

// Keep each cache entry and its durable bytes in agreement. A final byte
// comparison alone must not make the cross-record checks pass these tests.
func TestMigrationSourceRequestRejectsInconsistentRows(t *testing.T) {
	for _, what := range []string{"legacy", "different-generation", "different-tenant", "different-provider", "missing-callback", "no-principal"} {
		t.Run(what, func(t *testing.T) {
			f := newMigrationPlacement(t)
			s := f.store
			lease := f.plan.intent.SourceLease
			s.releaseRestoreSource(f.held)
			p, c := s.cache[lease], s.lifecycleCache[lease]
			switch what {
			case "legacy":
				clearOperationMetadata(&p)
			case "different-generation":
				c.id = requireLifecycleID(t, "2320")
			case "different-tenant":
				p.attemptRequestSnapshot.tenant = "another"
			case "different-provider":
				p.attemptRequestSnapshot.providerUUID = uuid.NewString()
			case "missing-callback":
				p.attemptCallbackPair = CallbackPair{}
			case "no-principal":
				c.principal = runtimePrincipal{}
			}
			row, err := encodePlacement(p)
			require.NoError(t, err)
			owner, err := encodeLifecycleCapability(c)
			require.NoError(t, err)
			require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
				if err := tx.Bucket(bucketName).Put([]byte(lease), row); err != nil {
					return err
				}
				return tx.Bucket(lifecycleCapabilityBucketName).Put([]byte(lease), owner)
			}))
			s.cache[lease], s.lifecycleCache[lease] = p, c
			f.held, err = s.reserveRestoreSource(lease)
			require.NoError(t, err)
			defer s.releaseRestoreSource(f.held)
			got, err := f.read()
			require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
			require.Zero(t, got)
		})
	}
}
