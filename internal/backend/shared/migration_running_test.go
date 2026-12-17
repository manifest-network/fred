package shared

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
)

type runningFixture struct {
	stores     operationHandoffStores
	settlement *CloseSettlement
	verifier   migration.Verifier
}

func oneRunningSlot() RunningSourceConfig {
	limit := RecoveryLimit{Count: 1, DiskMB: 1024}
	return RunningSourceConfig{Host: limit, Tenant: limit, Partition: limit}
}

func newRunningFixture(t *testing.T, cfg RunningSourceConfig) *runningFixture {
	t.Helper()
	f := &runningFixture{stores: openOperationHandoffStores(t, "docker-a")}
	f.reopen(t, cfg)
	return f
}

func (f *runningFixture) reopen(t *testing.T, cfg RunningSourceConfig) {
	t.Helper()
	require.NoError(t, f.stores.callbacks.Close())
	require.NoError(t, f.stores.retentions.Close())
	keys, err := hmacauth.NewVerifyKeys(migrationSecret, "")
	require.NoError(t, err)
	verifier, authority, err := migration.NewBoundary(keys)
	require.NoError(t, err)
	f.verifier = verifier
	callbacks, err := OpenIdentityBoundCallbackStore(CallbackStoreConfig{DBPath: f.stores.callbackPath}, f.stores.storage, f.stores.gate)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, callbacks.Close()) })
	retentions, err := OpenIdentityBoundRetentionStore(RetentionStoreConfig{
		DBPath: f.stores.retentionPath, MigrationAuthority: authority, RunningSource: cfg,
	}, f.stores.storage, f.stores.gate)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, retentions.Close()) })
	f.stores.callbacks = callbacks
	f.stores.retentions = retentions
	f.settlement = newCloseSettlementForTest(t, f.stores)
}

func (f *runningFixture) seed(t *testing.T, tag string) migration.RunningSource {
	t.Helper()
	return f.observe(t, seedCloseSettlementRelease(t, f.stores, tag))
}

func (f *runningFixture) observe(t *testing.T, spec OperationIntentSpec) migration.RunningSource {
	t.Helper()
	id, err := migration.ParseID(uuid.NewString())
	require.NoError(t, err)
	source, err := f.settlement.ObserveRunningSource(migration.Intent{
		Version: migration.Version, MigrationID: id, Tenant: spec.Tenant, ProviderUUID: spec.ProviderUUID, SourceLease: spec.LeaseUUID,
		PlacementRevision: 1, IntentSHA256: strings.Repeat("a", 64),
		Source:      migration.Peer{Backend: "docker-a", StorageID: f.stores.storage.ID().String()},
		Destination: migration.Peer{Backend: "docker-b", StorageID: uuid.NewString()},
	})
	require.NoError(t, err)
	return source
}

func (f *runningFixture) signed(t *testing.T, msg any, action string) (*http.Request, []byte) {
	t.Helper()
	body, err := json.Marshal(msg)
	require.NoError(t, err)
	path, err := backendidentity.BoundPath(f.stores.storage.ID(), action)
	require.NoError(t, err)
	r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	r.Header.Set(hmacauth.SignatureHeader, hmacauth.SignRequest(migrationSecret, r, body))
	return r, body
}

func (f *runningFixture) pin(t *testing.T, s migration.RunningSource) migration.PinRunning {
	t.Helper()
	cmd, err := f.verifier.VerifyPinRunning(f.signed(t, s, migration.PinRunningPath))
	require.NoError(t, err)
	return cmd
}

func (f *runningFixture) abort(t *testing.T, s migration.RunningSource) migration.AbortRunning {
	t.Helper()
	cmd, err := f.verifier.VerifyAbortRunning(f.signed(t, s, migration.AbortRunningPath))
	require.NoError(t, err)
	return cmd
}

func (f *runningFixture) arm(t *testing.T, b migration.CloseBinding) migration.ArmClose {
	t.Helper()
	cmd, err := f.verifier.VerifyArmClose(f.signed(t, b, migration.ArmClosePath))
	require.NoError(t, err)
	return cmd
}

func (f *runningFixture) exclude(t *testing.T, b migration.CloseBinding) migration.ExcludeClose {
	t.Helper()
	cmd, err := f.verifier.VerifyExcludeClose(f.signed(t, b, migration.ExcludeClosePath))
	require.NoError(t, err)
	return cmd
}

func runningBinding(source migration.RunningSource, pin RunningSourcePin) migration.CloseBinding {
	return migration.CloseBinding{Source: source, SourceFence: pin.Fence(), DestinationFence: 21, TransactionSHA256: strings.Repeat("b", 64)}
}

// Capture primary records, replay slots, owner projection and receipt
// budgets, including whether each optional bucket existed at all.
func (f *runningFixture) snapshot(t *testing.T) map[string]any {
	t.Helper()
	got := map[string]any{}
	require.NoError(t, f.stores.callbacks.view(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{runningRequestsBucket, runningOwnersBucket, callbackLeaseMutationHeadBucketName, callbackLeaseMutationUUIDSlotBucketName, callbackOperationHistoryBucketName, callbackMaintenanceHistoryBucketName} {
			bucket := tx.Bucket(name)
			if bucket == nil {
				continue
			}
			got[string(name)] = bucket.Sequence()
			if err := bucket.ForEach(func(k, v []byte) error {
				got[string(name)+"/"+string(k)] = bytes.Clone(v)
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	}))
	return got
}

func TestRunningMigrationHoldsAgainstPrecheckedMutations(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	source := f.seed(t, "running")
	lease := source.Intent.SourceLease
	callbacks := f.stores.callbacks
	cleanup, err := f.settlement.NewCleanupCloseRequest(lease)
	require.NoError(t, err)
	active, claim, err := f.stores.releases.claimLatestActive(lease)
	require.NoError(t, err)
	target := cloneRelease(active)
	target.Status = "deploying"
	target.Version = 0
	target.CreatedAt = time.Now()
	candidate := newMaintenanceIntentSpec(t, callbacks, newTestMaintenanceID(t), MaintenanceIntentRestart, claim, target, "docker-a", f.stores.storage.ID())
	replacement := testOperationIntentSpec(t, "successor")
	replacement.LeaseUUID = lease
	op, err := callbacks.NewOperationIntentCandidate(replacement)
	require.NoError(t, err)
	cmd := f.pin(t, source)
	pin, err := f.settlement.PinRunningSource(cmd)
	require.NoError(t, err)
	require.Positive(t, pin.Fence())
	held := f.snapshot(t)
	again, err := f.settlement.PinRunningSource(cmd)
	require.NoError(t, err)
	require.Equal(t, pin.Fence(), again.Fence())
	_, err = f.settlement.BeginCleanupClose(cleanup)
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	_, err = callbacks.BeginOperationIntent(op)
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	_, err = callbacks.BeginMaintenanceIntent(candidate)
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	require.Equal(t, held, f.snapshot(t))
	require.NoError(t, callbacks.Healthy())
	require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, source)))
	_, err = callbacks.BeginMaintenanceIntent(candidate)
	require.NoError(t, err)
	after := f.snapshot(t)
	fresh := source
	fresh.Intent = nextSourceRequest(t, source.Intent)
	_, err = f.settlement.PinRunningSource(f.pin(t, fresh))
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	require.Equal(t, after, f.snapshot(t))
}

func TestRunningMigrationUnknownCloseSurvivesAbortAndRestart(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	source := f.seed(t, "armed")
	second := f.seed(t, "waiting")
	cmd := f.pin(t, source)
	pin, err := f.settlement.PinRunningSource(cmd)
	require.NoError(t, err)
	binding := runningBinding(source, pin)
	arm := f.arm(t, binding)
	held := f.snapshot(t)
	wrong := binding
	wrong.SourceFence++
	require.ErrorIs(t, f.settlement.ArmRunningClose(pin, f.arm(t, wrong)), ErrRunningSourceConflict)
	require.ErrorIs(t, f.settlement.ArmRunningClose(RunningSourcePin{}, arm), ErrRunningSourceConflict)
	require.Error(t, f.settlement.ArmRunningClose(pin, migration.ArmClose{}))
	require.Equal(t, held, f.snapshot(t))
	require.NoError(t, f.settlement.ArmRunningClose(pin, arm))
	armed := f.snapshot(t)
	require.NoError(t, f.settlement.ArmRunningClose(pin, arm))
	require.ErrorIs(t, f.settlement.ExcludeRunningClose(f.exclude(t, binding)), ErrRunningSourceConflict)
	require.Equal(t, armed, f.snapshot(t))
	cancel := f.abort(t, source)
	require.ErrorIs(t, f.settlement.AbortRunningSource(cancel), ErrCloseSubmissionPending)
	pending := f.snapshot(t)
	require.ErrorIs(t, f.settlement.AbortRunningSource(cancel), ErrCloseSubmissionPending)
	require.ErrorIs(t, f.settlement.ArmRunningClose(pin, arm), ErrRunningSourceConflict)
	require.Equal(t, pending, f.snapshot(t))

	f.reopen(t, RunningSourceConfig{})
	require.Equal(t, pending, f.snapshot(t))
	require.NoError(t, f.stores.callbacks.Healthy())
	require.Error(t, f.settlement.AbortRunningSource(cancel))
	require.ErrorIs(t, f.settlement.AbortRunningSource(f.abort(t, source)), ErrCloseSubmissionPending)
	require.ErrorIs(t, f.settlement.ArmRunningClose(pin, f.arm(t, binding)), ErrRunningSourceConflict)
	_, err = f.settlement.PinRunningSource(f.pin(t, source))
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	for _, alter := range []func(*migration.CloseBinding){
		func(b *migration.CloseBinding) { b.TransactionSHA256 = strings.Repeat("e", 64) },
		func(b *migration.CloseBinding) { b.DestinationFence++ },
		func(b *migration.CloseBinding) { b.SourceFence++ },
		func(b *migration.CloseBinding) { b.Source.ReleaseVersion++ },
	} {
		bad := binding
		alter(&bad)
		require.ErrorIs(t, f.settlement.ExcludeRunningClose(f.exclude(t, bad)), ErrRunningSourceConflict)
	}
	require.Equal(t, pending, f.snapshot(t))
	f.reopen(t, oneRunningSlot())
	_, err = f.settlement.PinRunningSource(f.pin(t, second))
	require.ErrorIs(t, err, backend.ErrInsufficientResources)
	require.Equal(t, pending, f.snapshot(t))
	exclusion := f.exclude(t, binding)
	require.NoError(t, f.settlement.ExcludeRunningClose(exclusion))
	newPin, err := f.settlement.PinRunningSource(f.pin(t, second))
	require.NoError(t, err)
	require.Greater(t, newPin.Fence(), pin.Fence())
	allocated := f.snapshot(t)
	require.NoError(t, f.settlement.ExcludeRunningClose(exclusion))
	require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, source)))
	_, err = f.settlement.PinRunningSource(f.pin(t, source))
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	require.Equal(t, allocated, f.snapshot(t))
}

func TestRunningMigrationConcurrentLastSlot(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	// Keep the original observations in named values across reopen.
	// Under GC pressure, dynamically indexing a local array here lost
	// the backing strings before replay on Go 1.26.12 and 1.27.5.
	first, second := f.seed(t, "a"), f.seed(t, "b")
	cmd := [2]migration.PinRunning{f.pin(t, first), f.pin(t, second)}
	var err [2]error
	var pin [2]RunningSourcePin
	var wg sync.WaitGroup
	for i := range cmd {
		wg.Go(func() { pin[i], err[i] = f.settlement.PinRunningSource(cmd[i]) })
	}
	wg.Wait()
	winner := 0
	held, refused := first, second
	if err[0] != nil {
		winner = 1
		held, refused = second, first
	}
	loser := 1 - winner
	require.NoError(t, err[winner])
	require.ErrorIs(t, err[loser], backend.ErrInsufficientResources)
	require.Zero(t, pin[loser])
	require.Equal(t, uint64(1), pin[winner].Fence())
	before := f.snapshot(t)
	f.reopen(t, RunningSourceConfig{})
	again, replayErr := f.settlement.PinRunningSource(f.pin(t, held))
	require.NoError(t, replayErr)
	require.Equal(t, pin[winner].Fence(), again.Fence())
	_, replayErr = f.settlement.PinRunningSource(f.pin(t, refused))
	require.ErrorIs(t, replayErr, backend.ErrInsufficientResources)
	require.Equal(t, before, f.snapshot(t))
}

func TestRunningMigrationArmVersusCancel(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	source := f.seed(t, "race")
	for range 12 {
		source.Intent = nextSourceRequest(t, source.Intent)
		pin, err := f.settlement.PinRunningSource(f.pin(t, source))
		require.NoError(t, err)
		binding := runningBinding(source, pin)
		arm := f.arm(t, binding)
		cancel := f.abort(t, source)
		var armErr, cancelErr error
		var wg sync.WaitGroup
		wg.Go(func() { armErr = f.settlement.ArmRunningClose(pin, arm) })
		wg.Go(func() { cancelErr = f.settlement.AbortRunningSource(cancel) })
		wg.Wait()
		if armErr == nil {
			require.ErrorIs(t, cancelErr, ErrCloseSubmissionPending)
			require.NoError(t, f.settlement.ExcludeRunningClose(f.exclude(t, binding)))
		} else {
			require.ErrorIs(t, armErr, ErrRunningSourceConflict)
			require.NoError(t, cancelErr)
		}
		after := f.snapshot(t)
		require.ErrorIs(t, f.settlement.ArmRunningClose(pin, arm), ErrRunningSourceConflict)
		_, err = f.settlement.PinRunningSource(f.pin(t, source))
		require.ErrorIs(t, err, ErrRunningSourceConflict)
		require.Equal(t, after, f.snapshot(t))
	}
	require.NoError(t, f.stores.callbacks.Healthy())
}

func TestRunningMigrationRefusesStaleOrForeignEvidence(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	source := f.seed(t, "stale")
	cmd := f.pin(t, source)
	before := f.snapshot(t)
	for _, alter := range []func(*migration.RunningSource){
		func(s *migration.RunningSource) { s.Intent.Source.Backend = "elsewhere" },
		func(s *migration.RunningSource) { s.Intent.Source.StorageID = uuid.NewString() },
		func(s *migration.RunningSource) { s.Intent.ProviderUUID = uuid.NewString() },
		func(s *migration.RunningSource) { s.Intent.Tenant = "other" },
		func(s *migration.RunningSource) { s.ReleaseVersion++ },
		func(s *migration.RunningSource) { s.ReleaseSHA256 = strings.Repeat("f", 64) },
		func(s *migration.RunningSource) { s.HeadSHA256 = strings.Repeat("f", 64) },
	} {
		bad := source
		alter(&bad)
		if bad.Intent.Source.StorageID != source.Intent.Source.StorageID {
			_, err := f.verifier.VerifyPinRunning(f.signed(t, bad, migration.PinRunningPath))
			require.Error(t, err)
			continue
		}
		pin, err := f.settlement.PinRunningSource(f.pin(t, bad))
		require.ErrorIs(t, err, ErrRunningSourceConflict)
		require.Zero(t, pin)
	}
	_, err := f.settlement.PinRunningSource(migration.PinRunning{})
	require.Error(t, err)
	require.Error(t, f.settlement.AbortRunningSource(migration.AbortRunning{}))
	require.Error(t, f.settlement.ExcludeRunningClose(migration.ExcludeClose{}))
	require.Equal(t, before, f.snapshot(t))
	require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, source)))
	terminal := f.snapshot(t)
	f.reopen(t, oneRunningSlot())
	_, err = f.settlement.PinRunningSource(cmd)
	require.Error(t, err)
	_, err = f.settlement.PinRunningSource(f.pin(t, source))
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	require.Equal(t, terminal, f.snapshot(t))
}

func TestRunningMigrationCorruptionNeverGrantsCleanup(t *testing.T) {
	for _, what := range []string{"owner", "request", "charge", "slot", "owner-root", "request-root"} {
		t.Run(what, func(t *testing.T) {
			f := newRunningFixture(t, oneRunningSlot())
			source := f.seed(t, "corrupt")
			_, err := f.settlement.PinRunningSource(f.pin(t, source))
			require.NoError(t, err)
			callbacks := f.stores.callbacks
			lease := source.Intent.SourceLease
			require.NoError(t, callbacks.update(func(tx *bolt.Tx) error {
				key := []byte(source.Intent.Key())
				requests := tx.Bucket(runningRequestsBucket)
				switch what {
				case "owner":
					return tx.Bucket(runningOwnersBucket).Delete([]byte(lease))
				case "request":
					return requests.Delete(key)
				case "charge":
					return requests.Put(key, bytes.ReplaceAll(requests.Get(key), []byte("1024"), []byte("512")))
				case "slot":
					return tx.Bucket(callbackLeaseMutationUUIDSlotBucketName).Delete([]byte(lease))
				case "owner-root":
					return tx.DeleteBucket(runningOwnersBucket)
				case "request-root":
					return tx.DeleteBucket(runningRequestsBucket)
				default:
					panic("unknown corruption")
				}
			}))
			before := f.snapshot(t)
			require.Error(t, callbacks.Healthy())
			request, err := f.settlement.NewCloseRequest(lease, false)
			require.NoError(t, err)
			_, err = f.settlement.BeginClose(request)
			require.Error(t, err)
			require.Equal(t, before, f.snapshot(t))
			require.NoError(t, callbacks.Close())
			require.Error(t, VerifyCallbackStoreStorage(f.stores.callbackPath, f.stores.storage))
			bound, err := BindAuthoritativeStorePath(f.stores.callbackPath)
			require.NoError(t, err)
			require.Error(t, VerifyBoundCallbackStoreStorage(bound, f.stores.storage))
			require.NoError(t, bound.Close())
			_, err = InspectCallbackStoreReadOnly(f.stores.callbackPath)
			require.Error(t, err)
			_, err = OpenIdentityBoundCallbackStore(CallbackStoreConfig{DBPath: f.stores.callbackPath}, f.stores.storage, f.stores.gate)
			require.Error(t, err)
		})
	}
}

func TestRunningMigrationSettledOperationAndReleaseFence(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	spec := seedCloseSettlementRelease(t, f.stores, "settled")
	before := f.observe(t, spec)
	admission, err := beginTestOperationIntent(t, f.stores.callbacks, spec)
	require.NoError(t, err)
	claim := startCallbackOperationForTest(t, f.stores.callbacks, createdOperationClaim(t, admission))
	_, err = f.settlement.ObserveRunningSource(before.Intent)
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	_, err = f.stores.callbacks.ResolveOperationIntent(claim, backend.CallbackStatusSuccess, "")
	require.NoError(t, err)
	_, err = f.settlement.PinRunningSource(f.pin(t, before))
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	source := f.observe(t, spec)
	require.NotEqual(t, before.HeadSHA256, source.HeadSHA256)
	pin, err := f.settlement.PinRunningSource(f.pin(t, source))
	require.NoError(t, err)
	require.NoError(t, f.stores.callbacks.Healthy())
	require.NoError(t, f.settlement.verifyRunningSources())
	// Simulate a mismatched release journal after a partial offline restore.
	seedCloseSettlementRelease(t, f.stores, "settled")
	held := f.snapshot(t)
	err = f.settlement.ArmRunningClose(pin, f.arm(t, runningBinding(source, pin)))
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	_, err = NewCloseSettlement(f.stores.callbacks, f.stores.releases, f.stores.retentions)
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	require.Equal(t, held, f.snapshot(t))
}

func TestRunningMigrationFundingAndOwnershipAreAtomic(t *testing.T) {
	for _, scope := range []string{"host", "tenant", "partition", "same lease", "empty partition limit"} {
		t.Run(scope, func(t *testing.T) {
			room := RecoveryLimit{Count: 2, DiskMB: 2048}
			cfg := RunningSourceConfig{Host: room, Tenant: room, Partition: room}
			switch scope {
			case "same lease":
				cfg = oneRunningSlot()
			case "host":
				cfg.Host.DiskMB--
			case "tenant":
				cfg.Tenant.Count--
			case "partition":
				cfg.Partition.DiskMB--
			case "empty partition limit":
				cfg.Partition = RecoveryLimit{}
			}
			f := newRunningFixture(t, cfg)
			source := f.seed(t, "first")
			second := f.seed(t, "second")
			before := f.snapshot(t)
			first, err := f.settlement.PinRunningSource(f.pin(t, source))
			if scope == "empty partition limit" {
				require.ErrorIs(t, err, backend.ErrInsufficientResources)
				require.Zero(t, first)
				require.Equal(t, before, f.snapshot(t))
				return
			}
			require.NoError(t, err)
			expected := backend.ErrInsufficientResources
			if scope == "same lease" {
				second = source
				second.Intent = nextSourceRequest(t, source.Intent)
				expected = ErrRunningSourceConflict
			}
			held := f.snapshot(t)
			rejected, err := f.settlement.PinRunningSource(f.pin(t, second))
			require.ErrorIs(t, err, expected)
			require.Zero(t, rejected)
			require.Equal(t, held, f.snapshot(t))
			require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, source)))
			secondPin, err := f.settlement.PinRunningSource(f.pin(t, second))
			require.NoError(t, err)
			require.Equal(t, first.Fence()+1, secondPin.Fence())
			require.NoError(t, f.stores.callbacks.Healthy())
		})
	}
}

func TestRunningMigrationCannotReuseAStoppedRequestKey(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	live := f.seed(t, "live")
	stopped := f.seed(t, "stopped")
	retained := migration.RetainedSource{Intent: stopped.Intent, RowSHA256: strings.Repeat("3", 64)}
	retained.Intent.MigrationID = live.Intent.MigrationID
	first, err := f.verifier.VerifyAbortSource(f.signed(t, retained, migration.AbortSourcePath))
	require.NoError(t, err)
	require.NoError(t, f.settlement.AbortRetainedSource(first))
	before := f.snapshot(t)
	_, err = f.settlement.PinRunningSource(f.pin(t, live))
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	require.ErrorIs(t, f.settlement.AbortRunningSource(f.abort(t, live)), ErrRunningSourceConflict)
	require.Equal(t, before, f.snapshot(t))
	live.Intent = nextSourceRequest(t, live.Intent)
	_, err = f.settlement.PinRunningSource(f.pin(t, live))
	require.NoError(t, err)
	retained.Intent.MigrationID = live.Intent.MigrationID
	delayed, err := f.verifier.VerifyAbortSource(f.signed(t, retained, migration.AbortSourcePath))
	require.NoError(t, err)
	held := f.snapshot(t)
	require.ErrorIs(t, f.settlement.AbortRetainedSource(delayed), ErrRunningSourceConflict)
	cmd, err := f.verifier.VerifyPin(f.signed(t, retained, migration.PinPath))
	require.NoError(t, err)
	_, err = f.settlement.PinRetainedSource(cmd)
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	require.Equal(t, held, f.snapshot(t))
	require.NoError(t, f.stores.retentions.view(func(tx *bolt.Tx) error {
		require.Nil(t, tx.Bucket(migrationSourcesBucket).Get([]byte(live.Intent.Key())))
		return nil
	}))
}

func TestRunningMigrationFreezesNamedPartitionsPerTenant(t *testing.T) {
	cfg := RunningSourceConfig{
		Host: RecoveryLimit{Count: 4, DiskMB: 4096}, Tenant: RecoveryLimit{Count: 2, DiskMB: 2048},
		Partition: RecoveryLimit{Count: 1, DiskMB: 1024}, PartitionSource: "manifest.label:customer",
	}
	f := newRunningFixture(t, cfg)
	seed := func(tenant, old, current string) migration.RunningSource {
		t.Helper()
		spec := testOperationIntentSpec(t, tenant+"-"+old+"-"+current)
		spec.Tenant = tenant
		spec.Manifest = []byte(fmt.Sprintf(`{"services":{"app":{"image":"example.invalid/app:1","labels":{"customer":%q,"project":%q}}}}`, old, current))
		id, err := parseOperationCallbackID(spec.CallbackURL)
		require.NoError(t, err)
		authority, err := NewReleaseRuntimeAuthority(id, spec.Tenant, spec.ProviderUUID, spec.CallbackURL, spec.LifecycleCallbackURL)
		require.NoError(t, err)
		require.NoError(t, f.stores.releases.appendActive(spec.LeaseUUID, Release{
			Manifest: spec.Manifest, Image: "stack", OperationID: id, Items: spec.Items,
			ResourceProfiles: spec.ResourceProfiles, RuntimeAuthority: &authority,
		}))
		return f.observe(t, spec)
	}
	pin := func(source migration.RunningSource) error {
		t.Helper()
		_, err := f.settlement.PinRunningSource(f.pin(t, source))
		return err
	}
	first := seed("tenant-a", "red", "blue")
	require.NoError(t, pin(first))
	cfg.PartitionSource = "manifest.label:project"
	f.reopen(t, cfg)
	// The first reservation still owns red under the previous selector.
	same := seed("tenant-a", "green", "red")
	before := f.snapshot(t)
	require.ErrorIs(t, pin(same), backend.ErrInsufficientResources)
	require.Equal(t, before, f.snapshot(t))
	require.NoError(t, pin(seed("tenant-a", "green", "blue")))
	require.ErrorIs(t, pin(seed("tenant-a", "red", "green")), backend.ErrInsufficientResources)
	require.NoError(t, pin(seed("tenant-b", "green", "red")))
	require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, first)))
	require.NoError(t, pin(same))
}

func TestRunningMigrationHistoryCannotBeAdopted(t *testing.T) {
	for _, name := range [][]byte{runningRequestsBucket, runningOwnersBucket} {
		t.Run(string(name), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "callbacks.db")
			store, err := newUnboundCallbackStoreForTest(CallbackStoreConfig{DBPath: path})
			require.NoError(t, err)
			require.NoError(t, store.update(func(tx *bolt.Tx) error {
				_, err := tx.CreateBucketIfNotExists(name)
				return err
			}))
			require.NoError(t, store.Close())
			before, err := os.ReadFile(path)
			require.NoError(t, err)
			err = prepareExistingBoundStoreForTest(t, path, PrepareBoundCallbackStoreStorage)
			require.ErrorContains(t, err, "running migration history cannot be rebound")
			after, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}
