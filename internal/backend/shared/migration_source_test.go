package shared

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
)

const migrationSecret = "migration-test-command-verification-key"

type sourceFixture struct {
	stores     operationHandoffStores
	settlement *CloseSettlement
	verifier   migration.Verifier
	snapshot   migration.RetainedSource
	closeClaim CloseIntentClaim
}

func (f *sourceFixture) reopen(t *testing.T, age time.Duration) {
	t.Helper()
	require.NoError(t, f.stores.retentions.Close())
	keys, err := hmacauth.NewVerifyKeys(migrationSecret, "")
	require.NoError(t, err)
	verifier, authority, err := migration.NewBoundary(keys)
	require.NoError(t, err)
	f.verifier = verifier
	store, err := OpenIdentityBoundRetentionStore(RetentionStoreConfig{
		DBPath: f.stores.retentionPath, MigrationAuthority: authority, RetentionMaxAge: age,
	}, f.stores.storage, f.stores.gate)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	f.stores.retentions = store
	f.settlement = newCloseSettlementForTest(t, f.stores)
}

func sourceFixtureForTest(t *testing.T, complete bool) *sourceFixture {
	t.Helper()
	return sourceVolumesFixtureForTest(t, complete, 1)
}

func sourceVolumesFixtureForTest(t *testing.T, complete bool, quantity int) *sourceFixture {
	t.Helper()
	f := &sourceFixture{stores: openOperationHandoffStores(t, "docker-a")}
	f.reopen(t, time.Hour)
	spec := seedSettlementQuantity(t, f.stores, "migrate", quantity)
	names := make([]string, quantity)
	for i := range names {
		names[i] = fmt.Sprintf("fred-retained-%s-app-%d", spec.LeaseUUID, i)
	}
	f.closeClaim = admitSettlementClose(t, f.settlement, spec.LeaseUUID, true)
	ok, err := f.settlement.RecordRetention(f.closeClaim, "app", names)
	require.NoError(t, err)
	require.True(t, ok)
	if complete {
		f.finishClose(t)
	}
	id, err := migration.ParseID(uuid.NewString())
	require.NoError(t, err)
	f.snapshot, err = f.stores.retentions.ObserveRetainedSource(migration.Intent{
		Version: migration.Version, MigrationID: id, Tenant: spec.Tenant, ProviderUUID: spec.ProviderUUID,
		SourceLease: spec.LeaseUUID, PlacementRevision: 32, IntentSHA256: strings.Repeat("a", 64),
		Source:      migration.Peer{Backend: "docker-a", StorageID: f.stores.storage.ID().String()},
		Destination: migration.Peer{Backend: "docker-b", StorageID: uuid.NewString()},
	})
	require.NoError(t, err)
	return f
}

func (f *sourceFixture) finishClose(t *testing.T) {
	t.Helper()
	proof, err := f.settlement.ProveRetention(f.closeClaim)
	require.NoError(t, err)
	_, err = completeRetainedForTest(f.settlement, f.closeClaim, proof)
	require.NoError(t, err)
}

func signedSourceRequest(t *testing.T, snapshot migration.RetainedSource, action string) (*http.Request, []byte) {
	t.Helper()
	body, err := json.Marshal(snapshot)
	require.NoError(t, err)
	storage, err := backendidentity.Parse(snapshot.Intent.Source.StorageID)
	require.NoError(t, err)
	path, err := backendidentity.BoundPath(storage, action)
	require.NoError(t, err)
	request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	request.Header.Set(hmacauth.SignatureHeader, hmacauth.SignRequest(migrationSecret, request, body))
	return request, body
}

func (f *sourceFixture) pin(t *testing.T, snapshot migration.RetainedSource) migration.PinRetained {
	t.Helper()
	r, body := signedSourceRequest(t, snapshot, migration.PinPath)
	cmd, err := f.verifier.VerifyPin(r, body)
	require.NoError(t, err)
	return cmd
}

func (f *sourceFixture) abort(t *testing.T, snapshot migration.RetainedSource) migration.AbortSource {
	t.Helper()
	r, body := signedSourceRequest(t, snapshot, migration.AbortSourcePath)
	cmd, err := f.verifier.VerifyAbortSource(r, body)
	require.NoError(t, err)
	return cmd
}

func nextSourceRequest(t *testing.T, i migration.Intent) migration.Intent {
	t.Helper()
	id, err := migration.ParseID(uuid.NewString())
	require.NoError(t, err)
	i.MigrationID = id
	return i
}

func TestMigrationSourcePinExcludesCleanupAndRestore(t *testing.T) {
	f := sourceFixtureForTest(t, true)
	store := f.stores.retentions
	lease := f.snapshot.Intent.SourceLease
	candidate := activeRetentionCandidateForTest(t, store, lease)
	original := candidate.Entry()
	cmd := f.pin(t, f.snapshot)
	pin, err := f.settlement.PinRetainedSource(cmd)
	require.NoError(t, err)
	require.Positive(t, pin.Fence())
	after := rawRetentionRow(t, store, lease)
	repeated, err := f.settlement.PinRetainedSource(cmd)
	require.NoError(t, err)
	require.Equal(t, pin.Fence(), repeated.Fence())
	protected, err := store.PinnedSource(pin)
	require.NoError(t, err)
	require.Equal(t, original.Generation+1, protected.Generation)
	require.Equal(t, original.ResourceProfiles, protected.ResourceProfiles)
	require.Equal(t, original.RetainedVolumeNames, protected.RetainedVolumeNames)
	require.Equal(t, RetentionStatusMigrating, protected.Status)
	require.True(t, protected.HoldsRetainedDisk())
	protected.RetainedVolumeNames[0] = "other"
	protected.ResourceProfiles[0].DiskMB++
	_, err = store.PinnedSource(RetainedSourcePin{})
	require.ErrorIs(t, err, ErrNotRestorable)
	other := boundRetentionStoreForTest(t)
	_, err = other.PinnedSource(pin)
	require.ErrorIs(t, err, ErrNotRestorable)

	// staleSweep, including a stale orphan scan and both kinds of reaping
	for _, expire := range []bool{false, true} {
		proof, ok, err := store.beginReaping(candidate, time.Nanosecond, expire)
		require.NoError(t, err)
		require.False(t, ok)
		require.False(t, proof.Valid())
	}
	deleted, err := store.pruneOrphanedActive(candidate)
	require.NoError(t, err)
	require.False(t, deleted)
	selected, err := store.ListExpiredCandidates(time.Nanosecond)
	require.NoError(t, err)
	require.Empty(t, selected)
	all, evictable, err := store.ListTenantRetentionCandidates(original.Tenant)
	require.NoError(t, err)
	require.Len(t, all, 1)
	require.Empty(t, evictable)
	_, err = claimRestoringForTest(store, original, uuid.NewString())
	require.ErrorIs(t, err, ErrNotRestorable)
	merged, err := store.putActiveMergedForTest(original)
	require.NoError(t, err)
	require.False(t, merged)
	req, err := f.settlement.NewCleanupCloseRequest(lease)
	require.NoError(t, err)
	_, err = f.settlement.BeginCleanupClose(req)
	require.ErrorIs(t, err, ErrCloseIntentConflict)
	require.Equal(t, after, rawRetentionRow(t, store, lease))
	require.NoError(t, store.Healthy())
}

func TestMigrationSourceCleanupCannotDisplacePermanentReceipt(t *testing.T) {
	f := sourceFixtureForTest(t, true)
	snapshot := f.snapshot
	lease := snapshot.Intent.SourceLease
	before := rawRetentionRow(t, f.stores.retentions, lease)
	request, err := f.settlement.NewCleanupCloseRequest(lease)
	require.NoError(t, err)
	// The retention row is still Active. The release was retired
	// on settlement. Cleanup has no authority to replace the closed head.
	_, err = f.settlement.BeginCleanupClose(request)
	require.ErrorIs(t, err, ErrCloseAuthorityMissing)
	receipts, err := f.stores.callbacks.LookupClosedLeaseReceipts([]string{lease})
	require.NoError(t, err)
	require.Len(t, receipts, 1)
	require.False(t, receipts[0].CleanupOnly())
	require.Equal(t, before, rawRetentionRow(t, f.stores.retentions, lease))
	pin, err := f.settlement.PinRetainedSource(f.pin(t, snapshot))
	require.NoError(t, err)
	_, err = f.settlement.BeginCleanupClose(request)
	require.ErrorIs(t, err, ErrCloseIntentConflict)
	_, err = f.stores.retentions.PinnedSource(pin)
	require.NoError(t, err)
}

func TestMigrationSourceFullJournalPreservesProtectedOwnership(t *testing.T) {
	f := sourceFixtureForTest(t, true)
	store := f.stores.retentions
	lease := f.snapshot.Intent.SourceLease
	cmd := f.pin(t, f.snapshot)
	first, err := f.settlement.PinRetainedSource(cmd)
	require.NoError(t, err)
	require.NoError(t, store.update(func(tx *bolt.Tx) error {
		return tx.Bucket(migrationSourcesBucket).SetSequence(maxAuthoritativeInspectionRows)
	}))
	again, err := f.settlement.PinRetainedSource(cmd)
	require.NoError(t, err)
	require.Equal(t, first.Fence(), again.Fence())
	require.NoError(t, f.settlement.AbortRetainedSource(f.abort(t, f.snapshot)))
	before := rawRetentionRow(t, store, lease)
	next, err := store.ObserveRetainedSource(nextSourceRequest(t, f.snapshot.Intent))
	require.NoError(t, err)
	pin, err := f.settlement.PinRetainedSource(f.pin(t, next))
	require.ErrorContains(t, err, "journal is full")
	require.Zero(t, pin)
	require.ErrorContains(t, f.settlement.AbortRetainedSource(f.abort(t, next)), "journal is full")
	require.Equal(t, before, rawRetentionRow(t, store, lease))
	// The attempted handoff must roll back the old fence as well.
	after, err := store.ObserveRetainedSource(next.Intent)
	require.NoError(t, err)
	require.Equal(t, next, after)
}

func TestMigrationSourceRequiresSettledExactRow(t *testing.T) {
	f := sourceFixtureForTest(t, false)
	store := f.stores.retentions
	cmd := f.pin(t, f.snapshot)
	_, err := f.settlement.PinRetainedSource(cmd)
	require.ErrorIs(t, err, ErrNotRestorable)
	// A retry adds a volume at the same retention generation.
	ok, err := f.settlement.RecordRetention(f.closeClaim, "app", []string{"fred-retained-" + f.snapshot.Intent.SourceLease + "-app-1"})
	require.NoError(t, err)
	require.True(t, ok)
	f.finishClose(t)
	after := rawRetentionRow(t, store, f.snapshot.Intent.SourceLease)
	snapshot, err := store.ObserveRetainedSource(f.snapshot.Intent)
	require.NoError(t, err)
	require.Equal(t, f.snapshot.Generation, snapshot.Generation)
	require.NotEqual(t, f.snapshot.RowSHA256, snapshot.RowSHA256)
	for _, bad := range []migration.PinRetained{cmd, {}, sourceFixtureForTest(t, true).pin(t, snapshot)} {
		pin, err := f.settlement.PinRetainedSource(bad)
		require.Error(t, err)
		require.Zero(t, pin)
		require.Equal(t, after, rawRetentionRow(t, store, snapshot.Intent.SourceLease))
	}
	for _, tamper := range []func(*migration.RetainedSource){
		func(s *migration.RetainedSource) { s.Intent.Source.StorageID = uuid.NewString() },
		func(s *migration.RetainedSource) { s.Intent.Source.Backend = "other" },
		func(s *migration.RetainedSource) { s.Intent.Tenant = "other" },
		func(s *migration.RetainedSource) { s.Intent.ProviderUUID = uuid.NewString() },
		func(s *migration.RetainedSource) { s.Generation++ },
	} {
		bad := snapshot
		tamper(&bad)
		_, err = f.settlement.PinRetainedSource(f.pin(t, bad))
		require.Error(t, err)
		require.Equal(t, after, rawRetentionRow(t, store, snapshot.Intent.SourceLease))
	}
	_, err = f.settlement.PinRetainedSource(f.pin(t, snapshot))
	require.NoError(t, err)
}

func TestMigrationSourceRestartAbortAndReclaim(t *testing.T) {
	f := sourceFixtureForTest(t, true)
	original := f.pin(t, f.snapshot)
	first, err := f.settlement.PinRetainedSource(original)
	require.NoError(t, err)
	f.reopen(t, time.Nanosecond) // the original row is now too old for ordinary restore
	store := f.stores.retentions
	_, err = store.PinnedSource(first)
	require.Error(t, err)
	_, err = f.settlement.PinRetainedSource(original)
	require.Error(t, err)
	repeated, err := f.settlement.PinRetainedSource(f.pin(t, f.snapshot))
	require.NoError(t, err)
	require.Equal(t, first.Fence(), repeated.Fence())
	changed := f.snapshot
	changed.Intent.Destination.StorageID = uuid.NewString()
	_, err = f.settlement.PinRetainedSource(f.pin(t, changed))
	require.Error(t, err)
	require.Error(t, f.settlement.AbortRetainedSource(f.abort(t, changed)))
	_, err = store.PinnedSource(repeated)
	require.NoError(t, err)
	require.NoError(t, f.settlement.AbortRetainedSource(f.abort(t, f.snapshot)))
	_, err = store.PinnedSource(repeated)
	require.Error(t, err)
	_, err = f.settlement.PinRetainedSource(f.pin(t, f.snapshot))
	require.Error(t, err)
	f.reopen(t, time.Nanosecond)
	store = f.stores.retentions
	next, err := store.ObserveRetainedSource(nextSourceRequest(t, f.snapshot.Intent))
	require.NoError(t, err)
	second, err := f.settlement.PinRetainedSource(f.pin(t, next))
	require.NoError(t, err)
	require.Greater(t, second.Fence(), first.Fence())
	protected := rawRetentionRow(t, store, next.Intent.SourceLease)
	require.NoError(t, f.settlement.AbortRetainedSource(f.abort(t, f.snapshot)))
	_, err = store.PinnedSource(second)
	require.NoError(t, err)
	require.Equal(t, protected, rawRetentionRow(t, store, next.Intent.SourceLease))
	require.NoError(t, store.Healthy())
}

func TestMigrationSourceAbortBeforePinSurvivesRestart(t *testing.T) {
	f := sourceFixtureForTest(t, true)
	before := rawRetentionRow(t, f.stores.retentions, f.snapshot.Intent.SourceLease)
	require.NoError(t, f.settlement.AbortRetainedSource(f.abort(t, f.snapshot)))
	f.reopen(t, time.Hour)
	pin, err := f.settlement.PinRetainedSource(f.pin(t, f.snapshot))
	require.ErrorIs(t, err, ErrNotRestorable)
	require.Zero(t, pin)
	require.Equal(t, before, rawRetentionRow(t, f.stores.retentions, f.snapshot.Intent.SourceLease))
}

func TestMigrationSourcePinAndReapingSerialize(t *testing.T) {
	f := sourceFixtureForTest(t, true)
	store := f.stores.retentions
	cmd := f.pin(t, f.snapshot)
	candidate := activeRetentionCandidateForTest(t, store, f.snapshot.Intent.SourceLease)
	start := make(chan struct{})
	var wg sync.WaitGroup
	var pinned RetainedSourcePin
	var reaping ReapingRetentionProof
	var pinErr, reapErr error
	var begun bool
	wg.Go(func() { <-start; pinned, pinErr = f.settlement.PinRetainedSource(cmd) })
	wg.Go(func() { <-start; reaping, begun, reapErr = store.BeginReaping(candidate) })
	close(start)
	wg.Wait()
	require.NoError(t, reapErr)
	require.NotEqual(t, begun, pinErr == nil)
	require.Equal(t, begun, reaping.Valid())
	require.Equal(t, !begun, pinned.Fence() != 0)
	require.NoError(t, store.Healthy())
}

func TestMigrationSourceRejectsBrokenOwnershipOnOpen(t *testing.T) {
	for name, damage := range map[string]func(*bolt.Tx, string, string) error{
		"foreign backend": func(tx *bolt.Tx, key, lease string) error {
			bucket := tx.Bucket(migrationSourcesBucket)
			return bucket.Put([]byte(key), bytes.ReplaceAll(bucket.Get([]byte(key)), []byte("docker-a"), []byte("docker-c")))
		},
		"missing pin": func(tx *bolt.Tx, key, lease string) error {
			return tx.Bucket(migrationSourcesBucket).Delete([]byte(key))
		},
		"missing source": func(tx *bolt.Tx, key, lease string) error {
			return tx.Bucket(retentionBucketName).Delete([]byte(lease))
		},
		"future phase": func(tx *bolt.Tx, key, lease string) error {
			bucket := tx.Bucket(migrationSourcesBucket)
			return bucket.Put([]byte(key), bytes.ReplaceAll(bucket.Get([]byte(key)), []byte("held"), []byte("unknown")))
		},
		"rewound fence": func(tx *bolt.Tx, key, lease string) error { return tx.Bucket(migrationSourcesBucket).SetSequence(0) },
	} {
		t.Run(name, func(t *testing.T) {
			f := sourceFixtureForTest(t, true)
			store := f.stores.retentions
			_, err := f.settlement.PinRetainedSource(f.pin(t, f.snapshot))
			require.NoError(t, err)
			require.NoError(t, store.update(func(tx *bolt.Tx) error { return damage(tx, f.snapshot.Intent.Key(), f.snapshot.Intent.SourceLease) }))
			require.Error(t, store.Healthy())
			require.NoError(t, store.Close())
			_, err = OpenIdentityBoundRetentionStore(RetentionStoreConfig{DBPath: f.stores.retentionPath}, f.stores.storage, f.stores.gate)
			require.Error(t, err)
		})
	}
}

func TestMigrationSourcePinBoundedAndExpiring(t *testing.T) {
	f := sourceFixtureForTest(t, true)
	lease := f.snapshot.Intent.SourceLease
	before := rawRetentionRow(t, f.stores.retentions, lease)
	oversized := f.snapshot
	oversized.Intent.Destination.Backend = strings.Repeat("x", maxAuthoritativeInspectionBytes/maxAuthoritativeInspectionRows)
	_, err := f.settlement.PinRetainedSource(f.pin(t, oversized))
	require.ErrorContains(t, err, "journal slot")
	require.ErrorContains(t, f.settlement.AbortRetainedSource(f.abort(t, oversized)), "journal slot")
	require.Equal(t, before, rawRetentionRow(t, f.stores.retentions, lease))
	require.NoError(t, f.stores.retentions.view(func(tx *bolt.Tx) error {
		require.Nil(t, tx.Bucket(migrationSourcesBucket), "failed commands must not change the durable schema")
		return nil
	}))
	f.reopen(t, time.Nanosecond)
	_, err = f.settlement.PinRetainedSource(f.pin(t, f.snapshot))
	require.ErrorIs(t, err, ErrNoRetention)
	require.Equal(t, before, rawRetentionRow(t, f.stores.retentions, lease))
}

func TestMigrationSourceConcurrentReplayAndConflictingKey(t *testing.T) {
	f := sourceFixtureForTest(t, true)
	same := f.pin(t, f.snapshot)
	changed := f.snapshot
	changed.Intent.IntentSHA256 = strings.Repeat("b", 64)
	conflict := f.pin(t, changed)
	start := make(chan struct{})
	const contenders = 16
	var wg sync.WaitGroup
	var pins [contenders]RetainedSourcePin
	var errs [contenders]error
	for j := range contenders {
		command := same
		if j%2 != 0 {
			command = conflict
		}
		wg.Go(func() {
			<-start
			pins[j], errs[j] = f.settlement.PinRetainedSource(command)
		})
	}
	close(start)
	wg.Wait()
	for j, err := range errs {
		if (j%2 == 0) == (errs[0] == nil) {
			require.NoError(t, err)
			require.Equal(t, uint64(1), pins[j].Fence())
		} else {
			require.ErrorIs(t, err, ErrNotRestorable)
			require.Zero(t, pins[j])
		}
	}
	require.NoError(t, f.stores.retentions.Healthy())
}
