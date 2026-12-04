package shared

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend/shared/manifest"
)

// The tests in this file drive the retention transitions production runs.
// Each opens the store bound to a storage identity, as docker-backend does:
// only a bound store issues the candidate or the proof a transition consumes.

func boundRetentionStoreForTest(t *testing.T) *RetentionStore {
	t.Helper()
	return openOperationHandoffStores(t, "docker-a").retentions
}

// seedBoundRetention writes an Active row a bound store accepts as authority,
// after edit has changed it.
func seedBoundRetention(
	t *testing.T,
	store *RetentionStore,
	name string,
	edit func(*RetentionEntry),
) RetentionEntry {
	t.Helper()
	spec := testOperationIntentSpec(t, name)
	stack, err := manifest.ParsePayload(spec.Manifest)
	require.NoError(t, err)
	entry := RetentionEntry{
		OriginalLeaseUUID:   testLeaseUUID(name + "-source"),
		Tenant:              spec.Tenant,
		ProviderUUID:        spec.ProviderUUID,
		Items:               slices.Clone(spec.Items),
		ResourceProfiles:    CloneSKUResourceSnapshot(spec.ResourceProfiles),
		StackManifest:       stack,
		CallbackURL:         "https://fred.example/callbacks/provision",
		RetainedVolumeNames: []string{"retained-app-0"},
		Status:              RetentionStatusActive,
		CreatedAt:           time.Now(),
	}
	if edit != nil {
		edit(&entry)
	}
	require.NoError(t, store.putForTest(entry))
	return entry
}

func expiredRetention(e *RetentionEntry) { e.CreatedAt = time.Now().Add(-2 * time.Hour) }

// claimRestoringForTest runs the claim transaction production runs and returns
// the proof it issues, with the destination authority given by hand.
func claimRestoringForTest(
	store *RetentionStore,
	source RetentionEntry,
	destination string,
) (RestoringRetentionProof, error) {
	operationID, callbackURL, lifecycleCallbackURL := testRestoreCallbackAuthority()
	return store.claimForRestoreWithAuthority(
		source.OriginalLeaseUUID, destination, 0,
		slices.Clone(source.Items), testResourceProfilesForItems(source.Items),
		operationID, callbackURL, lifecycleCallbackURL, time.Now(), 0,
	)
}

func rawRetentionRow(t *testing.T, store *RetentionStore, leaseUUID string) []byte {
	t.Helper()
	raw, err := store.getRaw(leaseUUID)
	require.NoError(t, err)
	return raw
}

// TestBeginReaping_MarksTheExactActiveRow: Active becomes Reaping in one
// transaction that stamps ReapingSince and advances the generation. A
// candidate whose row has changed or is gone marks nothing.
func TestBeginReaping_MarksTheExactActiveRow(t *testing.T) {
	s := boundRetentionStoreForTest(t)
	entry := seedBoundRetention(t, s, "begin-reaping", func(e *RetentionEntry) { e.Generation = 4 })
	candidate := activeRetentionCandidateForTest(t, s, entry.OriginalLeaseUUID)

	proof, ok, err := s.BeginReaping(candidate)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, entry.RetainedVolumeNames, proof.Entry().RetainedVolumeNames)
	got, err := s.Get(entry.OriginalLeaseUUID)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, RetentionStatusReaping, got.Status)
	assert.False(t, got.ReapingSince.IsZero(), "ReapingSince must be stamped")
	assert.Equal(t, 5, got.Generation)
	assertIndexConsistent(t, s)

	before := rawRetentionRow(t, s, entry.OriginalLeaseUUID)
	_, ok, err = s.BeginReaping(candidate)
	require.NoError(t, err)
	assert.False(t, ok, "the row is already reaping")
	assert.Equal(t, before, rawRetentionRow(t, s, entry.OriginalLeaseUUID))

	gone := seedBoundRetention(t, s, "begin-reaping-gone", nil)
	goneCandidate := activeRetentionCandidateForTest(t, s, gone.OriginalLeaseUUID)
	require.NoError(t, s.deleteForTest(gone.OriginalLeaseUUID))
	_, ok, err = s.BeginReaping(goneCandidate)
	require.NoError(t, err)
	assert.False(t, ok, "an absent row marks nothing")
}

// TestBeginExpiredReaping_RepeatsTheAgeCheckInItsTransaction takes the
// candidate of a fresh row from the unfiltered listing, so only the check
// inside the transaction can refuse it.
func TestBeginExpiredReaping_RepeatsTheAgeCheckInItsTransaction(t *testing.T) {
	s := boundRetentionStoreForTest(t)
	maxAge := time.Hour

	expired := seedBoundRetention(t, s, "expired", expiredRetention)
	_, ok, err := s.BeginExpiredReaping(activeRetentionCandidateForTest(t, s, expired.OriginalLeaseUUID), maxAge)
	require.NoError(t, err)
	require.True(t, ok)
	got, err := s.Get(expired.OriginalLeaseUUID)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, RetentionStatusReaping, got.Status)
	assert.False(t, got.ReapingSince.IsZero())

	fresh := seedBoundRetention(t, s, "fresh", nil)
	before := rawRetentionRow(t, s, fresh.OriginalLeaseUUID)
	_, ok, err = s.BeginExpiredReaping(activeRetentionCandidateForTest(t, s, fresh.OriginalLeaseUUID), maxAge)
	require.NoError(t, err)
	assert.False(t, ok, "a fresh row is not reaped")
	assert.Equal(t, before, rawRetentionRow(t, s, fresh.OriginalLeaseUUID))

	old := seedBoundRetention(t, s, "no-age-limit", expiredRetention)
	before = rawRetentionRow(t, s, old.OriginalLeaseUUID)
	_, ok, err = s.BeginExpiredReaping(activeRetentionCandidateForTest(t, s, old.OriginalLeaseUUID), 0)
	require.NoError(t, err)
	assert.False(t, ok, "no age limit reaps nothing")
	assert.Equal(t, before, rawRetentionRow(t, s, old.OriginalLeaseUUID))
}

// TestListExpiredCandidates_ActiveAndExpiredOnly: an expired row that is
// restoring or already reaping is not selected, nor is a fresh one.
func TestListExpiredCandidates_ActiveAndExpiredOnly(t *testing.T) {
	s := boundRetentionStoreForTest(t)

	active := seedBoundRetention(t, s, "expired-active", expiredRetention)
	restoring := seedBoundRetention(t, s, "expired-restoring", expiredRetention)
	_, err := claimRestoringForTest(s, restoring, testLeaseUUID("expired-restoring-destination"))
	require.NoError(t, err)
	reaping := seedBoundRetention(t, s, "expired-reaping", expiredRetention)
	_, ok, err := s.BeginReaping(activeRetentionCandidateForTest(t, s, reaping.OriginalLeaseUUID))
	require.NoError(t, err)
	require.True(t, ok)
	seedBoundRetention(t, s, "fresh-active", nil)

	candidates, err := s.ListExpiredCandidates(time.Hour)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	assert.Equal(t, active.OriginalLeaseUUID, candidates[0].Entry().OriginalLeaseUUID)

	candidates, err = s.ListExpiredCandidates(0)
	require.NoError(t, err)
	assert.Empty(t, candidates, "no age limit selects nothing")
}

// TestRollbackRestoring_ReturnsTheSourceToActive: the exact proof publishes
// the Active row with its sizing and none of the destination's authority. A
// consumed proof, an absent row and different sizing change nothing.
func TestRollbackRestoring_ReturnsTheSourceToActive(t *testing.T) {
	s := boundRetentionStoreForTest(t)
	source := seedBoundRetention(t, s, "rollback", func(e *RetentionEntry) { e.Generation = 4 })
	proof, err := claimRestoringForTest(s, source, testLeaseUUID("rollback-destination"))
	require.NoError(t, err)
	require.Equal(t, 5, proof.Entry().Generation)

	_, err = s.RollbackRestoring(proof, source.ResourceProfiles)
	require.NoError(t, err)
	got, err := s.Get(source.OriginalLeaseUUID)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, RetentionStatusActive, got.Status)
	assert.Equal(t, 6, got.Generation)
	assert.Equal(t, source.ResourceProfiles, got.ResourceProfiles)
	assert.Empty(t, got.NewLeaseUUID)
	assert.True(t, got.RestoringSince.IsZero())
	assert.Empty(t, got.DestinationItems)
	assert.Empty(t, got.DestinationResourceProfiles)
	assert.True(t, got.DestinationOperationID.IsZero())
	assert.Empty(t, got.DestinationCallbackURL)
	assert.Empty(t, got.DestinationLifecycleCallbackURL)
	assertIndexConsistent(t, s)

	before := rawRetentionRow(t, s, source.OriginalLeaseUUID)
	_, err = s.RollbackRestoring(proof, source.ResourceProfiles)
	require.ErrorContains(t, err, "generation changed", "a consumed proof reverts nothing")
	assert.Equal(t, before, rawRetentionRow(t, s, source.OriginalLeaseUUID))

	gone := seedBoundRetention(t, s, "rollback-gone", nil)
	goneProof, err := claimRestoringForTest(s, gone, testLeaseUUID("rollback-gone-destination"))
	require.NoError(t, err)
	require.NoError(t, s.deleteForTest(gone.OriginalLeaseUUID))
	_, err = s.RollbackRestoring(goneProof, gone.ResourceProfiles)
	require.ErrorIs(t, err, ErrNoRetention)

	sized := seedBoundRetention(t, s, "rollback-sizing", nil)
	sizedProof, err := claimRestoringForTest(s, sized, testLeaseUUID("rollback-sizing-destination"))
	require.NoError(t, err)
	before = rawRetentionRow(t, s, sized.OriginalLeaseUUID)
	mismatched := CloneSKUResourceSnapshot(sized.ResourceProfiles)
	mismatched[0].DiskMB++
	_, err = s.RollbackRestoring(sizedProof, mismatched)
	require.ErrorContains(t, err, "differ from durable")
	assert.Equal(t, before, rawRetentionRow(t, s, sized.OriginalLeaseUUID),
		"a caller cannot replace recorded sizing")

	// A restoring row without sizing predates the 0.14 line, and startup
	// refuses it. A caller cannot size it either.
	unsized := seedBoundRetention(t, s, "rollback-unsized", func(e *RetentionEntry) { e.ResourceProfiles = nil })
	unsizedProof, err := claimRestoringForTest(s, unsized, testLeaseUUID("rollback-unsized-destination"))
	require.NoError(t, err)
	before = rawRetentionRow(t, s, unsized.OriginalLeaseUUID)
	_, err = s.RollbackRestoring(unsizedProof, testResourceProfilesForItems(unsized.Items))
	require.ErrorContains(t, err, "differ from durable")
	assert.Equal(t, before, rawRetentionRow(t, s, unsized.OriginalLeaseUUID),
		"a caller cannot size a row that recorded none")
}

// TestDeleteRestoring_RemovesTheRowAndItsIndexEntry: the exact proof removes
// the row from the bucket and from the status index, and a second use finds
// nothing to delete.
func TestDeleteRestoring_RemovesTheRowAndItsIndexEntry(t *testing.T) {
	s := boundRetentionStoreForTest(t)
	source := seedBoundRetention(t, s, "delete-restoring", nil)
	proof, err := claimRestoringForTest(s, source, testLeaseUUID("delete-restoring-destination"))
	require.NoError(t, err)

	deleted, err := s.DeleteRestoring(proof)
	require.NoError(t, err)
	require.True(t, deleted)
	got, err := s.Get(source.OriginalLeaseUUID)
	require.NoError(t, err)
	assert.Nil(t, got)
	restoring, err := s.ListRestoring()
	require.NoError(t, err)
	assert.Empty(t, restoring, "the status index is updated with the delete")
	assertIndexConsistent(t, s)

	deleted, err = s.DeleteRestoring(proof)
	require.NoError(t, err)
	assert.False(t, deleted, "deleting an absent row is idempotent")
}

// TestRetentionIndex_TransitionsKeepItConsistent runs every transition
// production has and compares the index with a rebuild after each.
func TestRetentionIndex_TransitionsKeepItConsistent(t *testing.T) {
	s := boundRetentionStoreForTest(t)

	first := seedBoundRetention(t, s, "index-1", nil)
	assertIndexConsistent(t, s)
	restoring, err := claimRestoringForTest(s, first, testLeaseUUID("index-1-destination")) // active -> restoring
	require.NoError(t, err)
	assertIndexConsistent(t, s)
	_, err = s.RollbackRestoring(restoring, first.ResourceProfiles) // restoring -> active
	require.NoError(t, err)
	assertIndexConsistent(t, s)
	reaping, ok, err := s.BeginReaping(activeRetentionCandidateForTest(t, s, first.OriginalLeaseUUID)) // active -> reaping
	require.NoError(t, err)
	require.True(t, ok)
	assertIndexConsistent(t, s)
	deleted, err := s.DeleteReaped(reaping) // reaping -> gone
	require.NoError(t, err)
	require.True(t, deleted)
	assertIndexConsistent(t, s)

	// A prune whose candidate is stale changes nothing; an exact one deletes.
	orphan := seedBoundRetention(t, s, "index-orphan", nil)
	stale := activeRetentionCandidateForTest(t, s, orphan.OriginalLeaseUUID)
	seedBoundRetention(t, s, "index-orphan", func(e *RetentionEntry) { e.Generation = 1 })
	deleted, err = s.pruneOrphanedActive(stale)
	require.NoError(t, err)
	require.False(t, deleted)
	assertIndexConsistent(t, s)
	deleted, err = s.pruneOrphanedActive(activeRetentionCandidateForTest(t, s, orphan.OriginalLeaseUUID))
	require.NoError(t, err)
	require.True(t, deleted)
	assertIndexConsistent(t, s)

	expired := seedBoundRetention(t, s, "index-expired", expiredRetention)
	_, ok, err = s.BeginExpiredReaping(activeRetentionCandidateForTest(t, s, expired.OriginalLeaseUUID), time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	assertIndexConsistent(t, s)

	restored := seedBoundRetention(t, s, "index-restored", nil)
	restoring, err = claimRestoringForTest(s, restored, testLeaseUUID("index-restored-destination"))
	require.NoError(t, err)
	deleted, err = s.DeleteRestoring(restoring) // restoring -> gone
	require.NoError(t, err)
	require.True(t, deleted)
	assertIndexConsistent(t, s)
}

// TestRetentionIndex_RefusesARowUnderAnotherKey: no transition can move a row
// stored under a key that is not its lease, because the index and every
// listing refuse the bucket first.
func TestRetentionIndex_RefusesARowUnderAnotherKey(t *testing.T) {
	s := boundRetentionStoreForTest(t)
	entry := seedBoundRetention(t, s, "mis-keyed", nil)
	row := rawRetentionRow(t, s, entry.OriginalLeaseUUID)
	require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(retentionBucketName).Put([]byte(testLeaseUUID("another-key")), row)
	}))

	require.ErrorContains(t, s.ReIndex(), "bucket key differs")
	_, err := s.List()
	require.ErrorContains(t, err, "bucket key differs")
	require.ErrorContains(t, s.Healthy(), "bucket key differs")
}

// TestRetentionIndex_ConcurrentReadersAndTransitions runs the transitions
// against index readers and a rebuild; it is meaningful under -race.
func TestRetentionIndex_ConcurrentReadersAndTransitions(t *testing.T) {
	s := boundRetentionStoreForTest(t)
	const rows = 20
	entries := make([]RetentionEntry, rows)
	for i := range entries {
		entries[i] = seedBoundRetention(t, s, fmt.Sprintf("concurrent-%d", i), nil)
	}

	stop := make(chan struct{})
	errCh := make(chan error, 64)
	fail := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}

	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			entry := entries[i%rows]
			destination := testLeaseUUID(fmt.Sprintf("concurrent-destination-%d", i%rows))
			if proof, err := claimRestoringForTest(s, entry, destination); err == nil {
				if _, err := s.RollbackRestoring(proof, entry.ResourceProfiles); err != nil {
					fail(err)
					return
				}
			}
			candidates, err := s.ListActiveCandidates()
			if err != nil {
				fail(err)
				return
			}
			for _, candidate := range candidates {
				if candidate.Entry().OriginalLeaseUUID != entry.OriginalLeaseUUID {
					continue
				}
				if _, _, err := s.BeginReaping(candidate); err != nil {
					fail(err)
					return
				}
			}
		}
	}()

	var readersWG sync.WaitGroup
	for range 4 {
		readersWG.Add(1)
		go func() {
			defer readersWG.Done()
			for j := range 200 {
				rs, err := s.ListRestoring()
				if err != nil {
					fail(err)
					return
				}
				for k := range rs {
					if rs[k].Status != RetentionStatusRestoring {
						fail(fmt.Errorf("ListRestoring returned status %q", rs[k].Status))
						return
					}
				}
				bt, err := s.ListByTenant("tenant-a")
				if err != nil {
					fail(err)
					return
				}
				for k := range bt {
					if bt[k].Tenant != "tenant-a" {
						fail(fmt.Errorf("ListByTenant returned tenant %q", bt[k].Tenant))
						return
					}
				}
				if j%50 == 0 {
					if err := s.ReIndex(); err != nil {
						fail(err)
						return
					}
				}
			}
		}()
	}

	readersWG.Wait() // readers run fixed loops
	close(stop)      // then stop the writer
	writerWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("concurrent retention access: %v", err)
	}
	assertIndexConsistent(t, s)
}

// TestBeginReaping_VsClaimForRestore_Concurrent races the two transitions out
// of Active on one row. Exactly one wins each round, and the row is never
// both reaping and restoring. ENG-376.
func TestBeginReaping_VsClaimForRestore_Concurrent(t *testing.T) {
	s := boundRetentionStoreForTest(t)
	destination := testLeaseUUID("race-destination")
	for range 200 {
		entry := seedBoundRetention(t, s, "race", nil) // back to active each round
		candidate := activeRetentionCandidateForTest(t, s, entry.OriginalLeaseUUID)

		var (
			wg       sync.WaitGroup
			reapOK   bool
			reapErr  error
			claimErr error
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, reapOK, reapErr = s.BeginReaping(candidate)
		}()
		go func() {
			defer wg.Done()
			_, claimErr = claimRestoringForTest(s, entry, destination)
		}()
		wg.Wait()

		require.NoError(t, reapErr)
		claimOK := claimErr == nil
		if !claimOK {
			require.ErrorIs(t, claimErr, ErrNotRestorable, "the claim loses only because the row is reaping")
		}
		assert.False(t, reapOK && claimOK, "the two transitions must never both succeed")
		assert.True(t, reapOK || claimOK, "exactly one transition must win each round")

		got, err := s.Get(entry.OriginalLeaseUUID)
		require.NoError(t, err)
		require.NotNil(t, got)
		if reapOK {
			assert.Equal(t, RetentionStatusReaping, got.Status)
		} else {
			assert.Equal(t, RetentionStatusRestoring, got.Status)
		}
	}
}

// TestPartition_RoundTripsThroughTransitions: every transition that rewrites
// a row keeps its stored partition.
func TestPartition_RoundTripsThroughTransitions(t *testing.T) {
	s := boundRetentionStoreForTest(t)
	partition := func(leaseUUID string) string {
		t.Helper()
		got, err := s.Get(leaseUUID)
		require.NoError(t, err)
		require.NotNil(t, got)
		return got.Partition
	}

	entry := seedBoundRetention(t, s, "partition", func(e *RetentionEntry) { e.Partition = "cust-a" })
	proof, err := claimRestoringForTest(s, entry, testLeaseUUID("partition-destination"))
	require.NoError(t, err)
	require.Equal(t, "cust-a", proof.Entry().Partition)
	require.Equal(t, "cust-a", partition(entry.OriginalLeaseUUID))
	_, err = s.RollbackRestoring(proof, entry.ResourceProfiles)
	require.NoError(t, err)
	require.Equal(t, "cust-a", partition(entry.OriginalLeaseUUID))
	_, ok, err := s.BeginReaping(activeRetentionCandidateForTest(t, s, entry.OriginalLeaseUUID))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "cust-a", partition(entry.OriginalLeaseUUID))

	expired := seedBoundRetention(t, s, "partition-expired", func(e *RetentionEntry) {
		e.Partition = "cust-b"
		expiredRetention(e)
	})
	_, ok, err = s.BeginExpiredReaping(activeRetentionCandidateForTest(t, s, expired.OriginalLeaseUUID), time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "cust-b", partition(expired.OriginalLeaseUUID))
}
