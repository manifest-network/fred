package docker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A tombstone counts toward admission from its first record, but the readers
// that infer completion without a destroy of their own (proof listings, the
// lock-free precheck, the close-wait predicates) do not treat its volume as
// gone until an admission publication acknowledges it (#250 review, P1).
// Destroy's own answer is not gated: it reaches its caller only through
// afterVolumeDestroy, which publishes first.
func TestXFSUncountedTombstoneStaysVisibleToSettlementReaders(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	const projID = xfsDeleteTestProjectID
	name, err := parseManagedVolumeName(xfsStageTestVolume)
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(name.hostPath(dataPath), 0o700))
	require.NoError(t, writeProjectIDFile(name.hostPath(dataPath), projID))
	installXFSQuotaFixture(t, fmt.Sprintf(`case "$*" in
  *"report -p -b -n -N"*) printf '#%d 9 0 20480 0\n' ;;
  *"report -p -i -n -N"*) printf '#%d 1 0 0 0\n' ;;
esac`, projID, projID))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	// A pinned data root lets the lock-free precheck vouch for an absence.
	require.NoError(t, mgr.PinIdentityRoot())

	require.NoError(t, mgr.Destroy(ctx, name.value()), "Destroy's own answer reaches its caller through a publication")
	hold, _ := tombstoneForTest(t, mgr, name.value())
	require.False(t, hold.callerSettled)
	require.NotZero(t, hold.residualSeq)

	listed, err := mgr.ListForProof(t.Context())
	require.NoError(t, err)
	assert.Contains(t, listed, name.value(), "no reader may infer completion from an uncounted tombstone's volume being absent")
	verdict, precheckErr := mgr.PrecheckDestroy(name)
	require.NoError(t, precheckErr)
	assert.Equal(t, destroyPrecheckUncounted, verdict,
		"a lock-free answer is not followed by a publication of its own, and the name is not a volume")
	require.NoError(t, mgr.AttestManagedVolume(t.Context(), name), "a listed name must attest")
	snapshot := mgr.VolumeDeleteHolds()
	account := snapshot.admissionAccount()
	assert.Equal(t, int64(20), account.residualMB, "the footprint counts from the tombstone's first record")
	require.Equal(t, []residualAccountingToken{{projectID: hold.projectID, seq: hold.residualSeq}}, account.unacknowledged)

	assert.Empty(t, mgr.AcknowledgeResidualAccounting(
		[]residualAccountingToken{{projectID: hold.projectID, seq: hold.residualSeq + 1}}))
	assert.False(t, heldForTest(t, mgr, name.value()).callerSettled, "a token for another entry acknowledges nothing")
	assert.Equal(t, []managedVolumeName{name}, mgr.AcknowledgeResidualAccounting(account.unacknowledged))
	assert.True(t, heldForTest(t, mgr, name.value()).callerSettled)
	assert.Empty(t, mgr.AcknowledgeResidualAccounting(account.unacknowledged),
		"a hold is acknowledged once; only the first acknowledgment releases its caller")

	listed, err = mgr.ListForProof(t.Context())
	require.NoError(t, err)
	assert.NotContains(t, listed, name.value(), "a counted tombstone's volume is settled")
	verdict, precheckErr = mgr.PrecheckDestroy(name)
	require.NoError(t, precheckErr)
	assert.Equal(t, destroyPrecheckGone, verdict, "the name is gone and its tombstone is counted")
	snapshot = mgr.VolumeDeleteHolds()
	assert.Empty(t, snapshot.admissionAccount().unacknowledged)
	assert.Equal(t, int64(20), snapshot.admissionAccount().residualMB, "a settled tombstone stays counted")
	require.NoError(t, mgr.Destroy(ctx, name.value()))
	assert.True(t, heldForTest(t, mgr, name.value()).callerSettled, "a tombstone that stays stays acknowledged")
}

// recordHoldLocked numbers every new hold and starts it unacknowledged. A
// later attempt on the same hold keeps its number and its acknowledgment. An
// acknowledgment names one hold by its project ID and its number: once that
// hold has ended, its token acknowledges nothing, even when another deletion
// is then held under the same project ID.
func TestRecordHoldLockedNumbersEveryHoldAndAnAcknowledgmentNamesOne(t *testing.T) {
	mgr := newXfsManagerForTest(t.TempDir())
	tombstone := mustXFSTombstone(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	token := func() residualAccountingToken {
		t.Helper()
		hold := heldForTest(t, mgr, tombstone.volumeID.value())
		return residualAccountingToken{projectID: hold.projectID, seq: hold.residualSeq}
	}

	mgr.recordXFSTombstoneOutcome(tombstone, xfsDeleteAttempt{}, holdable(holdReasonDeadline, errors.New("deferred")), false)
	first := token()
	require.NotZero(t, first.seq)
	require.False(t, heldForTest(t, mgr, tombstone.volumeID.value()).callerSettled, "a new hold starts unacknowledged")
	require.Len(t, mgr.AcknowledgeResidualAccounting([]residualAccountingToken{first}), 1)
	require.True(t, heldForTest(t, mgr, tombstone.volumeID.value()).callerSettled)

	// A retry that leaves the tombstone held is the same hold.
	mgr.recordXFSTombstoneOutcome(tombstone, xfsDeleteAttempt{}, holdable(holdReasonUsageNonzero, errors.New("still used")), true)
	assert.Equal(t, first, token(), "a later attempt keeps the hold's number")
	assert.True(t, heldForTest(t, mgr, tombstone.volumeID.value()).callerSettled, "and its acknowledgment")

	// The deletion finishes, and another one is then held under its project ID.
	mgr.recordXFSTombstoneOutcome(tombstone, xfsDeleteAttempt{}, nil, true)
	require.Empty(t, mgr.VolumeDeleteHolds().holds)
	other := mustXFSTombstone(t, xfsDeleteTestProjectID, "fred-550e8400-e29b-41d4-a716-446655440000-app-1")
	mgr.recordXFSTombstoneOutcome(other, xfsDeleteAttempt{}, holdable(holdReasonDeadline, errors.New("deferred")), false)
	later := heldForTest(t, mgr, other.volumeID.value())
	assert.Greater(t, later.residualSeq, first.seq, "a new hold gets a fresh number")
	assert.False(t, later.callerSettled, "and starts unacknowledged")

	assert.Empty(t, mgr.AcknowledgeResidualAccounting([]residualAccountingToken{first}),
		"a token counted for the ended hold acknowledges nothing, although the project ID is the same")
	assert.False(t, heldForTest(t, mgr, other.volumeID.value()).callerSettled)
	require.Len(t, mgr.AcknowledgeResidualAccounting(
		[]residualAccountingToken{{projectID: later.projectID, seq: later.residualSeq}}), 1)
	assert.True(t, heldForTest(t, mgr, other.volumeID.value()).callerSettled)
}

// The publication acknowledges exactly the holds its own snapshot counted,
// only once the pool accepted that total; a failed publication acknowledges
// nothing (#250 review).
func TestPublicationAcknowledgesOnlyWhatItCounted(t *testing.T) {
	const (
		leaseA = "550e8400-e29b-41d4-a716-446655440331"
		leaseB = "550e8400-e29b-41d4-a716-446655440332"
	)
	nameA := canonicalVolumeName(leaseA, "app", 0)
	nameB := canonicalVolumeName(leaseB, "app", 0)
	const footprintMB = 32
	b := newBackendForTest(&mockDockerClient{}, nil)
	attachRetentionStore(t, b)
	var acknowledged [][]residualAccountingToken
	b.volumes = &mockVolumeManager{
		VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot {
			if b.pool.Stats().RetainedDiskMB >= footprintMB {
				// B was held after the publication's snapshot: the
				// published total does not count it.
				return uncountedTombstones(footprintMB, nameA, nameB)
			}
			return uncountedTombstones(footprintMB, nameA)
		},
		AcknowledgeResidualAccountingFn: func(tokens []residualAccountingToken) []managedVolumeName {
			acknowledged = append(acknowledged, tokens)
			var names []managedVolumeName
			for _, token := range tokens {
				for _, hold := range uncountedTombstones(footprintMB, nameA, nameB).holds {
					if hold.projectID == token.projectID {
						names = append(names, hold.volume)
					}
				}
			}
			return names
		},
	}

	b.retentionAccountingMu.Lock()
	b.retentionStoreDiskMB, b.retentionStoreDiskKnown = 0, true
	require.Error(t, b.publishRetainedDiskLocked(math.MaxInt64), "an overflowing total is never published")
	b.retentionAccountingMu.Unlock()
	assert.Empty(t, acknowledged, "a failed publication acknowledges nothing")

	// The snapshot includes B as soon as the pool holds the new total.
	require.Zero(t, b.pool.Stats().RetainedDiskMB)
	require.NoError(t, b.refreshHeldResidualAccounting())
	require.Equal(t, int64(footprintMB), b.pool.Stats().RetainedDiskMB)
	require.Len(t, acknowledged, 1)
	assert.Equal(t, []residualAccountingToken{{projectID: 1, seq: 1}}, acknowledged[0],
		"only the hold the published total counted is acknowledged")
}

// Before the first full refresh the store-derived part of the projection is
// not known, so the publication that follows a destroy publishes nothing and
// acknowledges nothing. The first full refresh is the publication that counts
// the tombstones held until then, and acknowledges them. From then on the
// publication after a destroy keeps the term current: a tombstone that is
// gone leaves the pool at once.
func TestFirstRefreshCountsAndAcknowledgesTheTombstonesHeldBeforeIt(t *testing.T) {
	const boundMB = 16
	name := canonicalVolumeName("550e8400-e29b-41d4-a716-446655440341", "app", 0)
	b := newBackendForTest(&mockDockerClient{}, nil)
	attachRetentionStore(t, b)
	var held atomic.Bool
	held.Store(true)
	var acknowledged [][]residualAccountingToken
	b.volumes = &mockVolumeManager{
		VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot {
			if !held.Load() {
				return volumeDeleteHoldSnapshot{}
			}
			return uncountedTombstones(boundMB, name)
		},
		AcknowledgeResidualAccountingFn: func(tokens []residualAccountingToken) []managedVolumeName {
			if len(tokens) != 0 {
				acknowledged = append(acknowledged, tokens)
			}
			return nil
		},
	}
	b.retentionAccountingMu.Lock()
	b.retentionStoreDiskKnown = false // no full refresh yet
	b.retentionAccountingMu.Unlock()

	require.NoError(t, b.afterVolumeDestroy(nil))
	assert.Zero(t, b.pool.Stats().RetainedDiskMB, "nothing is published before the first full refresh")
	assert.Empty(t, acknowledged, "and so nothing is acknowledged")

	require.NoError(t, b.refreshRetentionAccountingChecked())
	assert.Equal(t, int64(boundMB), b.pool.Stats().RetainedDiskMB, "the first full refresh counts the tombstone")
	require.Len(t, acknowledged, 1, "and acknowledges it")
	assert.Equal(t, []residualAccountingToken{{projectID: 1, seq: 1}}, acknowledged[0])

	held.Store(false)
	failed := errors.New("the destroy's own failure")
	require.ErrorIs(t, b.afterVolumeDestroy(failed), failed, "the destroy's own answer passes through")
	assert.Zero(t, b.pool.Stats().RetainedDiskMB, "a tombstone that is gone leaves the pool with the next destroy")
}

// A close whose own inline delete ends residual completes in that same pass.
// Destroy answers nil inside the close's Guard Step, as the manager contract
// says, and afterVolumeDestroy publishes and acknowledges the footprint before
// the close's own proof listing is read, so the close is attested destroyed
// rather than left pending (#250 fix review).
func TestCloseWhoseOwnDeleteEndsResidualCompletesInOnePass(t *testing.T) {
	dir := t.TempDir()
	b, stores := openCloseRecoveryBackend(t, dir, &mockDockerClient{}, &mockVolumeManager{})
	seedCloseDeprovisionLease(t, b, stores)
	name := canonicalVolumeName(closeDeprovisionLeaseUUID, "app", 0)
	const footprintMB = 48
	const (
		live = iota
		residualUncounted
		residualCounted
	)
	var state atomic.Int32
	var retainedAtAcknowledgment atomic.Int64
	b.volumes = &mockVolumeManager{
		ListFn: func() ([]string, error) {
			if state.Load() == residualCounted {
				return nil, nil
			}
			return []string{name}, nil
		},
		VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot {
			switch state.Load() {
			case live:
				return volumeDeleteHoldSnapshot{}
			case residualUncounted:
				return uncountedTombstones(footprintMB, name)
			default:
				return countedTombstones(footprintMB, name)
			}
		},
		PrecheckDestroyFn: func(managedVolumeName) (destroyPrecheckVerdict, error) {
			switch state.Load() {
			case live:
				return destroyPrecheckNeedsLock, nil
			case residualUncounted:
				return destroyPrecheckUncounted, nil
			default:
				return destroyPrecheckGone, nil
			}
		},
		DestroyFn: func(context.Context, string) error {
			state.CompareAndSwap(live, residualUncounted) // removed; only the project remains
			return nil
		},
		AcknowledgeResidualAccountingFn: func(tokens []residualAccountingToken) []managedVolumeName {
			if len(tokens) == 1 && state.CompareAndSwap(residualUncounted, residualCounted) {
				retainedAtAcknowledgment.Store(b.pool.Stats().RetainedDiskMB)
				parsed, err := parseManagedVolumeName(name)
				require.NoError(t, err)
				return []managedVolumeName{parsed}
			}
			return nil
		},
	}
	installTestStorageMutationAdapters(b)
	require.NoError(t, b.refreshRetentionAccountingChecked())
	base := b.pool.Stats().RetainedDiskMB

	require.NoError(t, b.doDeprovisionForTest(t, t.Context(), closeDeprovisionLeaseUUID),
		"the close is attested destroyed in one pass")
	_, found, err := stores.callbacks.GetCloseIntent(closeDeprovisionLeaseUUID)
	require.NoError(t, err)
	assert.False(t, found)
	assert.Equal(t, int32(residualCounted), state.Load())
	assert.Equal(t, base+footprintMB, retainedAtAcknowledgment.Load(),
		"acknowledged only once the published total counted the footprint")
	assert.Equal(t, base+footprintMB, b.pool.Stats().RetainedDiskMB)
	closeCloseRecoveryBackend(t, b, stores)
}
