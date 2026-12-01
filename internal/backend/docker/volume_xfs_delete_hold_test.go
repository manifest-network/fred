package docker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/fstree"
)

// The settle function is total, and its default is the latch: only an error
// marked holdable at an allowlisted site becomes a hold, and never when its
// chain also carries an ambiguous outcome or a recovery-pending contradiction.
func TestClassifyXFSDeleteStageCleanupIsTotalWithLatchDefault(t *testing.T) {
	t.Parallel()

	stage := mustXFSTombstone(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	cause := errors.New("cause")
	for _, tc := range []struct {
		name   string
		err    error
		kind   deleteStageOutcomeKind
		reason volumeDeleteHoldReason
	}{
		{name: "nil completes", err: nil, kind: deleteStageCompleted},
		{name: "unknown error latches", err: errors.New("never seen before"), kind: deleteStageLatched},
		{name: "plain errno latches", err: fmt.Errorf("x: %w", unix.EIO), kind: deleteStageLatched},
		{name: "holdable holds", err: holdable(holdReasonUndeletable, cause), kind: deleteStageHeld,
			reason: holdReasonUndeletable},
		{name: "wrapped holdable holds", err: fmt.Errorf("outer: %w", holdable(holdReasonUsageNonzero, cause)),
			kind: deleteStageHeld, reason: holdReasonUsageNonzero},
		{name: "holdable over an ambiguous outcome latches",
			err:  holdable(holdReasonRootDetachFailed, backendidentity.ErrMutationOutcomeAmbiguous),
			kind: deleteStageLatched},
		{name: "holdable joined with an ambiguous re-read latches",
			err:  errors.Join(holdable(holdReasonStageRemovalFailed, cause), backendidentity.ErrMutationOutcomeAmbiguous),
			kind: deleteStageLatched},
		{name: "holdable over recovery pending latches",
			err:  holdable(holdReasonRemovalFailed, ErrVolumeMutationRecoveryPending),
			kind: deleteStageLatched},
		{name: "an error that merely says held latches", err: ErrVolumeDeleteHeld, kind: deleteStageLatched},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			outcome := classifyXFSDeleteStageCleanup(stage, nil, tc.err)
			assert.Equal(t, tc.kind, outcome.kind)
			result := outcome.result()
			switch tc.kind {
			case deleteStageCompleted:
				require.NoError(t, result)
			case deleteStageHeld:
				assert.Equal(t, tc.reason, outcome.reason)
				require.ErrorIs(t, result, ErrVolumeDeleteHeld)
				require.ErrorIs(t, result, cause, "a held error always wraps the original chain")
				require.NotErrorIs(t, result, ErrVolumeMutationRecoveryPending)
			case deleteStageLatched:
				require.ErrorIs(t, result, ErrVolumeMutationRecoveryPending)
				if tc.err != nil {
					require.ErrorIs(t, result, tc.err, "a latch preserves the original chain")
				}
			}
		})
	}
}

func TestResidualFootprintIsBuiltOnlyFromAParsedRow(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		out  string
		mb   int64
		ok   bool
	}{
		{"no dquot", "", 0, true},
		{"hard limit bounds the footprint", "#4242 7 0 20480 0\n", 20, true},
		{"usage above an absent limit", "#4242 3000 0 0 0\n", 3, true},
		{"partial MiB rounds up", "#4242 0 0 1025 0\n", 2, true},
		{"row without limit columns", "#4242 7\n", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			row, err := parseXfsReportRow(tc.out, xfsDeleteTestProjectID, xfsQuotaBlocks)
			require.NoError(t, err)
			footprint, ok := residualFootprintFromRow(row)
			assert.Equal(t, tc.ok, ok)
			assert.Equal(t, tc.ok, footprint.sized())
			if ok {
				assert.Equal(t, tc.mb, footprint.mb)
			}
		})
	}
	_, err := parseXfsReportRow("#4242 7 0 not-a-limit 0\n", xfsDeleteTestProjectID, xfsQuotaBlocks)
	require.ErrorContains(t, err, "hard limit", "a malformed limit must never be guessed")

	// The zero row that travels beside every read error is not a parsed
	// report: it must never read as an absent dquot (0 MiB).
	footprint, ok := residualFootprintFromRow(xfsProjectQuotaRow{})
	assert.False(t, ok)
	assert.False(t, footprint.sized())
	_, ok = residualHoldPhase(footprint)
	assert.False(t, ok, "there is no residual phase without a sized footprint")
	_, readErr := (&xfsVolumeManager{}).readProjectQuotaRow(t.Context(), xfsDeleteTestProjectID, xfsQuotaResource(0))
	require.Error(t, readErr, "a resource outside the closed set is refused")

	// An inode row is parsed from a report and carries limits, but it is
	// counted in inodes: it never sizes a footprint in blocks.
	inodeRow, err := parseXfsReportRow("#4242 10 0 2048 0\n", xfsDeleteTestProjectID, xfsQuotaInodes)
	require.NoError(t, err)
	require.True(t, inodeRow.found)
	footprint, ok = residualFootprintFromRow(inodeRow)
	assert.False(t, ok, "an inode row never sizes a residual footprint")
	assert.False(t, footprint.sized())
	_, err = parseXfsReportRow("#4242 10 0 2048 0\n", xfsDeleteTestProjectID, xfsQuotaResource(0))
	require.Error(t, err, "a row cannot be parsed for a resource outside the closed set")
}

func TestVolumeDeleteHoldBackoffDoublesToItsCap(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 30*time.Second, volumeDeleteHoldBackoff(1))
	assert.Equal(t, time.Minute, volumeDeleteHoldBackoff(2))
	assert.Equal(t, 2*time.Minute, volumeDeleteHoldBackoff(3))
	assert.Equal(t, 30*time.Minute, volumeDeleteHoldBackoff(7))
	assert.Equal(t, 30*time.Minute, volumeDeleteHoldBackoff(1000))
	for _, reason := range []volumeDeleteHoldReason{holdReasonRecovered, holdReasonDeadline, holdReasonStopped} {
		assert.True(t, reason.keepsProgressing(), "%s must stay due", reason)
	}
	for _, reason := range []volumeDeleteHoldReason{
		holdReasonRemovalFailed, holdReasonTreeChanged, holdReasonCrossDevice, holdReasonUndeletable,
		holdReasonCutRefused, holdReasonWriterActive, holdReasonRootDetachFailed, holdReasonUsageUnprovable,
		holdReasonUsageNonzero, holdReasonQuotaClearFailed, holdReasonStageRemovalFailed,
	} {
		assert.False(t, reason.keepsProgressing(), "%s must back off", reason)
		assert.NotEqual(t, "unknown", reason.String())
	}
}

func TestVolumeDeleteHoldSnapshotDueOrderRotates(t *testing.T) {
	t.Parallel()

	now := time.Now()
	name := func(i int) managedVolumeName {
		parsed, err := parseManagedVolumeName(canonicalVolumeName("550e8400-e29b-41d4-a716-446655440000", "app", i))
		require.NoError(t, err)
		return parsed
	}
	snapshot := volumeDeleteHoldSnapshot{holds: map[string]volumeDeleteHoldView{
		name(0).value(): {volume: name(0), lastAttempt: now.Add(-time.Minute), nextAttempt: now.Add(-time.Second)},
		name(1).value(): {volume: name(1), nextAttempt: now},
		name(2).value(): {volume: name(2), lastAttempt: now.Add(-time.Hour), nextAttempt: now.Add(-time.Second)},
		name(3).value(): {volume: name(3), lastAttempt: now.Add(-time.Hour), nextAttempt: now.Add(time.Minute)},
		name(4).value(): {volume: name(4), projectID: 44, phase: holdPhaseResidual, footprintMB: 7, residualSeq: 3,
			nextAttempt: now.Add(time.Hour)},
		name(5).value(): {volume: name(5), phase: holdPhaseUnsized, lastAttempt: now, nextAttempt: now},
		name(6).value(): {volume: name(6), phase: holdPhaseResidual, footprintMB: 5, residualSeq: 2,
			callerSettled: true, nextAttempt: now.Add(time.Hour)},
	}}
	due := snapshot.dueInOrder(now)
	var got []string
	for _, hold := range due {
		got = append(got, hold.volume.value())
	}
	assert.Equal(t, []string{name(5).value(), name(1).value(), name(2).value(), name(0).value()}, got,
		"an unsized hold leads, then never-attempted, then least recently attempted; not-yet-due holds wait")
	assert.Equal(t, map[string]int{
		volumeDeleteHoldPhaseRemoval: 4, volumeDeleteHoldPhaseUnsized: 1, volumeDeleteHoldPhaseResidual: 2,
	}, snapshot.phaseCounts())
	assert.Equal(t, heldDeletionAccount{residualMB: 12, unsized: 1,
		unacknowledged: []residualAccountingToken{{projectID: 44, seq: 3}}}, snapshot.admissionAccount(),
		"every residual footprint counts; only the unacknowledged one is named for acknowledgment")
	assert.True(t, snapshot.callerHeld(name(0).value()))
	assert.True(t, snapshot.callerHeld(name(5).value()), "an unsized hold keeps its caller pending")
	assert.True(t, snapshot.callerHeld(name(4).value()),
		"a residual hold no publication has counted yet keeps its caller pending")
	assert.False(t, snapshot.settledResidual(name(4).value()))
	assert.False(t, snapshot.callerHeld(name(6).value()))
	assert.True(t, snapshot.settledResidual(name(6).value()))
	assert.Equal(t, map[string]int{
		volumeDeleteHoldPhaseRemoval: 0, volumeDeleteHoldPhaseUnsized: 0, volumeDeleteHoldPhaseResidual: 0,
	}, volumeDeleteHoldSnapshot{}.phaseCounts(), "every phase is reported, so a gauge drops to zero")
}

func failingRemoval(err error) xfsRemoveTree {
	return func(context.Context, condemnedXFSVolume, fstree.Name) (fstree.RemoveReport, error) {
		return fstree.RemoveReport{}, err
	}
}

// acknowledgeResidualsForTest acknowledges every residual hold of mgr, as the
// Backend's admission publication does once it counted them.
func acknowledgeResidualsForTest(mgr volumeReader) {
	mgr.AcknowledgeResidualAccounting(mgr.VolumeDeleteHolds().admissionAccount().unacknowledged)
}

// Before the hold executor runs (during Start, under the deferral Start
// holds), a first-time Destroy commits its rename and is held at once,
// removing nothing, so Start never waits on a tree.
func TestXFSDestroyBeforeTheExecutorRunsIsHeldWithoutAnAttempt(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	t.Cleanup(mgr.DeferDeletesUntilExecutorRuns().End)
	const name = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	volumePath := filepath.Join(dataPath, name)
	require.NoError(t, os.Mkdir(volumePath, 0o700))
	require.NoError(t, writeProjectIDFile(volumePath, xfsDeleteTestProjectID))
	logPath := installLoggingXFSQuota(t)

	err := mgr.destroyWith(t.Context(), name, func(context.Context, condemnedXFSVolume, fstree.Name) (fstree.RemoveReport, error) {
		t.Fatal("Start must never remove inline")
		return fstree.RemoveReport{}, nil
	})
	require.NoError(t, err, "the rename commits the deletion; its cleanup is the executor's")
	hold, tombstone := tombstoneForTest(t, mgr, name)
	assert.Equal(t, holdReasonDeadline, hold.reason)
	assert.Zero(t, hold.attempts)
	assert.True(t, hold.phase == holdPhaseResidual, "a tombstone is counted without an attempt")
	assert.False(t, time.Now().Before(hold.nextAttempt), "a deferred deletion is due at once")
	assert.NoDirExists(t, volumePath, "the volume's name is free")
	assert.FileExists(t, filepath.Join(tombstone, projectIDFile), "nothing is removed")
	for _, command := range strings.Split(strings.TrimSpace(readQuotaLog(t, logPath)), "\n") {
		assert.Contains(t, command, "report -p", "only the read that sizes the tombstone runs")
	}
}

// A manager no Backend is starting (an offline tool, a test driving a manager
// directly) deletes inline. Built by the production constructor and never
// started, its first-time Destroy removes the volume, its tombstone and the
// project mapping in the same call, and leaves no hold for an executor it
// does not have.
func TestXFSStandaloneManagerDestroysInline(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	require.False(t, mgr.deletesDeferred(), "a manager is constructed with no deferral open")
	const name = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	volumePath := filepath.Join(dataPath, name)
	require.NoError(t, os.MkdirAll(filepath.Join(volumePath, writablePathSubdir, "nested"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(volumePath, writablePathSubdir, "nested", "data"), []byte("x"), 0o600))
	require.NoError(t, writeProjectIDFile(volumePath, xfsDeleteTestProjectID))
	installXFSQuotaFixture(t, "")
	completed := volumeDeleteOutcomesTotal.WithLabelValues(volumeDeleteOutcomeCompleted)
	before := testutil.ToFloat64(completed)

	require.NoError(t, mgr.Destroy(t.Context(), name))
	assert.NoDirExists(t, volumePath)
	left, err := os.ReadDir(dataPath)
	require.NoError(t, err)
	assert.Empty(t, left, "the tombstone is removed in the same call")
	assert.Empty(t, mgr.VolumeDeleteHolds().holds, "nothing is left for an executor")
	mgr.mu.Lock()
	_, mapped := mgr.volumeToID[name]
	_, reserved := mgr.activeIDs[xfsDeleteTestProjectID]
	mgr.mu.Unlock()
	assert.False(t, mapped, "the volume's project mapping is released")
	assert.False(t, reserved, "the project ID is released")
	assert.Equal(t, before+1, testutil.ToFloat64(completed), "the deletion ran inline and completed")
}

// Deletions are deferred exactly while a deferral is open. The zero value
// defers nothing; ending a deferral twice cannot end another one still open;
// once every deferral has ended, a first-time Destroy runs inline again.
func TestXFSDeleteDeferralLastsOnlyWhileOpen(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	installXFSQuotaFixture(t, "")
	volume := func(index int) string {
		t.Helper()
		name := canonicalVolumeName("550e8400-e29b-41d4-a716-446655440000", "app", index)
		volumePath := filepath.Join(dataPath, name)
		require.NoError(t, os.Mkdir(volumePath, 0o700))
		require.NoError(t, writeProjectIDFile(volumePath, xfsDeleteTestProjectID+uint32(index)))
		return name
	}
	requireDeferred := func(name string) {
		t.Helper()
		require.NoError(t, mgr.Destroy(t.Context(), name))
		hold, tombstone := tombstoneForTest(t, mgr, name)
		assert.Equal(t, holdReasonDeadline, hold.reason)
		assert.Zero(t, hold.attempts, "%s is handed to the executor without an attempt", name)
		assert.NoDirExists(t, filepath.Join(dataPath, name))
		assert.FileExists(t, filepath.Join(tombstone, projectIDFile), "%s: nothing is removed", name)
	}
	requireInline := func(name string) {
		t.Helper()
		require.NoError(t, mgr.Destroy(t.Context(), name))
		assert.NoDirExists(t, filepath.Join(dataPath, name))
		for _, hold := range mgr.VolumeDeleteHolds().holds {
			assert.NotEqual(t, name, hold.volume.value(), "%s is deleted in the same call", name)
		}
	}

	volumeDeleteDeferral{}.End()
	requireInline(volume(0))

	first := mgr.DeferDeletesUntilExecutorRuns()
	second := mgr.DeferDeletesUntilExecutorRuns()
	requireDeferred(volume(1))
	second.End()
	second.End()
	requireDeferred(volume(2))
	first.End()
	assert.False(t, mgr.deletesDeferred())
	requireInline(volume(3))
}

// A retry of a held tombstone reads its root's attributes and leaves a root
// that is already out of the volume's project alone.
func TestXFSRetryDoesNotDetachATombstoneRootTwice(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	attributes := newFixedXFSProjectAttributes(linuxFSXAttr{XFlags: linuxFSXFlagProjInherit})
	var detaches, reads int
	mgr.projectAttributes = xfsProjectAttributeFuncs{
		read: func(root *os.Root) (linuxFSXAttr, error) {
			reads++
			return attributes.ReadProjectAttributes(root)
		},
		set: attributes.SetProjectID,
		detachRoot: func(root *os.Root) error {
			detaches++
			return attributes.DetachTombstoneRoot(root)
		},
	}
	const name = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	volumePath := filepath.Join(dataPath, name)
	require.NoError(t, os.Mkdir(volumePath, 0o700))
	require.NoError(t, writeProjectIDFile(volumePath, xfsDeleteTestProjectID))
	installXFSQuotaFixture(t, "")
	require.NoError(t, mgr.destroyWith(t.Context(), name, failingRemoval(fmt.Errorf("x: %w", unix.EIO))))
	require.Equal(t, 1, detaches, "the first attempt detaches the tombstone's root once")
	hold, tombstone := tombstoneForTest(t, mgr, name)

	readsBefore := reads
	require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), hold.stage))
	assert.Equal(t, 1, detaches, "the retry must not detach a root that is already out of the project")
	assert.Greater(t, reads, readsBefore, "the retry still reads the attributes")
	assert.NoDirExists(t, tombstone)
}

// The pre-lock query answers held and gone only from state it can vouch for:
// the hold table, and an Lstat bound to the pinned data root.
func TestXFSPrecheckDestroy(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	absent, err := parseManagedVolumeName("fred-550e8400-e29b-41d4-a716-446655440000-app-5")
	require.NoError(t, err)

	verdict, err := mgr.PrecheckDestroy(absent)
	require.NoError(t, err)
	assert.Equal(t, destroyPrecheckNeedsLock, verdict, "an unpinned root cannot vouch for an absence")

	require.NoError(t, mgr.PinIdentityRoot())
	verdict, err = mgr.PrecheckDestroy(absent)
	require.NoError(t, err)
	assert.Equal(t, destroyPrecheckGone, verdict)

	mgr.mu.Lock()
	mgr.volumeToID[absent.value()] = 777
	mgr.activeIDs[777] = absent.value()
	mgr.mu.Unlock()
	verdict, err = mgr.PrecheckDestroy(absent)
	require.NoError(t, err)
	assert.Equal(t, destroyPrecheckNeedsLock, verdict, "a project mapping needs the locked Destroy")

	present, err := parseManagedVolumeName("fred-550e8400-e29b-41d4-a716-446655440000-app-6")
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(present.hostPath(dataPath), 0o700))
	verdict, err = mgr.PrecheckDestroy(present)
	require.NoError(t, err)
	assert.Equal(t, destroyPrecheckNeedsLock, verdict, "a present volume needs the locked Destroy")
}

// holdable never returns a nil cause, so a site can never return a nil error
// that reads as success.
func TestHoldableNeverReturnsNil(t *testing.T) {
	t.Parallel()

	cause := holdable(holdReasonDeadline, nil)
	require.NotNil(t, cause)
	require.Error(t, cause)
	assert.Contains(t, cause.Error(), "deadline")
}

// The deep-chain removal of a condemned volume works below the descriptor
// limit too, now through the manager's own Destroy.
func TestXFSDestroyRemovesAChainDeeperThanTheFDLimit(t *testing.T) {
	if os.Getenv(deepWritablePathChildEnv+"_XFS") == "1" {
		destroyDeepChainUnderLowFDLimit(t)
		return
	}
	executable, err := os.Executable()
	require.NoError(t, err)
	output, err := runChildTest(t, executable, "TestXFSDestroyRemovesAChainDeeperThanTheFDLimit",
		deepWritablePathChildEnv+"_XFS=1")
	require.NoError(t, err, "%s", output)
	require.Contains(t, output, "--- PASS: TestXFSDestroyRemovesAChainDeeperThanTheFDLimit (")
}

func destroyDeepChainUnderLowFDLimit(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	const name = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	volumePath := filepath.Join(dataPath, name)
	require.NoError(t, os.Mkdir(volumePath, 0o700))
	require.NoError(t, writeProjectIDFile(volumePath, xfsDeleteTestProjectID))
	buildDirectoryChain(t, volumePath, writablePathSubdir, 4096)
	installXFSQuotaFixture(t, "")

	var limit unix.Rlimit
	require.NoError(t, unix.Getrlimit(unix.RLIMIT_NOFILE, &limit))
	require.NoError(t, unix.Setrlimit(unix.RLIMIT_NOFILE, &unix.Rlimit{Cur: 128, Max: limit.Max}))
	t.Cleanup(func() { _ = unix.Setrlimit(unix.RLIMIT_NOFILE, &limit) })

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	require.NoError(t, mgr.Destroy(ctx, name))
	assert.NoDirExists(t, volumePath)
	assert.Empty(t, mgr.VolumeDeleteHolds().holds)
}

func runChildTest(t *testing.T, executable, test, env string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	command := exec.CommandContext(ctx, executable, "-test.run=^"+test+"$", "-test.v")
	command.Env = append(os.Environ(), env)
	output, err := command.CombinedOutput()
	return string(output), err
}
