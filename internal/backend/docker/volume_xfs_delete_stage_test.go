package docker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/fstree"
)

const xfsDeleteTestProjectID = uint32(4242)

func mustXFSDeleteStage(t *testing.T, projectID uint32, volume string) xfsDeleteStageName {
	t.Helper()
	managed, err := parseManagedVolumeName(volume)
	require.NoError(t, err)
	stage, err := newXFSDeleteStageName(projectID, managed)
	require.NoError(t, err)
	return stage
}

func installXFSQuotaFixture(t *testing.T, body string) string {
	t.Helper()
	binDir := t.TempDir()
	logPath := filepath.Join(t.TempDir(), "xfs-quota.log")
	toolPath := filepath.Join(binDir, "xfs_quota")
	script := "#!/bin/sh\n" +
		"printf '%s\\n' \"$*\" >> \"$FRED_TEST_XFS_LOG\"\n" + body + "\n"
	require.NoError(t, os.WriteFile(toolPath, []byte(script), 0o700))
	t.Setenv("PATH", binDir)
	t.Setenv("FRED_TEST_XFS_LOG", logPath)
	return logPath
}

func prepareDeleteStageForTest(
	t *testing.T,
	mgr *xfsVolumeManager,
	stage xfsDeleteStageName,
) {
	t.Helper()
	require.NoError(t, os.Mkdir(stage.hostPath(mgr.dataPath), 0o700))
	mgr.activeIDs[stage.projID] = stage.volumeID.value()
	mgr.volumeToID[stage.volumeID.value()] = stage.projID
	require.NoError(t, mgr.rememberDurableDeleteStage(stage))
}

func TestValidateXFSDefaultProject(t *testing.T) {
	t.Parallel()
	assert.Equal(t, uintptr(28), unsafe.Sizeof(linuxFSXAttr{}),
		"FS_IOC_FSGETXATTR encodes the stable Linux UAPI structure size")

	tests := []struct {
		name    string
		attr    linuxFSXAttr
		wantErr bool
	}{
		{
			name: "default project with inheritance",
			attr: linuxFSXAttr{XFlags: linuxFSXFlagProjInherit},
		},
		{name: "missing inheritance", wantErr: true},
		{name: "non-default project", attr: linuxFSXAttr{ProjectID: 42}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := validateXFSDefaultProject(tc.attr)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestWaitForZeroProjectQuotaUsageTriggersAndPollsExactID(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	readyPath := filepath.Join(t.TempDir(), "inodegc-ready")
	t.Setenv("FRED_TEST_XFS_READY", readyPath)
	logPath := installXFSQuotaFixture(t, fmt.Sprintf(`case "$*" in
  *"%s"*) ;;
  *"report -p -b -n -N -L %d -U %d"*)
    if [ -e "$FRED_TEST_XFS_READY" ]; then
      printf '#%d 0 0 0 0\n'
    else
      printf '#%d 7 0 0 0\n'
    fi
    ;;
  *"report -p -i -n -N -L %d -U %d"*)
    if [ -e "$FRED_TEST_XFS_READY" ]; then
      printf '#%d 0 0 0 0\n'
    else
      printf '#%d 1 0 0 0\n'
      printf ready > "$FRED_TEST_XFS_READY"
    fi
    ;;
esac`,
		xfsInodeGCTriggerCmd(),
		xfsDeleteTestProjectID, xfsDeleteTestProjectID,
		xfsDeleteTestProjectID, xfsDeleteTestProjectID,
		xfsDeleteTestProjectID, xfsDeleteTestProjectID,
		xfsDeleteTestProjectID, xfsDeleteTestProjectID,
	))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	usage, err := mgr.waitForZeroProjectQuotaUsage(ctx, xfsDeleteTestProjectID)
	require.NoError(t, err)
	assert.True(t, usage.complete)
	assert.Zero(t, usage.blocks)
	assert.Zero(t, usage.inodes)
	commands, err := os.ReadFile(logPath)
	require.NoError(t, err)
	commandText := string(commands)
	assert.Equal(t, 1, strings.Count(commandText, xfsInodeGCTriggerCmd()),
		"cleanup must trigger pending inode inactivation once before polling the exact retiring ID")
	triggerAt := strings.Index(commandText, xfsInodeGCTriggerCmd())
	blockProofAt := strings.Index(commandText, xfsProjectReportCmd("b", xfsDeleteTestProjectID))
	require.GreaterOrEqual(t, triggerAt, 0)
	assert.Greater(t, blockProofAt, triggerAt)
}

func TestReadProjectQuotaUsageAcceptsExactRowWithSuccessfulDiagnosticStderr(t *testing.T) {
	mgr := newXfsManagerForTest(t.TempDir())
	installXFSQuotaFixture(t, fmt.Sprintf(`case "$*" in
  *"%s"*)
    printf '#%d 0 0 0 0\n'
    printf 'cannot setup path\n' >&2
    ;;
esac`, xfsProjectReportCmd("b", xfsDeleteTestProjectID), xfsDeleteTestProjectID))

	used, err := mgr.readProjectQuotaUsage(t.Context(), xfsDeleteTestProjectID, xfsQuotaBlocks)
	require.NoError(t, err)
	assert.Zero(t, used)
}

func TestReadProjectQuotaUsageRejectsDiagnosticWhenProjectRowIsAbsent(t *testing.T) {
	mgr := newXfsManagerForTest(t.TempDir())
	installXFSQuotaFixture(t, fmt.Sprintf(`case "$*" in
  *"%s"*)
    printf 'cannot setup path\n' >&2
    ;;
esac`, xfsProjectReportCmd("b", xfsDeleteTestProjectID)))

	_, err := mgr.readProjectQuotaUsage(t.Context(), xfsDeleteTestProjectID, xfsQuotaBlocks)
	require.ErrorContains(t, err, "cannot prove")
}

func TestReadProjectQuotaUsageReportsNonzeroExitStderrSeparately(t *testing.T) {
	mgr := newXfsManagerForTest(t.TempDir())
	installXFSQuotaFixture(t, fmt.Sprintf(`case "$*" in
  *"%s"*)
    printf 'quota device unavailable\n' >&2
    exit 23
    ;;
esac`, xfsProjectReportCmd("b", xfsDeleteTestProjectID)))

	_, err := mgr.readProjectQuotaUsage(t.Context(), xfsDeleteTestProjectID, xfsQuotaBlocks)
	require.ErrorContains(t, err, "stderr: quota device unavailable")
}

func TestParseXFSDeleteStageNameRequiresCanonicalTypedAuthority(t *testing.T) {
	t.Parallel()

	valid := xfsDeleteStagePrefix + "42-" + xfsStageTestVolume
	stage, err := parseXFSDeleteStageName(valid)
	require.NoError(t, err)
	assert.Equal(t, valid, stage.value())
	assert.Equal(t, uint32(42), stage.projID)
	assert.Equal(t, xfsStageTestVolume, stage.volumeID.value())

	for _, value := range []string{
		"fred-xfs-delete-42-" + xfsStageTestVolume,
		xfsDeleteStagePrefix + "0-" + xfsStageTestVolume,
		xfsDeleteStagePrefix + "00-" + xfsStageTestVolume,
		xfsDeleteStagePrefix + "+42-" + xfsStageTestVolume,
		xfsDeleteStagePrefix + "4294967296-" + xfsStageTestVolume,
		xfsDeleteStagePrefix + "42-fred-not-a-uuid-app-0",
		xfsDeleteStagePrefix + "42-../" + xfsStageTestVolume,
	} {
		value := value
		t.Run(value, func(t *testing.T) {
			t.Parallel()
			_, err := parseXFSDeleteStageName(value)
			require.Error(t, err)
		})
	}
}

func TestXFSPrepareDeleteStageRollbackClassifiesDurability(t *testing.T) {
	syncFailure := errors.New("injected first parent sync failure")
	rollbackFailure := errors.New("injected rollback failure")
	for _, tc := range []struct {
		name            string
		removeFails     bool
		secondSyncFails bool
		wantAmbiguous   bool
		wantStage       bool
	}{
		{name: "durable rollback is ordinary"},
		{name: "remove failure is ambiguous", removeFails: true, wantAmbiguous: true, wantStage: true},
		{name: "rollback sync failure is ambiguous", secondSyncFails: true, wantAmbiguous: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			mgr := newXfsManagerForTest(dataPath)
			stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
			installXFSQuotaFixture(t, "")
			root, parent, err := openXFSRootCapabilities(dataPath)
			require.NoError(t, err)
			t.Cleanup(func() { _ = root.Close(); _ = parent.Close() })
			syncCalls := 0
			syncParent := func() error {
				syncCalls++
				if syncCalls == 1 {
					return syncFailure
				}
				if tc.secondSyncFails {
					return rollbackFailure
				}
				return nil
			}
			removeStage := root.Remove
			if tc.removeFails {
				removeStage = func(string) error { return rollbackFailure }
			}

			err = mgr.prepareXFSDeleteStageWith(
				root, stage, syncParent, removeStage,
			)
			require.ErrorIs(t, err, syncFailure)
			assert.Equal(t, tc.wantAmbiguous, errors.Is(err, backendidentity.ErrMutationOutcomeAmbiguous))
			if tc.wantStage {
				assert.DirExists(t, stage.hostPath(dataPath))
			} else {
				assert.NoDirExists(t, stage.hostPath(dataPath))
			}
			assert.Empty(t, mgr.durableDeleteStages)
		})
	}
}

// A tombstone's name carries the project its deletion retires, the bound that
// admission counts for it, and the volume it was. It reads back to the same
// three, and never as a 0.14 delete stage, whose name has no bound.
func TestXFSTombstoneNameCarriesItsProjectItsBoundAndItsVolume(t *testing.T) {
	volume, err := parseManagedVolumeName(xfsStageTestVolume)
	require.NoError(t, err)

	tombstone, err := newXFSTombstoneName(42, 64, volume)
	require.NoError(t, err)
	assert.Equal(t, ".fred-xfs-delete-42-64m-"+xfsStageTestVolume, tombstone.value())
	assert.True(t, tombstone.tombstone)
	assert.Equal(t, uint32(42), tombstone.projID)
	assert.Equal(t, int64(64), tombstone.boundMB)
	assert.Equal(t, volume, tombstone.volumeID)
	parsed, err := parseXFSDeleteStageName(tombstone.value())
	require.NoError(t, err)
	assert.Equal(t, tombstone, parsed)

	stage, err := newXFSDeleteStageName(42, volume)
	require.NoError(t, err)
	assert.False(t, stage.tombstone, "a name without a bound is a 0.14 delete stage")
	assert.Zero(t, stage.boundMB)
	assert.NotEqual(t, tombstone, stage)

	unlimited, err := newXFSTombstoneName(42, 0, volume)
	require.NoError(t, err, "a project with no usage and no limit has a bound of zero")
	assert.True(t, unlimited.tombstone)

	retained, err := parseManagedVolumeName(retainedName(xfsStageTestVolume))
	require.NoError(t, err)
	ofRetained, err := newXFSTombstoneName(42, 64, retained)
	require.NoError(t, err)
	assert.Equal(t, retained, ofRetained.volumeID)

	_, err = newXFSTombstoneName(0, 64, volume)
	require.Error(t, err, "project 0 is the default project")
	_, err = newXFSTombstoneName(42, -1, volume)
	require.Error(t, err)

	for _, bound := range []string{
		"064m",                  // not canonical
		"64",                    // no unit
		"64mb",                  // another unit
		"64M",                   // another unit
		"m",                     // no number
		"-1m",                   // negative
		"99999999999999999999m", // does not fit
		"6.4m",                  // not an integer
	} {
		name := ".fred-xfs-delete-42-" + bound + "-" + xfsStageTestVolume
		_, err := parseXFSDeleteStageName(name)
		require.Error(t, err, name)
	}
	_, err = parseXFSDeleteStageName(".fred-xfs-delete-42-64m")
	require.Error(t, err, "a bound without a volume")
	_, err = parseXFSDeleteStageName(".fred-xfs-delete-42-64m-not-a-volume")
	require.Error(t, err)
}

// The longest name a tombstone can have must fit one file name: a volume
// whose tombstone could not be named could never be deleted.
func TestXFSTombstoneNameOfTheLongestVolumeNameFitsAFileName(t *testing.T) {
	longest := retainedName(canonicalVolumeName(
		"550e8400-e29b-41d4-a716-446655440000", strings.Repeat("s", 63), 0))
	volume, err := parseManagedVolumeName(longest)
	require.NoError(t, err)
	tombstone, err := newXFSTombstoneName(math.MaxUint32, math.MaxInt64, volume)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(tombstone.value()), 255-64,
		"the name must fit, with room for an instance index of any length the parser accepts")
}

// The pending deletions are keyed by the project ID each one retires. A
// second deletion on that ID, for another volume, must not replace the first:
// the first would lose its record while its stage is still on disk.
func TestXFSRememberDeleteStageRefusesAnotherDeletionOnItsProjectID(t *testing.T) {
	const other = "fred-550e8400-e29b-41d4-a716-446655440099-app-0"
	first := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	second := mustXFSDeleteStage(t, xfsDeleteTestProjectID, other)

	mgr := newXfsManagerForTest(t.TempDir())
	require.NoError(t, mgr.rememberDurableDeleteStage(first))
	require.NoError(t, mgr.rememberDurableDeleteStage(first), "the same deletion may be recorded again")
	require.ErrorContains(t, mgr.rememberDurableDeleteStage(second), "already has durable delete-stage")
	assert.Equal(t, map[uint32]xfsDeleteStageName{xfsDeleteTestProjectID: first}, mgr.durableDeleteStages)

	recovered := newXfsManagerForTest(t.TempDir())
	recovered.recoveredDeleteStages = map[uint32]recoveredXFSDeleteStage{xfsDeleteTestProjectID: {stage: first}}
	require.ErrorContains(t, recovered.rememberDurableDeleteStage(second), "already has recovered delete-stage")
	assert.Empty(t, recovered.durableDeleteStages)
}

// A volume name has at most one hold. A hold recorded for a name under a new
// stage replaces the one that name had under another, whatever project that
// one retired.
func TestXFSRecordedHoldReplacesTheOneItsNameHadUnderAnotherStage(t *testing.T) {
	stale := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	current := mustXFSDeleteStage(t, xfsDeleteTestProjectID+1, xfsStageTestVolume)
	mgr := newXfsManagerForTest(t.TempDir())
	held := holdable(holdReasonUndeletable, errors.New("an entry cannot be removed"))

	mgr.recordXFSDeleteStageOutcome(stale, xfsDeleteAttempt{}, held, true)
	require.Contains(t, mgr.deleteHolds, stale.projID)
	mgr.recordXFSDeleteStageOutcome(current, xfsDeleteAttempt{}, held, true)

	require.Len(t, mgr.deleteHolds, 1)
	assert.Equal(t, current, mgr.deleteHolds[current.projID].stage)
	assert.Equal(t, current.value(), heldForTest(t, mgr, xfsStageTestVolume).stage)
}

func TestXFSPrepareDeleteStageRememberConflictIsAmbiguous(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	conflicting := mustXFSDeleteStage(t, xfsDeleteTestProjectID+1, xfsStageTestVolume)
	mgr.durableDeleteStages = map[uint32]xfsDeleteStageName{conflicting.projID: conflicting}
	installXFSQuotaFixture(t, "")
	root, parent, err := openXFSRootCapabilities(dataPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close(); _ = parent.Close() })

	err = mgr.prepareXFSDeleteStage(root, parent, stage)
	require.ErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	require.ErrorIs(t, err, backendidentity.ErrMutationOutcomeAmbiguous)
	assert.DirExists(t, stage.hostPath(dataPath), "the parent-durable exact evidence must not be guessed away")
}

func TestXFSPrepareDeleteStageRejectsUntrackedExistingAuthorityAsRecoveryPending(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	require.NoError(t, os.Mkdir(stage.hostPath(dataPath), 0o700))
	installXFSQuotaFixture(t, "")
	root, parent, err := openXFSRootCapabilities(dataPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close(); _ = parent.Close() })

	err = mgr.prepareXFSDeleteStage(root, parent, stage)
	require.ErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	assert.DirExists(t, stage.hostPath(dataPath),
		"an untracked typed name must be consumed only by a fresh strict startup scan")
}

func TestXFSPrepareDeleteStageResetsAndAttestsDefaultProjectBeforePublication(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	logPath := installXFSQuotaFixture(t, "")
	var resets int
	mgr.projectAttributes = xfsProjectAttributeFuncs{
		read: func(*os.Root) (linuxFSXAttr, error) {
			require.Equal(t, 1, resets, "the project-0 reset must precede attestation")
			return linuxFSXAttr{XFlags: linuxFSXFlagProjInherit}, nil
		},
		set: func(root *os.Root, projectID uint32) error {
			resets++
			require.Zero(t, projectID)
			entries, err := readXFSRootEntries(root)
			require.NoError(t, err)
			require.Empty(t, entries)
			require.Empty(t, mgr.durableDeleteStages, "normalization must precede durable publication")
			return nil
		},
	}
	root, parent, err := openXFSRootCapabilities(dataPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close(); _ = parent.Close() })

	require.NoError(t, mgr.prepareXFSDeleteStage(root, parent, stage))
	assert.Equal(t, 1, resets)
	assert.NoFileExists(t, logPath, "project normalization uses only the pinned inode")
	assert.DirExists(t, stage.hostPath(dataPath))
	assert.Equal(t, stage, mgr.durableDeleteStages[stage.projID])
}

func TestXFSPrepareDeleteStageRollsBackFailedDefaultProjectReset(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	mgr.projectAttributes = fixedXFSProjectAttributeReader{setErr: errors.New("injected FSSETXATTR failure")}
	root, parent, err := openXFSRootCapabilities(dataPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close(); _ = parent.Close() })

	err = mgr.prepareXFSDeleteStage(root, parent, stage)
	require.ErrorContains(t, err, "reset xfs delete-stage")
	assert.NoDirExists(t, stage.hostPath(dataPath), "failed reset must durably roll back the unpublished sibling")
	assert.Empty(t, mgr.durableDeleteStages)
}

func TestXFSPrepareDeleteStageRollsBackFailedProjectAttributeAttestation(t *testing.T) {
	readFailure := errors.New("injected project-attribute read failure")
	for _, tc := range []struct {
		name   string
		reader fixedXFSProjectAttributeReader
		want   string
	}{
		{
			name:   "read failure",
			reader: fixedXFSProjectAttributeReader{err: readFailure},
			want:   readFailure.Error(),
		},
		{
			name: "attribute mismatch",
			reader: fixedXFSProjectAttributeReader{attr: linuxFSXAttr{
				ProjectID: xfsDeleteTestProjectID,
				XFlags:    linuxFSXFlagProjInherit,
				Padding:   [8]byte{},
			}},
			want: "remains assigned to project",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			mgr := newXfsManagerForTest(dataPath)
			mgr.projectAttributes = tc.reader
			stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
			installXFSQuotaFixture(t, "")
			root, parent, err := openXFSRootCapabilities(dataPath)
			require.NoError(t, err)
			t.Cleanup(func() { _ = root.Close(); _ = parent.Close() })

			err = mgr.prepareXFSDeleteStage(root, parent, stage)
			require.ErrorContains(t, err, tc.want)
			assert.NoDirExists(t, stage.hostPath(dataPath),
				"failed kernel attestation must durably roll back the unpublished sibling")
			assert.Empty(t, mgr.durableDeleteStages)
		})
	}
}

func TestXFSDestroyMarkerFirstPartialDeleteRecoversAfterRestart(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	volumePath := stage.volumeID.hostPath(dataPath)
	require.NoError(t, os.Mkdir(volumePath, 0o700))
	require.NoError(t, writeProjectIDFile(volumePath, stage.projID))
	survivor := filepath.Join(volumePath, "tenant-data")
	require.NoError(t, os.WriteFile(survivor, []byte("keep until retry"), 0o600))
	injected := errors.New("injected recursive removal failure")
	installXFSQuotaFixture(t, "")

	err := mgr.destroyWith(t.Context(), stage.volumeID.value(), func(
		ctx context.Context, volume condemnedXFSVolume, name fstree.Name,
	) (fstree.RemoveReport, error) {
		if name.String() == projectIDFile {
			return removeCondemnedXFSEntry(ctx, volume, name)
		}
		return fstree.RemoveReport{}, injected
	})
	require.ErrorIs(t, err, injected)
	require.ErrorIs(t, err, ErrVolumeDeleteHeld, "a removal failure confined to the volume is held")
	require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending, "a held deletion must never latch")
	hold := heldForTest(t, mgr, stage.volumeID.value())
	assert.False(t, hold.phase == holdPhaseResidual)
	assert.Equal(t, holdReasonRemovalFailed, hold.reason)
	assert.FileExists(t, survivor)
	assert.NoFileExists(t, filepath.Join(volumePath, projectIDFile),
		"the fault must reproduce marker-first partial recursive deletion")
	assert.DirExists(t, stage.hostPath(dataPath), "typed sibling must survive the partial delete")
	assert.Equal(t, stage.projID, mgr.volumeToID[stage.volumeID.value()])

	// Simulate a process crash: all volatile maps disappear. Validate's scan and
	// the exact inventory proof used by existing-identity construction must both
	// accept the marker-missing final only because its typed sibling is present.
	restarted := newXfsManagerForTest(dataPath)
	require.NoError(t, restarted.loadProjectIDs())
	assert.Equal(t, stage.projID, restarted.volumeToID[stage.volumeID.value()])
	_, recovered := restarted.recoveredDeleteStages[stage.projID]
	require.True(t, recovered)
	recoveredHold := heldForTest(t, restarted, stage.volumeID.value())
	assert.Equal(t, holdReasonRecovered, recoveredHold.reason, "startup registers every recovered stage as a hold")
	_, err = attestManagedVolumeInventory(t.Context(), restarted)
	require.NoError(t, err, "existing-identity construction must reach startup")
	require.ErrorContains(t, restarted.RequireNoInterruptedVolumeMutations(t.Context()), stage.value(),
		"new/adopt/preflight must still reject cleanup-owned evidence")
	require.NoError(t, restarted.RequireNoUnheldVolumeMutations(t.Context()),
		"Start's gate accepts a held deletion")

	logPath := installXFSQuotaFixture(t, "")
	require.NoError(t, restarted.RecoverInterruptedVolumeMutations(t.Context()))
	assert.DirExists(t, volumePath, "Start never removes tenant data itself")
	require.NoError(t, restarted.RetryHeldVolumeDelete(t.Context(), stage.volumeID.value()))
	assert.NoDirExists(t, volumePath)
	assert.NoDirExists(t, stage.hostPath(dataPath))
	assert.Empty(t, restarted.volumeToID)
	assert.Empty(t, restarted.activeIDs)
	assert.Empty(t, restarted.VolumeDeleteHolds().holds)
	commands, err := os.ReadFile(logPath)
	require.NoError(t, err)
	assert.Contains(t, string(commands), "report -p -b -n -N")
	assert.Contains(t, string(commands), "report -p -i -n -N")
	assert.Contains(t, string(commands), xfsLimitClearCmd(stage.projID))
}

func TestXFSDeleteInodeGCTriggerFailureRetainsTombstone(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	prepareDeleteStageForTest(t, mgr, stage)
	logPath := installXFSQuotaFixture(t, fmt.Sprintf(`case "$*" in
  *"%s"*) exit 23 ;;
esac`, xfsInodeGCTriggerCmd()))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	err := mgr.cleanupXFSDeleteStageWith(ctx, stage, removeCondemnedXFSEntry, removeFromXFSRoot, removeFromXFSRoot).result(finalPathNotObserved)
	require.ErrorIs(t, err, ErrVolumeDeleteHeld)
	require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	require.ErrorContains(t, err, fmt.Sprintf("before project %d usage proof", stage.projID))
	hold := heldForTest(t, mgr, stage.volumeID.value())
	assert.Equal(t, holdReasonUsageUnprovable, hold.reason)
	assert.False(t, hold.phase == holdPhaseResidual, "an unread footprint keeps the hold in the removal phase")
	assert.DirExists(t, stage.hostPath(dataPath),
		"a failed inode-GC trigger must retain the typed cleanup tombstone")
	assert.Equal(t, stage, mgr.durableDeleteStages[stage.projID])
	assert.Equal(t, stage.projID, mgr.volumeToID[stage.volumeID.value()])
	assert.Equal(t, stage.volumeID.value(), mgr.activeIDs[stage.projID])

	commands, readErr := os.ReadFile(logPath)
	require.NoError(t, readErr)
	commandText := string(commands)
	assert.Equal(t, 1, strings.Count(commandText, xfsInodeGCTriggerCmd()))
	assert.NotContains(t, commandText, "report -p",
		"an unproven trigger must stop before exact retiring-ID reads")
	assert.NotContains(t, commandText, xfsLimitClearCmd(stage.projID),
		"an unproven trigger must stop before clearing quota authority")
}

func TestXFSDeleteUsageProofFailureRetainsTombstone(t *testing.T) {
	for _, tc := range []struct {
		name        string
		body        string
		want        string
		reason      volumeDeleteHoldReason
		residual    bool
		footprintMB int64
	}{
		{
			// The block row's hard limit (20480 KiB) bounds what the leftover
			// inodes can still charge, so the residual hold accounts 20 MiB.
			name: "nonzero blocks",
			body: fmt.Sprintf(`case "$*" in
  *"report -p -b -n -N"*) printf '#%d 7 0 20480 0\\n' ;;
  *"report -p -i -n -N"*) printf '#%d 0 0 0 0\\n' ;;
esac`, xfsDeleteTestProjectID, xfsDeleteTestProjectID),
			want: "still uses 7 blocks and 0 inodes", reason: holdReasonUsageNonzero,
			residual: true, footprintMB: 20,
		},
		{
			name: "open zero-length inode",
			body: fmt.Sprintf(`case "$*" in
  *"report -p -b -n -N"*) printf '#%d 0 0 0 0\\n' ;;
  *"report -p -i -n -N"*) printf '#%d 1 0 0 0\\n' ;;
esac`, xfsDeleteTestProjectID, xfsDeleteTestProjectID),
			want: "still uses 0 blocks and 1 inodes", reason: holdReasonUsageNonzero,
			residual: true, footprintMB: 0,
		},
		{
			name: "malformed report",
			body: fmt.Sprintf(`case "$*" in
  *"report -p -b -n -N"*) printf '#%d not-a-number 0 0 0\\n' ;;
esac`, xfsDeleteTestProjectID),
			want: "parse project 4242 used value", reason: holdReasonUsageUnprovable,
		},
		{
			name: "named project despite numeric flag",
			body: `case "$*" in
  *"report -p -b -n -N"*) printf 'tenant-project 0 0 0 0\n' ;;
esac`,
			want: "nonnumeric project ID", reason: holdReasonUsageUnprovable,
		},
		{
			name: "report command fails",
			body: `case "$*" in
  *"report -p -b -n -N"*) exit 23 ;;
esac`,
			want: "xfs_quota report -p -b -n -N", reason: holdReasonUsageUnprovable,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			mgr := newXfsManagerForTest(dataPath)
			stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
			prepareDeleteStageForTest(t, mgr, stage)
			installXFSQuotaFixture(t, tc.body)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			err := mgr.cleanupXFSDeleteStageWith(ctx, stage, removeCondemnedXFSEntry, removeFromXFSRoot, removeFromXFSRoot).result(finalPathNotObserved)
			require.ErrorContains(t, err, tc.want)
			require.ErrorIs(t, err, ErrVolumeDeleteHeld)
			require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending)
			hold := heldForTest(t, mgr, stage.volumeID.value())
			assert.Equal(t, tc.reason, hold.reason)
			assert.Equal(t, tc.residual, hold.phase == holdPhaseResidual,
				"only a parsed footprint may move the hold to the residual phase")
			assert.Equal(t, tc.footprintMB, hold.footprintMB)
			assert.DirExists(t, stage.hostPath(dataPath))
			assert.Equal(t, stage.projID, mgr.volumeToID[stage.volumeID.value()])
			assert.Equal(t, stage.volumeID.value(), mgr.activeIDs[stage.projID])
		})
	}
}

// Acceptance (ENG-1117): residual project usage is held per volume. Destroy
// settles its caller once the final path is durably gone, while the stage, the
// project ID and its limits stay with the hold; the name cannot be recreated
// and the project ID is never handed out again; once usage reaches zero, one
// retry clears the limits exactly once and releases the project ID.
func TestXFSDestroyHoldsResidualProjectUsage(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	// Models a live process whose managed namespace was removed while an open,
	// unlinked project inode remains. The collision-checked map is still exact
	// authority, but the inner marker is necessarily gone with the directory.
	mgr.activeIDs[stage.projID] = stage.volumeID.value()
	mgr.volumeToID[stage.volumeID.value()] = stage.projID
	usageGone := filepath.Join(t.TempDir(), "usage-gone")
	t.Setenv("FRED_TEST_XFS_USAGE_GONE", usageGone)
	logPath := installXFSQuotaFixture(t, fmt.Sprintf(`case "$*" in
  *"report -p -b -n -N"*)
    if [ -e "$FRED_TEST_XFS_USAGE_GONE" ]; then printf '#%d 0 0 20480 0\n'; else printf '#%d 9 0 20480 0\n'; fi ;;
  *"report -p -i -n -N"*)
    if [ -e "$FRED_TEST_XFS_USAGE_GONE" ]; then printf '#%d 0 0 0 0\n'; else printf '#%d 1 0 0 0\n'; fi ;;
esac`, stage.projID, stage.projID, stage.projID, stage.projID))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	outcomes := func(outcome string) float64 {
		return testutil.ToFloat64(volumeDeleteOutcomesTotal.WithLabelValues(outcome))
	}
	heldResidualBefore := outcomes(volumeDeleteOutcomeHeldResidual)
	require.NoError(t, mgr.Destroy(ctx, stage.volumeID.value()),
		"a residual hold settles its caller once the final path is durably gone")
	assert.Equal(t, heldResidualBefore+1, outcomes(volumeDeleteOutcomeHeldResidual))
	hold := heldForTest(t, mgr, stage.volumeID.value())
	assert.True(t, hold.phase == holdPhaseResidual)
	assert.Equal(t, holdReasonUsageNonzero, hold.reason)
	assert.Equal(t, int64(20), hold.footprintMB, "the footprint is the project's block hard limit")
	assert.Equal(t, int64(20), mgr.VolumeDeleteHolds().admissionAccount().residualMB)
	assert.DirExists(t, stage.hostPath(dataPath),
		"usage must be proven under durable typed authority even when the final name was already absent")
	assert.Equal(t, stage.projID, mgr.volumeToID[stage.volumeID.value()])
	assert.Equal(t, stage.volumeID.value(), mgr.activeIDs[stage.projID])
	assert.NotContains(t, readQuotaLog(t, logPath), xfsLimitClearCmd(stage.projID),
		"limits stay while the project still charges usage")

	// A second Destroy answers from the hold: nil, after an Lstat.
	require.NoError(t, mgr.Destroy(ctx, stage.volumeID.value()))

	_, _, err := mgr.Create(t.Context(), stage.volumeID.value(), 20)
	require.ErrorIs(t, err, ErrVolumeDeleteHeld, "the held name cannot be recreated")
	require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending, "the refusal must never latch")
	for i := range 4 {
		other := canonicalVolumeName("550e8400-e29b-41d4-a716-446655440000", "app", i+1)
		projID, _, reserveErr := mgr.reserveProjectIDWith(t.Context(), other, noQuotaRecord)
		require.NoError(t, reserveErr)
		assert.NotEqual(t, stage.projID, projID, "a held project ID is never handed out again")
	}

	require.NoError(t, os.WriteFile(usageGone, []byte("gone"), 0o600))
	completedBefore := outcomes(volumeDeleteOutcomeCompleted)
	require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), stage.volumeID.value()))
	assert.Equal(t, completedBefore+1, outcomes(volumeDeleteOutcomeCompleted))
	assert.Equal(t, 1, strings.Count(readQuotaLog(t, logPath), xfsLimitClearCmd(stage.projID)),
		"the limits are cleared exactly once")
	assert.NoDirExists(t, stage.hostPath(dataPath))
	assert.NotContains(t, mgr.volumeToID, stage.volumeID.value())
	assert.NotContains(t, mgr.activeIDs, stage.projID)
	assert.Empty(t, mgr.VolumeDeleteHolds().holds)
}

func readQuotaLog(t *testing.T, logPath string) string {
	t.Helper()
	commands, err := os.ReadFile(logPath)
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	require.NoError(t, err)
	return string(commands)
}

func TestXFSDeleteCrashAfterQuotaClearBeforeTombstoneRemovalRecovers(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	prepareDeleteStageForTest(t, mgr, stage)
	logPath := installXFSQuotaFixture(t, "")
	injected := errors.New("injected tombstone unlink failure after clear")

	err := mgr.cleanupXFSDeleteStageWith(
		t.Context(), stage, removeCondemnedXFSEntry, removeFromXFSRoot,
		func(*os.Root, string) error { return injected },
	).result(finalPathNotObserved)
	require.ErrorIs(t, err, injected)
	require.ErrorIs(t, err, ErrVolumeDeleteHeld, "a stage that positively remains after its rmdir is held")
	require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	hold := heldForTest(t, mgr, stage.volumeID.value())
	assert.Equal(t, holdReasonStageRemovalFailed, hold.reason)
	assert.True(t, hold.phase == holdPhaseResidual)
	assert.DirExists(t, stage.hostPath(dataPath), "post-clear failure must retain restart authority")
	assert.Equal(t, stage.projID, mgr.volumeToID[stage.volumeID.value()])
	assert.Contains(t, readQuotaLog(t, logPath), xfsLimitClearCmd(stage.projID),
		"the injected failure must occur after dquot clear")

	restarted := newXfsManagerForTest(dataPath)
	require.NoError(t, restarted.loadProjectIDs())
	require.NoError(t, restarted.RecoverInterruptedVolumeMutations(t.Context()))
	sized := heldForTest(t, restarted, stage.volumeID.value())
	assert.True(t, sized.phase == holdPhaseResidual, "Start sizes a recovered stage whose final path is gone")
	require.NoError(t, restarted.RetryHeldVolumeDelete(t.Context(), stage.volumeID.value()),
		"repeating the zero proof and dquot clear is idempotent")
	assert.NoDirExists(t, stage.hostPath(dataPath))
	assert.Empty(t, restarted.volumeToID)
	assert.Equal(t, 2, strings.Count(readQuotaLog(t, logPath), xfsLimitClearCmd(stage.projID)))
}

func TestXFSRecoveredPreResetDeleteStageIsNormalizedBeforeCleanup(t *testing.T) {
	dataPath := t.TempDir()
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	// Models power loss after mkdir reached the journal but before the first
	// project-0 reset/fsync. The startup scanner is read-only and mints only a
	// cleanup capability; the retry must reapply normalization before it proves
	// usage. Start's sizing only reads the project's report row.
	require.NoError(t, os.Mkdir(stage.hostPath(dataPath), 0o700))
	restarted := newXfsManagerForTest(dataPath)
	require.NoError(t, restarted.loadProjectIDs())
	logPath := installXFSQuotaFixture(t, "")
	var resets int
	restarted.projectAttributes = xfsProjectAttributeFuncs{
		read: func(*os.Root) (linuxFSXAttr, error) {
			require.Positive(t, resets)
			return linuxFSXAttr{XFlags: linuxFSXFlagProjInherit}, nil
		},
		set: func(*os.Root, uint32) error {
			resets++
			require.NotContains(t, readQuotaLog(t, logPath), xfsInodeGCTriggerCmd(),
				"the retry must normalize before it starts the usage proof")
			return nil
		},
	}

	require.NoError(t, restarted.RecoverInterruptedVolumeMutations(t.Context()))
	require.Zero(t, resets, "Start never cleans a delete stage")
	require.NoError(t, restarted.RetryHeldVolumeDelete(t.Context(), stage.volumeID.value()))
	logText := readQuotaLog(t, logPath)
	require.Positive(t, resets)
	assert.Contains(t, logText, "report -p -b -n -N")
	assert.NotContains(t, logText, "project -s")
	assert.NoDirExists(t, stage.hostPath(dataPath))
}

func TestXFSDeleteRecoveryHonorsEarlierParentDeadline(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	prepareDeleteStageForTest(t, mgr, stage)
	logPath := installXFSQuotaFixture(t, "")
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	err := mgr.cleanupXFSDeleteStageWith(ctx, stage, removeCondemnedXFSEntry, removeFromXFSRoot, removeFromXFSRoot).result(finalPathNotObserved)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, ErrVolumeDeleteHeld)
	require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	hold := heldForTest(t, mgr, stage.volumeID.value())
	assert.Equal(t, holdReasonDeadline, hold.reason)
	assert.False(t, time.Now().Before(hold.nextAttempt), "an interrupted attempt stays due")
	assert.DirExists(t, stage.hostPath(dataPath), "an expired budget must retain exact recovery evidence")
	_, statErr := os.Stat(logPath)
	assert.ErrorIs(t, statErr, os.ErrNotExist, "an expired parent budget must not start a fresh quota subprocess")
}

// xfsEntryDeadlineContext lets a filesystem-step fixture exhaust the parent
// deadline at the exact syscall boundary under test. Setup and quota-process
// scheduling consume no arbitrary wall-clock allowance.
type xfsEntryDeadlineContext struct{ context.Context }

func (c xfsEntryDeadlineContext) Err() error {
	if errors.Is(context.Cause(c.Context), context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return c.Context.Err()
}

func TestXFSDeleteRecoveryDeadlineStopsBetweenEntriesBeforeQuotaClear(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	prepareDeleteStageForTest(t, mgr, stage)
	volumePath := stage.volumeID.hostPath(dataPath)
	require.NoError(t, os.Mkdir(volumePath, 0o700))
	require.NoError(t, writeProjectIDFile(volumePath, stage.projID))
	require.NoError(t, os.WriteFile(filepath.Join(volumePath, "a"), []byte("a"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(volumePath, "b"), []byte("b"), 0o600))
	logPath := installXFSQuotaFixture(t, "")
	parent, expire := context.WithCancelCause(t.Context())
	defer expire(nil)
	ctx := xfsEntryDeadlineContext{parent}
	removeCalls := 0

	err := mgr.cleanupXFSDeleteStageWith(
		ctx,
		stage,
		func(context.Context, condemnedXFSVolume, fstree.Name) (fstree.RemoveReport, error) {
			removeCalls++
			expire(context.DeadlineExceeded)
			return fstree.RemoveReport{}, nil
		},
		removeFromXFSRoot,
		removeFromXFSRoot,
	).result(finalPathNotObserved)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, ErrVolumeDeleteHeld)
	require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	hold := heldForTest(t, mgr, stage.volumeID.value())
	assert.Equal(t, holdReasonDeadline, hold.reason)
	assert.False(t, hold.phase == holdPhaseResidual)
	assert.Equal(t, 1, removeCalls, "expired aggregate budget must stop before the next recursive entry syscall")
	assert.DirExists(t, stage.hostPath(dataPath))
	assert.DirExists(t, volumePath)
	assert.NoFileExists(t, logPath, "deadline expiry must stop before quota proof or clear")
}

// expiresAfterChecks is a context whose Err reports DeadlineExceeded from its
// n+1th call on, so a removal can be stopped in the middle of a walk.
type expiresAfterChecks struct {
	context.Context
	left atomic.Int64
}

func (c *expiresAfterChecks) Err() error {
	if c.left.Add(-1) < 0 {
		return context.DeadlineExceeded
	}
	return nil
}

// A slice that expires inside fstree's walk leaves a due hold with reason
// deadline (not a refusal that backs off), and the next attempt finishes.
func TestXFSDeleteSliceExpiringMidWalkLeavesADueDeadlineHold(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	prepareDeleteStageForTest(t, mgr, stage)
	volumePath := stage.volumeID.hostPath(dataPath)
	require.NoError(t, os.MkdirAll(filepath.Join(volumePath, writablePathSubdir, "a", "b", "c"), 0o700))
	for i := range 64 {
		require.NoError(t, os.WriteFile(filepath.Join(volumePath, writablePathSubdir, "a", fmt.Sprintf("f%d", i)),
			[]byte("x"), 0o600))
	}
	installXFSQuotaFixture(t, "")
	ctx := &expiresAfterChecks{Context: t.Context()}
	// Enough checks to pass the attempt's own checkpoints and start the walk,
	// too few to finish 64 files and three levels.
	ctx.left.Store(12)

	outcome := mgr.cleanupXFSDeleteStageWith(ctx, stage, removeCondemnedXFSEntry, removeFromXFSRoot, removeFromXFSRoot)
	err := outcome.result(finalPathNotObserved)
	require.ErrorIs(t, err, ErrVolumeDeleteHeld)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	hold := heldForTest(t, mgr, stage.volumeID.value())
	assert.Equal(t, holdReasonDeadline, hold.reason)
	assert.False(t, time.Now().Before(hold.nextAttempt), "a deadline hold stays due, without backoff")
	assert.DirExists(t, filepath.Join(volumePath, writablePathSubdir), "the walk stopped part-way")

	require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), stage.volumeID.value()))
	assert.NoDirExists(t, volumePath)
	assert.NoDirExists(t, stage.hostPath(dataPath))
}

func TestXFSLoadProjectIDsRejectsNonemptyDeleteAuthorityAtomically(t *testing.T) {
	dataPath := t.TempDir()
	stage := mustXFSDeleteStage(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	require.NoError(t, os.Mkdir(stage.hostPath(dataPath), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(stage.hostPath(dataPath), "foreign"), []byte("keep"), 0o600))
	mgr := newXfsManagerForTest(dataPath)
	mgr.activeIDs[9001] = "preexisting"
	mgr.volumeToID["preexisting"] = 9001

	err := mgr.loadProjectIDs()
	require.ErrorContains(t, err, "is not empty")
	assert.Equal(t, map[uint32]string{9001: "preexisting"}, mgr.activeIDs)
	assert.Equal(t, map[string]uint32{"preexisting": 9001}, mgr.volumeToID)
	assert.Empty(t, mgr.recoveredDeleteStages)
}

func TestXFSRenameRejectsPendingMutationForEitherName(t *testing.T) {
	const (
		oldName = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
		newName = "fred-retained-550e8400-e29b-41d4-a716-446655440000-app-0"
	)

	for _, tc := range []struct {
		name        string
		forOld      bool
		deleteStage bool
	}{
		{name: "old create", forOld: true},
		{name: "new create"},
		{name: "old delete", forOld: true, deleteStage: true},
		{name: "new delete", deleteStage: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			mgr := newXfsManagerForTest(dataPath)
			mgr.durableStages = make(map[string]xfsStageName)
			mgr.durableDeleteStages = make(map[uint32]xfsDeleteStageName)
			oldVolume, err := parseManagedVolumeName(oldName)
			require.NoError(t, err)
			newVolume, err := parseManagedVolumeName(newName)
			require.NoError(t, err)
			require.NoError(t, os.Mkdir(oldVolume.hostPath(dataPath), 0o700))
			require.NoError(t, writeProjectIDFile(oldVolume.hostPath(dataPath), 42))
			mgr.activeIDs[42] = oldVolume.value()
			mgr.volumeToID[oldVolume.value()] = 42

			target := newVolume
			if tc.forOld {
				target = oldVolume
			}
			const pendingID = uint32(43)
			if tc.deleteStage {
				stage, stageErr := newXFSDeleteStageName(pendingID, target)
				require.NoError(t, stageErr)
				mgr.durableDeleteStages[pendingID] = stage
			} else {
				stage, stageErr := newXFSStageName(pendingID, target)
				require.NoError(t, stageErr)
				mgr.durableStages[target.value()] = stage
			}

			err = mgr.RenameVolume(t.Context(), oldName, newName)
			require.ErrorContains(t, err, "volume mutation")
			assert.DirExists(t, oldVolume.hostPath(dataPath))
			assert.NoDirExists(t, newVolume.hostPath(dataPath))
		})
	}
}
