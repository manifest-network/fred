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

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/fstree"
)

const xfsDeleteTestProjectID = uint32(4242)

// mustXFSTombstone names a tombstone of volume with a bound of zero.
func mustXFSTombstone(t *testing.T, projectID uint32, volume string) xfsDeleteStageName {
	t.Helper()
	managed, err := parseManagedVolumeName(volume)
	require.NoError(t, err)
	stage, err := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: projectID, sizedMB: 0}, managed)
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

// A tombstone's name carries the project its deletion retires, the bound that
// admission counts for it, and the volume it was. It reads back to the same
// three, and never as a 0.14 delete stage, whose name has no bound.
func TestXFSTombstoneNameCarriesItsProjectItsBoundAndItsVolume(t *testing.T) {
	volume, err := parseManagedVolumeName(xfsStageTestVolume)
	require.NoError(t, err)

	tombstone, err := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: 42, sizedMB: 64}, volume)
	require.NoError(t, err)
	assert.Equal(t, ".fred-xfs-delete-42-64m-"+xfsStageTestVolume, tombstone.value())
	assert.Equal(t, uint32(42), tombstone.projID)
	assert.Equal(t, int64(64), tombstone.boundMB)
	assert.Equal(t, volume, tombstone.volumeID)
	parsed, err := parseXFSDeleteStageName(tombstone.value())
	require.NoError(t, err)
	assert.Equal(t, tombstone, parsed)

	_, err = parseXFSDeleteStageName(".fred-xfs-delete-42-" + xfsStageTestVolume)
	require.ErrorIs(t, err, errXFSLegacyDeleteStage, "a name without a bound is a delete stage of a 0.14 backend")

	unlimited, err := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: 42, sizedMB: 0}, volume)
	require.NoError(t, err, "a project with no usage and no limit has a bound of zero")
	assert.Zero(t, unlimited.boundMB)

	retained, err := parseManagedVolumeName(retainedName(xfsStageTestVolume))
	require.NoError(t, err)
	ofRetained, err := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: 42, sizedMB: 64}, retained)
	require.NoError(t, err)
	assert.Equal(t, retained, ofRetained.volumeID)

	_, err = newXFSTombstoneName(xfsTombstoneBound{sizedProjID: 0, sizedMB: 64}, volume)
	require.Error(t, err, "project 0 is the default project")
	_, err = newXFSTombstoneName(xfsTombstoneBound{sizedProjID: 42, sizedMB: -1}, volume)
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
	tombstone, err := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: math.MaxUint32, sizedMB: math.MaxInt64}, volume)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(tombstone.value()), 255-64,
		"the name must fit, with room for an instance index of any length the parser accepts")
}

func TestXFSDestroyMarkerFirstPartialDeleteRecoversAfterRestart(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	const (
		volume = xfsStageTestVolume
		projID = xfsDeleteTestProjectID
	)
	volumePath := filepath.Join(dataPath, volume)
	require.NoError(t, os.Mkdir(volumePath, 0o700))
	require.NoError(t, writeProjectIDFile(volumePath, projID))
	require.NoError(t, os.WriteFile(filepath.Join(volumePath, "tenant-data"), []byte("keep until retry"), 0o600))
	injected := errors.New("injected recursive removal failure")
	installXFSQuotaFixture(t, "")

	err := mgr.destroyWith(t.Context(), volume, func(
		ctx context.Context, condemned condemnedXFSVolume, name fstree.Name,
	) (fstree.RemoveReport, error) {
		if name.String() == projectIDFile {
			return removeCondemnedXFSEntry(ctx, condemned, name)
		}
		return fstree.RemoveReport{}, injected
	})
	require.NoError(t, err, "the rename committed the deletion; a removal failure confined to the tombstone is held")
	hold, tombstone := tombstoneForTest(t, mgr, volume)
	survivor := filepath.Join(tombstone, "tenant-data")
	assert.True(t, hold.phase == holdPhaseResidual)
	assert.Equal(t, holdReasonRemovalFailed, hold.reason)
	assert.NoDirExists(t, volumePath)
	assert.FileExists(t, survivor)
	assert.NoFileExists(t, filepath.Join(tombstone, projectIDFile),
		"the fault must reproduce marker-first partial recursive deletion")
	assert.Equal(t, hold.stage, mgr.activeIDs[projID])
	assert.NotContains(t, mgr.volumeToID, volume)

	// Simulate a process crash: all volatile maps disappear. Validate's scan and
	// the exact inventory proof used by existing-identity construction must both
	// accept the marker-missing tombstone: its name is its authority.
	restarted := newXfsManagerForTest(dataPath)
	require.NoError(t, restarted.loadProjectIDs())
	assert.Equal(t, hold.stage, restarted.activeIDs[projID], "the tombstone's name reserves its project ID")
	assert.Empty(t, restarted.volumeToID, "the volume's name owns no project")
	_, recovered := restarted.recoveredDeleteStages[projID]
	require.True(t, recovered)
	recoveredHold, _ := tombstoneForTest(t, restarted, volume)
	assert.Equal(t, holdReasonRecovered, recoveredHold.reason, "startup registers every recovered tombstone as a hold")
	_, err = attestManagedVolumeInventory(t.Context(), restarted)
	require.NoError(t, err, "existing-identity construction must reach startup")
	require.ErrorContains(t, restarted.RequireNoInterruptedVolumeMutations(t.Context()), hold.stage,
		"new/adopt/preflight must still reject cleanup-owned evidence")
	require.NoError(t, restarted.RequireNoUnheldVolumeMutations(t.Context()),
		"Start's gate accepts a held deletion")

	logPath := installXFSQuotaFixture(t, "")
	require.NoError(t, restarted.RecoverInterruptedVolumeMutations(t.Context()))
	assert.FileExists(t, survivor, "Start never removes tenant data itself")
	recoveredHold, _ = tombstoneForTest(t, restarted, volume)
	assert.True(t, recoveredHold.phase == holdPhaseResidual,
		"a recovered tombstone is counted, at the bound in its name, before the Backend serves")
	assert.Empty(t, readQuotaLog(t, logPath), "and needs no quota read for it")
	require.NoError(t, restarted.RetryHeldVolumeDelete(t.Context(), hold.stage))
	assert.NoDirExists(t, tombstone)
	assert.Empty(t, restarted.volumeToID)
	assert.Empty(t, restarted.activeIDs)
	assert.Empty(t, restarted.VolumeDeleteHolds().holds)
	commands := readQuotaLog(t, logPath)
	assert.Contains(t, commands, "report -p -b -n -N")
	assert.Contains(t, commands, "report -p -i -n -N")
	assert.Contains(t, commands, xfsLimitClearCmd(projID))
}

// Acceptance (ENG-1117): residual project usage is held per volume. Destroy
// settles its caller once the deletion is committed, while the tombstone, the
// project ID and its limits stay with the hold; the project ID is never
// handed out again; once usage reaches zero, one retry clears the limits
// exactly once and releases the project ID.
func TestXFSDestroyHoldsResidualProjectUsage(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	const (
		volume = xfsStageTestVolume
		projID = xfsDeleteTestProjectID
	)
	// Models a live process whose managed namespace was removed while an open,
	// unlinked project inode remains. The collision-checked map is still exact
	// authority, but the inner marker is necessarily gone with the directory:
	// the deletion's tombstone is then an empty directory.
	mgr.activeIDs[projID] = volume
	mgr.volumeToID[volume] = projID
	usageGone := filepath.Join(t.TempDir(), "usage-gone")
	t.Setenv("FRED_TEST_XFS_USAGE_GONE", usageGone)
	logPath := installXFSQuotaFixture(t, fmt.Sprintf(`case "$*" in
  *"report -p -b -n -N"*)
    if [ -e "$FRED_TEST_XFS_USAGE_GONE" ]; then printf '#%d 0 0 20480 0\n'; else printf '#%d 9 0 20480 0\n'; fi ;;
  *"report -p -i -n -N"*)
    if [ -e "$FRED_TEST_XFS_USAGE_GONE" ]; then printf '#%d 0 0 0 0\n'; else printf '#%d 1 0 0 0\n'; fi ;;
esac`, projID, projID, projID, projID))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	outcomes := func(outcome string) float64 {
		return testutil.ToFloat64(volumeDeleteOutcomesTotal.WithLabelValues(outcome))
	}
	heldResidualBefore := outcomes(volumeDeleteOutcomeHeldResidual)
	require.NoError(t, mgr.Destroy(ctx, volume), "a tombstone settles its caller once it is durable")
	assert.Equal(t, heldResidualBefore+1, outcomes(volumeDeleteOutcomeHeldResidual))
	hold, tombstone := tombstoneForTest(t, mgr, volume)
	assert.True(t, hold.phase == holdPhaseResidual)
	assert.Equal(t, holdReasonUsageNonzero, hold.reason)
	assert.Equal(t, int64(20), hold.footprintMB, "the footprint is the project's block hard limit")
	assert.Contains(t, hold.stage, "-20m-", "and the tombstone's name carries it")
	assert.Equal(t, int64(20), mgr.VolumeDeleteHolds().admissionAccount().residualMB)
	assert.DirExists(t, tombstone,
		"usage must be proven under durable typed authority even when the final name was already absent")
	assert.NotContains(t, mgr.volumeToID, volume, "the volume's name owns no project")
	assert.Equal(t, hold.stage, mgr.activeIDs[projID])
	assert.NotContains(t, readQuotaLog(t, logPath), xfsLimitClearCmd(projID),
		"limits stay while the project still charges usage")

	// A second Destroy finds the name gone and nothing of its own to do.
	require.NoError(t, mgr.Destroy(ctx, volume))
	heldForTest(t, mgr, volume)

	for i := range 4 {
		other := canonicalVolumeName("550e8400-e29b-41d4-a716-446655440000", "app", i+1)
		otherID, _, reserveErr := mgr.reserveProjectIDWith(t.Context(), other, noQuotaRecord)
		require.NoError(t, reserveErr)
		assert.NotEqual(t, projID, otherID, "a held project ID is never handed out again")
	}

	require.NoError(t, os.WriteFile(usageGone, []byte("gone"), 0o600))
	completedBefore := outcomes(volumeDeleteOutcomeCompleted)
	require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), hold.stage))
	assert.Equal(t, completedBefore+1, outcomes(volumeDeleteOutcomeCompleted))
	assert.Equal(t, 1, strings.Count(readQuotaLog(t, logPath), xfsLimitClearCmd(projID)),
		"the limits are cleared exactly once")
	assert.NoDirExists(t, tombstone)
	assert.NotContains(t, mgr.activeIDs, projID)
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

func TestXFSRenameRejectsPendingMutationForEitherName(t *testing.T) {
	const (
		oldName = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
		newName = "fred-retained-550e8400-e29b-41d4-a716-446655440000-app-0"
	)

	for _, tc := range []struct {
		name   string
		forOld bool
	}{
		{name: "old create", forOld: true},
		{name: "new create"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			mgr := newXfsManagerForTest(dataPath)
			mgr.durableStages = make(map[string]xfsStageName)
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
			stage, stageErr := newXFSStageName(pendingID, target)
			require.NoError(t, stageErr)
			mgr.durableStages[target.value()] = stage

			err = mgr.RenameVolume(t.Context(), oldName, newName)
			require.ErrorContains(t, err, "volume mutation")
			assert.DirExists(t, oldVolume.hostPath(dataPath))
			assert.NoDirExists(t, newVolume.hostPath(dataPath))
		})
	}
}
