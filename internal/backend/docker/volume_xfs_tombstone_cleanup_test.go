package docker

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/fstree"
)

// heldTombstoneForTest makes a volume with content, deletes it while
// deletions are deferred, and returns its held tombstone, which has had no
// cleanup attempt, with its path. The quota fixture in force must answer the
// read that sizes it.
func heldTombstoneForTest(t *testing.T, mgr *xfsVolumeManager, volume string, projID uint32) (xfsDeleteStageName, string) {
	t.Helper()
	hold, path := tombstonedVolumeForTest(t, mgr, volume, projID)
	stage, held := mgr.heldTombstoneNamed(hold.stage)
	require.True(t, held)
	return stage, path
}

// tombstoneSiteCase drives one return site of the real tombstone cleanup.
type tombstoneSiteCase struct {
	name string
	// setup changes the fixture and returns the seams for the attempt; nil
	// leaves the production seams.
	setup func(t *testing.T, mgr *xfsVolumeManager, stage xfsDeleteStageName, tombstone string) (
		ctx context.Context, removeContent xfsRemoveTree, removeTombstone xfsRemove)
	// quota is the fixture for the attempt, installed after the tombstone was made.
	quota  string
	held   bool
	reason volumeDeleteHoldReason
	// want is a part of the error, when the case names one.
	want string
	// cleared: the attempt reached the limit clear.
	cleared bool
}

// TestXFSTombstoneCleanupClassifiesEveryFailureSite drives the return sites of
// the tombstone cleanup through the real attempt and settle: each failure
// confined to the deletion is held with its own reason, each contradiction of
// the tombstone's authority and each ambiguous outcome is a storage fault, and
// the project's limits are cleared only when its usage was proven zero.
func TestXFSTombstoneCleanupClassifiesEveryFailureSite(t *testing.T) {
	const projID = xfsDeleteTestProjectID
	production := func(t *testing.T, _ *xfsVolumeManager, _ xfsDeleteStageName, _ string) (
		context.Context, xfsRemoveTree, xfsRemove) {
		return t.Context(), removeCondemnedXFSEntry, removeFromXFSRoot
	}
	removalError := func(err error) func(*testing.T, *xfsVolumeManager, xfsDeleteStageName, string) (
		context.Context, xfsRemoveTree, xfsRemove) {
		return func(t *testing.T, _ *xfsVolumeManager, _ xfsDeleteStageName, _ string) (
			context.Context, xfsRemoveTree, xfsRemove) {
			return t.Context(), failingRemoval(err), removeFromXFSRoot
		}
	}
	removeTombstoneWith := func(remove xfsRemove) func(*testing.T, *xfsVolumeManager, xfsDeleteStageName, string) (
		context.Context, xfsRemoveTree, xfsRemove) {
		return func(t *testing.T, _ *xfsVolumeManager, _ xfsDeleteStageName, _ string) (
			context.Context, xfsRemoveTree, xfsRemove) {
			return t.Context(), removeCondemnedXFSEntry, remove
		}
	}
	rows := func(blocks, inodes int) string {
		return fmt.Sprintf(`case "$*" in
  *"report -p -b -n -N"*) printf '#%d %d 0 20480 0\n' ;;
  *"report -p -i -n -N"*) printf '#%d %d 0 0 0\n' ;;
esac`, projID, blocks, projID, inodes)
	}

	cases := []tombstoneSiteCase{
		{name: "removal: unclassified errno", setup: removalError(fmt.Errorf("x: %w", unix.EMFILE)),
			held: true, reason: holdReasonRemovalFailed},
		{name: "removal: undeletable", setup: removalError(fmt.Errorf("x: %w", fstree.ErrUndeletable)),
			held: true, reason: holdReasonUndeletable},
		{name: "removal: cut refused", setup: removalError(fmt.Errorf("x: %w", fstree.ErrCutRefused)),
			held: true, reason: holdReasonCutRefused},
		{name: "removal: cross device", setup: removalError(fmt.Errorf("x: %w", fstree.ErrCrossDevice)),
			held: true, reason: holdReasonCrossDevice},
		{name: "removal: tree changed", setup: removalError(fmt.Errorf("x: %w", fstree.ErrTreeChanged)),
			held: true, reason: holdReasonTreeChanged},
		{name: "removal: walk deadline", setup: removalError(fmt.Errorf("x: %w", context.DeadlineExceeded)),
			held: true, reason: holdReasonDeadline},
		{name: "removal: walk canceled", setup: removalError(fmt.Errorf("x: %w", context.Canceled)),
			held: true, reason: holdReasonStopped},
		{
			name: "removal: writer active",
			setup: func(t *testing.T, _ *xfsVolumeManager, _ xfsDeleteStageName, tombstone string) (
				context.Context, xfsRemoveTree, xfsRemove) {
				return t.Context(), func(
					ctx context.Context, volume condemnedXFSVolume, name fstree.Name,
				) (fstree.RemoveReport, error) {
					report, err := removeCondemnedXFSEntry(ctx, volume, name)
					if err != nil {
						return report, err
					}
					return report, os.WriteFile(filepath.Join(tombstone, "late-writer"), []byte("x"), 0o600)
				}, removeFromXFSRoot
			},
			held: true, reason: holdReasonWriterActive, want: "gained content during removal",
		},
		{
			name: "removal: stopped after the root detach",
			setup: func(t *testing.T, _ *xfsVolumeManager, _ xfsDeleteStageName, _ string) (
				context.Context, xfsRemoveTree, xfsRemove) {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				return ctx, removeCondemnedXFSEntry, removeFromXFSRoot
			},
			held: true, reason: holdReasonStopped,
		},
		{name: "usage: blocks alone are nonzero", quota: rows(7, 0),
			held: true, reason: holdReasonUsageNonzero, want: "still uses 7 blocks and 0 inodes"},
		{name: "usage: an open zero-length inode", quota: rows(0, 1),
			held: true, reason: holdReasonUsageNonzero, want: "still uses 0 blocks and 1 inodes"},
		{
			name: "usage: the inode-GC trigger fails",
			quota: fmt.Sprintf(`case "$*" in
  *"%s"*) exit 23 ;;
esac`, xfsInodeGCTriggerCmd()),
			held: true, reason: holdReasonUsageUnprovable, want: fmt.Sprintf("before project %d usage proof", projID),
		},
		{
			name: "usage: the report command fails",
			quota: `case "$*" in
  *"report -p -b -n -N"*) exit 23 ;;
esac`,
			held: true, reason: holdReasonUsageUnprovable, want: "xfs_quota report -p -b -n -N",
		},
		{
			name: "usage: a malformed used value",
			quota: fmt.Sprintf(`case "$*" in
  *"report -p -b -n -N"*) printf '#%d not-a-number 0 0 0\n' ;;
esac`, projID),
			held: true, reason: holdReasonUsageUnprovable, want: fmt.Sprintf("parse project %d used value", projID),
		},
		{
			name: "usage: a named project despite the numeric flag",
			quota: `case "$*" in
  *"report -p -b -n -N"*) printf 'tenant-project 0 0 0 0\n' ;;
esac`,
			held: true, reason: holdReasonUsageUnprovable, want: "nonnumeric project ID",
		},
		{
			name: "clear: the quota clear fails",
			quota: `case "$*" in
  *"bhard=0 bsoft=0 ihard=0 isoft=0"*) exit 19 ;;
esac`,
			held: true, reason: holdReasonQuotaClearFailed, cleared: true,
		},
		{
			name: "clear: the tombstone gained content after it was emptied",
			setup: func(t *testing.T, _ *xfsVolumeManager, _ xfsDeleteStageName, tombstone string) (
				context.Context, xfsRemoveTree, xfsRemove) {
				t.Setenv("FRED_TEST_TOMBSTONE", tombstone)
				return t.Context(), removeCondemnedXFSEntry, removeFromXFSRoot
			},
			quota: `case "$*" in
  *"bhard=0 bsoft=0 ihard=0 isoft=0"*) : > "$FRED_TEST_TOMBSTONE/late-writer" ;;
esac`,
			held: true, reason: holdReasonWriterActive, want: "gained content after it was emptied", cleared: true,
		},
		{name: "removal of the tombstone fails and it remains",
			setup: removeTombstoneWith(func(*os.Root, string) error { return unix.EBUSY }),
			held:  true, reason: holdReasonStageRemovalFailed, cleared: true},
		{name: "removal of the tombstone reports success but it remains",
			setup: removeTombstoneWith(func(*os.Root, string) error { return nil }),
			held:  true, reason: holdReasonStageRemovalFailed, want: "reported success but the directory remains", cleared: true},
		{
			name: "fault: ambiguous re-read after the tombstone's removal",
			setup: func(t *testing.T, mgr *xfsVolumeManager, _ xfsDeleteStageName, _ string) (
				context.Context, xfsRemoveTree, xfsRemove) {
				// The data root is made unsearchable inside the removal, so
				// the re-read that follows fails with EACCES.
				return t.Context(), removeCondemnedXFSEntry, func(root *os.Root, name string) error {
					err := removeFromXFSRoot(root, name)
					require.NoError(t, os.Chmod(mgr.dataPath, 0o600))
					t.Cleanup(func() { _ = os.Chmod(mgr.dataPath, 0o700) })
					return err
				}
			},
			cleared: true,
		},
		{
			name: "fault: the project ID belongs to something else",
			setup: func(t *testing.T, mgr *xfsVolumeManager, stage xfsDeleteStageName, _ string) (
				context.Context, xfsRemoveTree, xfsRemove) {
				mgr.activeIDs[stage.projID] = "fred-550e8400-e29b-41d4-a716-446655440000-other-0"
				return t.Context(), removeCondemnedXFSEntry, removeFromXFSRoot
			},
			want: "project-ID authority conflicts with the active map",
		},
		{
			name: "fault: the marker names another project",
			setup: func(t *testing.T, _ *xfsVolumeManager, stage xfsDeleteStageName, tombstone string) (
				context.Context, xfsRemoveTree, xfsRemove) {
				require.NoError(t, os.Remove(filepath.Join(tombstone, projectIDFile)))
				require.NoError(t, writeProjectIDFile(tombstone, stage.projID+1))
				return t.Context(), removeCondemnedXFSEntry, removeFromXFSRoot
			},
			want: "but volume marker names",
		},
		{
			name: "fault: the root's attributes cannot be read",
			setup: func(t *testing.T, mgr *xfsVolumeManager, _ xfsDeleteStageName, _ string) (
				context.Context, xfsRemoveTree, xfsRemove) {
				mgr.projectAttributes = fixedXFSProjectAttributeReader{err: errors.New("injected FSGETXATTR EIO")}
				return t.Context(), removeCondemnedXFSEntry, removeFromXFSRoot
			},
			want: "read project attributes of xfs tombstone",
		},
		{
			name: "fault: the root is in another project after its detach",
			setup: func(t *testing.T, mgr *xfsVolumeManager, stage xfsDeleteStageName, _ string) (
				context.Context, xfsRemoveTree, xfsRemove) {
				detached := false
				mgr.projectAttributes = xfsProjectAttributeFuncs{
					read: func(*os.Root) (linuxFSXAttr, error) {
						if detached {
							return linuxFSXAttr{ProjectID: stage.projID + 1}, nil
						}
						return linuxFSXAttr{ProjectID: stage.projID, XFlags: linuxFSXFlagProjInherit}, nil
					},
					set:        func(*os.Root, uint32) error { return nil },
					detachRoot: func(*os.Root) error { detached = true; return nil },
				}
				return t.Context(), removeCondemnedXFSEntry, removeFromXFSRoot
			},
			want: "after its detach, neither its own project",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if os.Getuid() == 0 && strings.Contains(tc.name, "ambiguous re-read") {
				t.Skip("root bypasses directory search permission, so the re-read cannot be made to fail")
			}
			dataPath := t.TempDir()
			mgr := newXfsManagerForTest(dataPath)
			installXFSQuotaFixture(t, "")
			stage, tombstone := heldTombstoneForTest(t, mgr, xfsStageTestVolume, projID)
			logPath := installXFSQuotaFixture(t, tc.quota)
			setup := tc.setup
			if setup == nil {
				setup = production
			}
			ctx, removeContent, removeTombstone := setup(t, mgr, stage, tombstone)
			ctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()

			outcome := mgr.cleanupXFSDeleteStageWith(ctx, stage, removeContent, removeTombstone)
			err := outcome.result()
			if tc.want != "" {
				require.ErrorContains(t, err, tc.want)
			}
			assert.Equal(t, tc.cleared, strings.Contains(readQuotaLog(t, logPath), xfsLimitClearCmd(projID)),
				"the limits are cleared only after the usage was proven zero")
			if !tc.held {
				assert.Equal(t, deleteStageLatched, outcome.kind)
				require.ErrorIs(t, err, ErrVolumeMutationRecoveryPending)
				require.NotErrorIs(t, err, ErrVolumeDeleteHeld)
				return
			}
			require.Equal(t, deleteStageHeld, outcome.kind, "%v", outcome.err)
			require.ErrorIs(t, err, ErrVolumeDeleteHeld)
			require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending)
			hold := heldForTest(t, mgr, xfsStageTestVolume)
			assert.Equal(t, tc.reason, hold.reason)
			assert.True(t, hold.phase == holdPhaseResidual, "a held tombstone stays counted")
			assert.DirExists(t, tombstone, "a hold always keeps its tombstone")
			assert.Equal(t, stage.value(), mgr.activeIDs[projID], "and its project ID")
		})
	}
}

// The inode-GC trigger comes first in the usage proof: when it fails, the
// attempt reads no usage row at all, so that a stale zero cannot pass.
func TestXFSTombstoneUsageProofStopsAtAFailedInodeGCTrigger(t *testing.T) {
	mgr := newXfsManagerForTest(t.TempDir())
	installXFSQuotaFixture(t, "")
	stage, _ := heldTombstoneForTest(t, mgr, xfsStageTestVolume, xfsDeleteTestProjectID)
	logPath := installXFSQuotaFixture(t, fmt.Sprintf(`case "$*" in
  *"%s"*) exit 23 ;;
esac`, xfsInodeGCTriggerCmd()))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	require.ErrorIs(t, mgr.cleanupXFSDeleteStageWith(ctx, stage, removeCondemnedXFSEntry, removeFromXFSRoot).result(),
		ErrVolumeDeleteHeld)
	commands := readQuotaLog(t, logPath)
	assert.Equal(t, 1, strings.Count(commands, xfsInodeGCTriggerCmd()))
	assert.NotContains(t, commands, "report -p", "an unproven trigger must stop before the exact usage reads")
}

// An attempt whose time is already over does nothing: it is held as a
// deadline, stays due, and starts no quota command.
func TestXFSTombstoneAttemptPastItsDeadlineDoesNothing(t *testing.T) {
	mgr := newXfsManagerForTest(t.TempDir())
	installXFSQuotaFixture(t, "")
	stage, tombstone := heldTombstoneForTest(t, mgr, xfsStageTestVolume, xfsDeleteTestProjectID)
	logPath := installXFSQuotaFixture(t, "")
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	err := mgr.RetryHeldVolumeDelete(ctx, stage.value())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, ErrVolumeDeleteHeld)
	require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	hold := heldForTest(t, mgr, xfsStageTestVolume)
	assert.Equal(t, holdReasonDeadline, hold.reason)
	assert.False(t, time.Now().Before(hold.nextAttempt), "an interrupted attempt stays due")
	assert.FileExists(t, filepath.Join(tombstone, projectIDFile), "nothing is removed")
	assert.Empty(t, readQuotaLog(t, logPath), "an expired budget must not start a quota subprocess")
}

// A deadline that passes between two entries stops the removal before the
// next entry, and before any quota command.
func TestXFSTombstoneDeadlineStopsBetweenEntriesBeforeTheUsageProof(t *testing.T) {
	mgr := newXfsManagerForTest(t.TempDir())
	installXFSQuotaFixture(t, "")
	stage, tombstone := heldTombstoneForTest(t, mgr, xfsStageTestVolume, xfsDeleteTestProjectID)
	require.NoError(t, os.WriteFile(filepath.Join(tombstone, "a"), []byte("a"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(tombstone, "b"), []byte("b"), 0o600))
	logPath := installXFSQuotaFixture(t, "")
	parent, expire := context.WithCancelCause(t.Context())
	defer expire(nil)
	removeCalls := 0

	err := mgr.cleanupXFSDeleteStageWith(xfsEntryDeadlineContext{parent}, stage,
		func(context.Context, condemnedXFSVolume, fstree.Name) (fstree.RemoveReport, error) {
			removeCalls++
			expire(context.DeadlineExceeded)
			return fstree.RemoveReport{}, nil
		}, removeFromXFSRoot).result()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, ErrVolumeDeleteHeld)
	require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	assert.Equal(t, holdReasonDeadline, heldForTest(t, mgr, xfsStageTestVolume).reason)
	assert.Equal(t, 1, removeCalls, "an expired budget must stop before the next entry")
	assert.DirExists(t, tombstone)
	assert.Empty(t, readQuotaLog(t, logPath), "and before the usage proof or the clear")
}

// A slice that expires inside fstree's walk leaves a due hold with reason
// deadline (not a refusal that backs off), and the next attempt finishes.
func TestXFSTombstoneSliceExpiringMidWalkLeavesADueDeadlineHold(t *testing.T) {
	mgr := newXfsManagerForTest(t.TempDir())
	installXFSQuotaFixture(t, "")
	stage, tombstone := heldTombstoneForTest(t, mgr, xfsStageTestVolume, xfsDeleteTestProjectID)
	deep := filepath.Join(tombstone, writablePathSubdir, "a")
	require.NoError(t, os.MkdirAll(filepath.Join(deep, "b", "c"), 0o700))
	for i := range 64 {
		require.NoError(t, os.WriteFile(filepath.Join(deep, fmt.Sprintf("f%d", i)), []byte("x"), 0o600))
	}
	ctx := &expiresAfterChecks{Context: t.Context()}
	// Enough checks to pass the attempt's own checkpoints and start the walk,
	// too few to finish 64 files and three levels.
	ctx.left.Store(12)

	err := mgr.cleanupXFSDeleteStageWith(ctx, stage, removeCondemnedXFSEntry, removeFromXFSRoot).result()
	require.ErrorIs(t, err, ErrVolumeDeleteHeld)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	hold := heldForTest(t, mgr, xfsStageTestVolume)
	assert.Equal(t, holdReasonDeadline, hold.reason)
	assert.False(t, time.Now().Before(hold.nextAttempt), "a deadline hold stays due, without backoff")
	assert.DirExists(t, filepath.Join(tombstone, writablePathSubdir), "the walk stopped part-way")

	require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), stage.value()))
	assert.NoDirExists(t, tombstone)
}

// The hold records whether its last attempt removed content, from the tree
// removal's own report even when the removal then ran out of its slice. The
// executor counts an interrupted attempt as progress only on that fact.
func TestXFSTombstoneHoldRecordsWhetherTheAttemptRemovedContent(t *testing.T) {
	deadline := fmt.Errorf("x: %w", context.DeadlineExceeded)
	for _, tc := range []struct {
		name   string
		report fstree.RemoveReport
		want   bool
	}{
		{"removed entries before the deadline", fstree.RemoveReport{Entries: 3}, true},
		{"removed a directory before the deadline", fstree.RemoveReport{Dirs: 1}, true},
		{"removed nothing before the deadline", fstree.RemoveReport{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newXfsManagerForTest(t.TempDir())
			installXFSQuotaFixture(t, "")
			stage, _ := heldTombstoneForTest(t, mgr, xfsStageTestVolume, xfsDeleteTestProjectID)
			removeContent := func(context.Context, condemnedXFSVolume, fstree.Name) (fstree.RemoveReport, error) {
				return tc.report, deadline
			}

			outcome := mgr.cleanupXFSDeleteStageWith(t.Context(), stage, removeContent, removeFromXFSRoot)
			require.Equal(t, deleteStageHeld, outcome.kind, "%v", outcome.err)
			hold := heldForTest(t, mgr, xfsStageTestVolume)
			assert.Equal(t, holdReasonDeadline, hold.reason)
			assert.Equal(t, tc.want, hold.contentRemoved)
		})
	}
}

// A deletion releases its project ID when its cleanup ends, and its outcome is
// recorded afterwards, without the lease's lock. Another lease can be given
// the ID in between and have a deletion of its own held under it. Recording
// the first deletion's completion must leave that hold, and what admission
// counts for it, alone.
func TestXFSCompletedTombstoneKeepsTheHoldOfALeaseThatReusedItsProjectID(t *testing.T) {
	const first = "fred-32af69e2-42f6-435e-b200-51a7fcb1c9e4-app-0"
	const second = "fred-4c813afe-0e21-441d-a4bf-c667296b1e8d-app-0"
	projectID := crc32.ChecksumIEEE([]byte(first))
	require.Equal(t, projectID, crc32.ChecksumIEEE([]byte(second)))
	mgr := newXfsManagerForTest(t.TempDir())
	installXFSQuotaFixture(t, "")
	oldStage, _ := heldTombstoneForTest(t, mgr, first, projectID)

	// The first deletion finishes its cleanup and releases its ID. Its
	// outcome is not recorded yet.
	var attempt xfsDeleteAttempt
	require.NoError(t, mgr.runXFSTombstoneCleanup(t.Context(), oldStage, removeCondemnedXFSEntry, removeFromXFSRoot, &attempt))
	require.NotContains(t, mgr.activeIDs, projectID)

	// The second volume is given the same ID, and its deletion is then held
	// at a bound that admission counts.
	installXFSQuotaFixture(t, fmt.Sprintf(`case "$*" in
  *"report -p -b -n -N"*) printf '#%d 7 0 20480 0\n' ;;
esac`, projectID))
	newStage, newPath := heldTombstoneForTest(t, mgr, second, projectID)
	require.NotEqual(t, oldStage, newStage)
	account := mgr.VolumeDeleteHolds().admissionAccount()
	require.Equal(t, int64(20), account.residualMB)
	require.Len(t, mgr.AcknowledgeResidualAccounting(account.unacknowledged), 1)

	// The first deletion's completion is recorded now.
	require.NoError(t, mgr.settleXFSDeleteStageCleanup(oldStage, attempt, nil).result())
	snapshot := mgr.VolumeDeleteHolds()
	assert.Contains(t, snapshot.holds, newStage.value(), "the other lease's hold must stay")
	assert.Equal(t, int64(20), snapshot.admissionAccount().residualMB, "and its disk must stay counted")
	assert.True(t, snapshot.holds[newStage.value()].callerSettled, "and acknowledged")
	assert.Equal(t, newStage.value(), mgr.activeIDs[projectID], "the second deletion still owns the project")
	assert.DirExists(t, newPath, "the second deletion is unfinished")
}

// A project ID that a recovered tombstone holds refuses a new tombstone, like
// one a destroy of this process recorded.
func TestXFSRememberPendingTombstoneRefusesAProjectIDARecoveredTombstoneHolds(t *testing.T) {
	mgr := newXfsManagerForTest(t.TempDir())
	recovered := mustXFSTombstone(t, xfsDeleteTestProjectID, "fred-550e8400-e29b-41d4-a716-446655440000-app-1")
	mgr.recoveredDeleteStages = map[uint32]recoveredXFSDeleteStage{recovered.projID: {stage: recovered}}

	err := mgr.rememberPendingTombstone(mustXFSTombstone(t, xfsDeleteTestProjectID, xfsStageTestVolume))
	require.ErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	require.ErrorContains(t, err, "already has recovered deletion")
	assert.Empty(t, mgr.durableDeleteStages)
}

// A directory that nobody recorded and that already carries the name a
// deletion would give its tombstone is never adopted as that tombstone: the
// destroy changes neither it nor the volume.
func TestXFSDestroyDoesNotAdoptADirectoryUnderItsTombstonesName(t *testing.T) {
	foreignName := mustXFSTombstone(t, xfsDeleteTestProjectID, xfsStageTestVolume)

	t.Run("the volume exists", func(t *testing.T) {
		dataPath := t.TempDir()
		mgr := newXfsManagerForTest(dataPath)
		installXFSQuotaFixture(t, "")
		volumePath := filepath.Join(dataPath, xfsStageTestVolume)
		require.NoError(t, os.Mkdir(volumePath, 0o700))
		require.NoError(t, writeProjectIDFile(volumePath, xfsDeleteTestProjectID))
		foreign := filepath.Join(foreignName.hostPath(dataPath), "foreign")
		require.NoError(t, os.Mkdir(foreignName.hostPath(dataPath), 0o700))
		require.NoError(t, os.WriteFile(foreign, []byte("x"), 0o600))

		err := mgr.Destroy(t.Context(), xfsStageTestVolume)
		require.ErrorIs(t, err, backendidentity.ErrMutationOutcomeAmbiguous,
			"both names present after a rename is not an outcome the destroy can explain")
		assert.FileExists(t, filepath.Join(volumePath, projectIDFile), "the volume is untouched")
		assert.FileExists(t, foreign, "and so is the directory under the tombstone's name")
		assert.Empty(t, mgr.VolumeDeleteHolds().holds)
	})

	t.Run("the volume is gone and its project is still recorded", func(t *testing.T) {
		dataPath := t.TempDir()
		mgr := newXfsManagerForTest(dataPath)
		installXFSQuotaFixture(t, "")
		mgr.activeIDs[xfsDeleteTestProjectID] = xfsStageTestVolume
		mgr.volumeToID[xfsStageTestVolume] = xfsDeleteTestProjectID
		foreign := filepath.Join(foreignName.hostPath(dataPath), "foreign")
		require.NoError(t, os.Mkdir(foreignName.hostPath(dataPath), 0o700))
		require.NoError(t, os.WriteFile(foreign, []byte("x"), 0o600))

		err := mgr.Destroy(t.Context(), xfsStageTestVolume)
		require.ErrorContains(t, err, "create empty xfs tombstone")
		require.NotErrorIs(t, err, ErrVolumeDeleteHeld)
		assert.FileExists(t, foreign, "the directory under the tombstone's name is untouched")
		assert.Empty(t, mgr.VolumeDeleteHolds().holds)
		assert.Empty(t, mgr.durableDeleteStages, "no deletion is recorded for a tombstone that was not made")
		assert.Equal(t, xfsDeleteTestProjectID, mgr.volumeToID[xfsStageTestVolume], "the project stays with the volume's name")
	})
}

// Counting the recovered tombstones is part of Start: a volume root that
// cannot be opened fails it, as the startup scan would.
func TestXFSRecoveredTombstonesFailStartOnAnUnreadableRoot(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root bypasses directory search permission")
	}
	dataPath := t.TempDir()
	require.NoError(t, os.Mkdir(mustXFSTombstone(t, xfsDeleteTestProjectID, xfsStageTestVolume).hostPath(dataPath), 0o700))
	mgr := newXfsManagerForTest(dataPath)
	require.NoError(t, mgr.loadProjectIDs())
	require.NoError(t, os.Chmod(dataPath, 0o600))
	t.Cleanup(func() { _ = os.Chmod(dataPath, 0o700) })
	require.Error(t, mgr.RecoverInterruptedVolumeMutations(t.Context()))
	assert.False(t, heldForTest(t, mgr, xfsStageTestVolume).phase == holdPhaseResidual,
		"a tombstone that was not made durable is not reported as counted")
}

// Start's gate accepts a tombstone that is held, and only that: an
// interrupted create refuses Start, and so does a tombstone without a hold
// for exactly it. The gate of the commands that must run alone refuses any.
func TestXFSStartGateAcceptsOnlyHeldTombstones(t *testing.T) {
	dataPath := t.TempDir()
	tombstone := mustXFSTombstone(t, xfsDeleteTestProjectID, "fred-550e8400-e29b-41d4-a716-446655440000-app-0")
	require.NoError(t, os.Mkdir(tombstone.hostPath(dataPath), 0o700))
	mgr := newXfsManagerForTest(dataPath)
	require.NoError(t, mgr.loadProjectIDs())
	require.NoError(t, mgr.RequireNoUnheldVolumeMutations(t.Context()))
	require.ErrorContains(t, mgr.RequireNoInterruptedVolumeMutations(t.Context()), tombstone.value())

	createVolume, err := parseManagedVolumeName("fred-550e8400-e29b-41d4-a716-446655440000-app-1")
	require.NoError(t, err)
	createStage, err := newXFSStageName(xfsDeleteTestProjectID+1, createVolume)
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(createStage.hostPath(dataPath), 0o700))
	require.NoError(t, mgr.loadProjectIDs())
	require.ErrorContains(t, mgr.RequireNoUnheldVolumeMutations(t.Context()), createStage.value(),
		"an interrupted create still refuses Start")
	assert.NotContains(t, mgr.RequireNoUnheldVolumeMutations(t.Context()).Error(), tombstone.value())

	mgr.mu.Lock()
	delete(mgr.deleteHolds, tombstone.projID)
	mgr.mu.Unlock()
	require.ErrorContains(t, mgr.RequireNoUnheldVolumeMutations(t.Context()), tombstone.value(),
		"a tombstone the manager does not hold refuses Start")
}

// The proof listing names a deleted volume while a tombstone of it is not
// counted yet, once, however many tombstones carried its name and across both
// scans of one process (New's probe, then Start's Validate). The name attests
// while it is listed. Once every tombstone is counted the name is gone: not
// listed, and not attested. The raw listing never names it.
func TestXFSListForProofNamesADeletedVolumeUntilItsTombstonesAreCounted(t *testing.T) {
	dataPath := t.TempDir()
	volume, err := parseManagedVolumeName(xfsStageTestVolume)
	require.NoError(t, err)
	for _, projID := range []uint32{11, 12} {
		require.NoError(t, os.Mkdir(mustXFSTombstone(t, projID, volume.value()).hostPath(dataPath), 0o700))
	}
	live, err := parseManagedVolumeName("fred-550e8400-e29b-41d4-a716-446655440000-app-2")
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(live.hostPath(dataPath), 0o700))
	require.NoError(t, writeProjectIDFile(live.hostPath(dataPath), 13))
	mgr := newXfsManagerForTest(dataPath)

	for scan := range 2 {
		require.NoError(t, mgr.loadProjectIDs(), "scan %d", scan)
		listed, err := mgr.ListForProof(t.Context())
		require.NoError(t, err)
		assert.Equal(t, []string{volume.value(), live.value()}, listed, "scan %d: each name once", scan)
		_, err = attestManagedVolumeInventory(t.Context(), mgr)
		require.NoError(t, err, "scan %d: the inventory proof accepts a listed name", scan)
		raw, err := mgr.List()
		require.NoError(t, err)
		assert.Equal(t, []string{live.value()}, raw, "scan %d: the raw listing is what is on disk", scan)
	}

	require.NoError(t, mgr.RecoverInterruptedVolumeMutations(t.Context()))
	account := mgr.VolumeDeleteHolds().admissionAccount()
	require.Len(t, account.unacknowledged, 2)
	require.Len(t, mgr.AcknowledgeResidualAccounting(account.unacknowledged[:1]), 1)
	listed, err := mgr.ListForProof(t.Context())
	require.NoError(t, err)
	assert.Contains(t, listed, volume.value(), "one tombstone of the name is still not counted")

	require.Len(t, mgr.AcknowledgeResidualAccounting(account.unacknowledged[1:]), 1)
	listed, err = mgr.ListForProof(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []string{live.value()}, listed, "every tombstone of the name is counted")
	require.ErrorContains(t, mgr.AttestManagedVolume(t.Context(), volume), "does not exist")
}

// A name of the reserved namespace is read back only in its canonical
// tombstone form, and a 0.14 delete stage is told apart from a malformed one.
func TestParseXFSDeleteStageNameRequiresTheCanonicalTombstoneForm(t *testing.T) {
	t.Parallel()

	const volume = xfsStageTestVolume
	valid := ".fred-xfs-delete-42-64m-" + volume
	stage, err := parseXFSDeleteStageName(valid)
	require.NoError(t, err)
	assert.Equal(t, valid, stage.value())

	for _, legacy := range []string{
		".fred-xfs-delete-42-" + volume,
		".fred-xfs-delete-42-" + retainedName(volume),
	} {
		_, err := parseXFSDeleteStageName(legacy)
		require.ErrorIs(t, err, errXFSLegacyDeleteStage, legacy)
	}
	for _, value := range []string{
		"fred-xfs-delete-42-64m-" + volume,
		".fred-xfs-delete-0-64m-" + volume,
		".fred-xfs-delete-00-64m-" + volume,
		".fred-xfs-delete-+42-64m-" + volume,
		".fred-xfs-delete-4294967296-64m-" + volume,
		".fred-xfs-delete-42-64m-fred-not-a-uuid-app-0",
		".fred-xfs-delete-42-64m-../" + volume,
		".fred-xfs-delete-42-064m-" + volume,
		".fred-xfs-delete-42--1m-" + volume,
		".fred-xfs-delete-42-64-" + volume,
		".fred-xfs-delete-42-64m",
		".fred-xfs-delete-64m-" + volume,
	} {
		t.Run(value, func(t *testing.T) {
			t.Parallel()
			_, err := parseXFSDeleteStageName(value)
			require.Error(t, err)
			require.NotErrorIs(t, err, errXFSLegacyDeleteStage, "a malformed name is not a 0.14 delete stage")
		})
	}
}

// The fsxattr ioctl buffer must match the kernel's struct fsxattr.
func TestLinuxFSXAttrMatchesTheKernelLayout(t *testing.T) {
	assert.Equal(t, uintptr(28), unsafe.Sizeof(linuxFSXAttr{}))
}

// A tombstone found at startup whose root is still in its volume's project,
// because the process that renamed it died first, is left as it is by Start,
// which only counts it. The executor's attempt takes the root out of the
// project before it removes anything or reads the project's usage.
func TestXFSRecoveredTombstoneRootIsDetachedByTheRetryNotByStart(t *testing.T) {
	dataPath := t.TempDir()
	tombstone := mustXFSTombstone(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	require.NoError(t, os.MkdirAll(filepath.Join(tombstone.hostPath(dataPath), writablePathSubdir), 0o700))
	require.NoError(t, writeProjectIDFile(tombstone.hostPath(dataPath), tombstone.projID))
	mgr := newXfsManagerForTest(dataPath)
	logPath := installXFSQuotaFixture(t, "")
	attributes := newFixedXFSProjectAttributes(linuxFSXAttr{ProjectID: tombstone.projID, XFlags: linuxFSXFlagProjInherit})
	var detaches int
	var commandsAtDetach string
	var markerAtDetach bool
	mgr.projectAttributes = xfsProjectAttributeFuncs{
		read: attributes.ReadProjectAttributes,
		set:  attributes.SetProjectID,
		detachRoot: func(root *os.Root) error {
			detaches++
			commandsAtDetach = readQuotaLog(t, logPath)
			_, statErr := os.Lstat(filepath.Join(tombstone.hostPath(dataPath), projectIDFile))
			markerAtDetach = statErr == nil
			return attributes.DetachTombstoneRoot(root)
		},
	}

	require.NoError(t, mgr.loadProjectIDs())
	require.NoError(t, mgr.RecoverInterruptedVolumeMutations(t.Context()))
	assert.Zero(t, detaches, "Start changes nothing of a tombstone")
	assert.Empty(t, readQuotaLog(t, logPath), "and reads no quota for it")
	assert.True(t, heldForTest(t, mgr, xfsStageTestVolume).phase == holdPhaseResidual)

	require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), tombstone.value()))
	assert.Equal(t, 1, detaches)
	assert.True(t, markerAtDetach, "the root is detached before any content is removed")
	assert.NotContains(t, commandsAtDetach, "report -p", "and before the project's usage is read")
	assert.Contains(t, readQuotaLog(t, logPath), xfsLimitClearCmd(tombstone.projID))
	assert.NoDirExists(t, tombstone.hostPath(dataPath))
}
