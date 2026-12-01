package docker

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backendidentity"
)

// tombstonedVolumeForTest makes a volume with content and deletes it while
// deletions are deferred: its tombstone is held, counted, and has had no
// cleanup attempt.
func tombstonedVolumeForTest(t *testing.T, mgr *xfsVolumeManager, volume string, projID uint32) (volumeDeleteHoldView, string) {
	t.Helper()
	volumePath := filepath.Join(mgr.dataPath, volume)
	require.NoError(t, os.MkdirAll(filepath.Join(volumePath, writablePathSubdir), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(volumePath, writablePathSubdir, "tenant-data"), []byte("x"), 0o600))
	require.NoError(t, writeProjectIDFile(volumePath, projID))
	deferral := mgr.DeferDeletesUntilExecutorRuns()
	err := mgr.Destroy(t.Context(), volume)
	deferral.End()
	require.NoError(t, err)
	for _, hold := range mgr.VolumeDeleteHolds().holds {
		if hold.tombstone && hold.projectID == projID {
			return hold, filepath.Join(mgr.dataPath, hold.stage)
		}
	}
	require.FailNow(t, "no tombstone", "volume %s (project %d) must leave a held tombstone", volume, projID)
	return volumeDeleteHoldView{}, ""
}

// A name is a tombstone's only as the parser returned it. The zero value, a
// literal that copies a real name's fields without its bound, and a parsed
// name changed afterwards are not valid: none is sized, held, recorded, opened
// for cleanup or answered as a committed deletion. That holds for a parsed
// name whose changed fields agree with each other too: a copy moved to another
// project, volume or bound together with the matching entry is still not the
// name that was parsed. A real tombstone with a bound of zero is valid.
func TestXFSTombstoneNameIsValidOnlyAsParsed(t *testing.T) {
	volume, err := parseManagedVolumeName(xfsStageTestVolume)
	require.NoError(t, err)
	other, err := parseManagedVolumeName("fred-550e8400-e29b-41d4-a716-446655440000-app-1")
	require.NoError(t, err)
	sized, err := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: xfsDeleteTestProjectID, sizedMB: 64}, volume)
	require.NoError(t, err)
	empty, err := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: xfsDeleteTestProjectID, sizedMB: 0}, volume)
	require.NoError(t, err)

	for _, stage := range []xfsDeleteStageName{sized, empty} {
		require.True(t, stage.valid(), stage.value())
		footprint := residualFootprintFromTombstone(stage)
		require.True(t, footprint.sized(), "%s: a bound of zero is a bound", stage.value())
		assert.Equal(t, stage.boundMB, footprint.mb)
	}

	const otherProject = xfsDeleteTestProjectID + 57
	otherProjectName, err := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: otherProject, sizedMB: 64}, volume)
	require.NoError(t, err)
	otherVolumeName, err := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: xfsDeleteTestProjectID, sizedMB: 64}, other)
	require.NoError(t, err)

	mutated := func(change func(*xfsDeleteStageName)) xfsDeleteStageName {
		stage := sized
		change(&stage)
		return stage
	}
	for name, stage := range map[string]xfsDeleteStageName{
		"the zero value": {},
		"a literal without its bound, of a 64 MiB tombstone": {
			entry: sized.entry, projID: sized.projID, volumeID: sized.volumeID,
		},
		"a literal without its bound, of a 0 MiB tombstone": {
			entry: empty.entry, projID: empty.projID, volumeID: empty.volumeID,
		},
		"a literal that claims to be parsed, with another bound": {
			entry: sized.entry, projID: sized.projID, volumeID: sized.volumeID, boundMB: 0, parsedEntry: sized.entry,
		},
		"a parsed name whose bound changed":   mutated(func(s *xfsDeleteStageName) { s.boundMB = 0 }),
		"a parsed name whose project changed": mutated(func(s *xfsDeleteStageName) { s.projID++ }),
		"a parsed name whose volume changed":  mutated(func(s *xfsDeleteStageName) { s.volumeID = other }),
		"a parsed name whose entry changed":   mutated(func(s *xfsDeleteStageName) { s.entry = empty.entry }),
		// The fields below agree with each other: each is what the changed
		// entry parses to. The bound is still the one read for the original.
		"a parsed name moved to another project, with the matching entry": mutated(func(s *xfsDeleteStageName) {
			s.projID, s.entry = otherProject, otherProjectName.entry
		}),
		"a parsed name moved to another volume, with the matching entry": mutated(func(s *xfsDeleteStageName) {
			s.volumeID, s.entry = other, otherVolumeName.entry
		}),
		"a parsed name given another bound, with the matching entry": mutated(func(s *xfsDeleteStageName) {
			s.boundMB, s.entry = 0, empty.entry
		}),
	} {
		t.Run(name, func(t *testing.T) {
			require.False(t, stage.valid())
			assert.False(t, residualFootprintFromTombstone(stage).sized(), "an invalid name sizes nothing")

			outcome := classifyXFSDeleteStageCleanup(stage, nil, holdable(holdReasonDeadline, errors.New("x")))
			assert.Equal(t, deleteStageLatched, outcome.kind, "and cannot be held")
			require.ErrorIs(t, outcome.destroyAnswer(), ErrVolumeMutationRecoveryPending,
				"so no destroy answers success on it")

			mgr := newXfsManagerForTest(t.TempDir())
			require.ErrorContains(t, mgr.rememberPendingTombstone(stage), "not a tombstone name")
			assert.Empty(t, mgr.durableDeleteStages)
			root, err := os.OpenRoot(mgr.dataPath)
			require.NoError(t, err)
			defer func() { _ = root.Close() }()
			_, err = mgr.openXFSTombstone(root, stage)
			require.ErrorContains(t, err, "not a tombstone name")
		})
	}
}

// The rename that commits a deletion accepts only the tombstone name of the
// volume it renames, proves that the tombstone is that volume, and reports a
// rename whose parent sync failed as ambiguous: the volume may be under
// either name after a crash.
func TestXFSTombstoneRenameProvesItsDestination(t *testing.T) {
	volume, err := parseManagedVolumeName(xfsStageTestVolume)
	require.NoError(t, err)
	other, err := parseManagedVolumeName("fred-550e8400-e29b-41d4-a716-446655440000-app-1")
	require.NoError(t, err)
	tombstone, err := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: xfsDeleteTestProjectID, sizedMB: 64}, volume)
	require.NoError(t, err)
	synced := errors.New("the parent cannot be synced")

	for name, tc := range map[string]struct {
		target    func() xfsDeleteStageName
		markerID  uint32
		syncErr   error
		renamed   bool
		ambiguous bool
		wantErr   string
	}{
		"committed": {target: func() xfsDeleteStageName { return tombstone }, markerID: xfsDeleteTestProjectID, renamed: true},
		"another volume's tombstone": {
			target: func() xfsDeleteStageName {
				stage, stageErr := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: xfsDeleteTestProjectID, sizedMB: 64}, other)
				require.NoError(t, stageErr)
				return stage
			},
			markerID: xfsDeleteTestProjectID, wantErr: "not its tombstone name",
		},
		"the marker names another project": {
			target:   func() xfsDeleteStageName { return tombstone },
			markerID: xfsDeleteTestProjectID + 1, renamed: true, ambiguous: true, wantErr: "marker names project ID",
		},
		"the parent sync fails": {
			target:   func() xfsDeleteStageName { return tombstone },
			markerID: xfsDeleteTestProjectID, syncErr: synced, renamed: true, ambiguous: true, wantErr: synced.Error(),
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			root, err := os.OpenRoot(dir)
			require.NoError(t, err)
			defer func() { _ = root.Close() }()
			require.NoError(t, os.Mkdir(volume.hostPath(dir), 0o700))
			require.NoError(t, writeProjectIDFile(volume.hostPath(dir), tc.markerID))
			sourceInfo, err := root.Lstat(volume.value())
			require.NoError(t, err)
			target := tc.target()

			err = commitXFSTombstoneRename(root, volume, target, sourceInfo, func(oldName, newName string) error {
				return os.Rename(filepath.Join(dir, oldName), filepath.Join(dir, newName))
			}, func() error { return tc.syncErr })

			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
			assert.Equal(t, tc.ambiguous, errors.Is(err, backendidentity.ErrMutationOutcomeAmbiguous))
			if tc.renamed {
				assert.NoDirExists(t, volume.hostPath(dir))
				assert.DirExists(t, target.hostPath(dir))
				return
			}
			assert.DirExists(t, volume.hostPath(dir), "a refused rename leaves the volume under its name")
			assert.NoDirExists(t, target.hostPath(dir))
		})
	}
}

// A volume whose size cannot be read is not deleted: its tombstone would
// carry no bound for admission to count. Nothing is renamed and nothing is
// recorded, so the caller's next destroy starts from the volume again.
func TestXFSDestroyThatCannotSizeItsVolumeCommitsNothing(t *testing.T) {
	for name, fixture := range map[string]string{
		"the report fails":          `case "$*" in *"report -p"*) echo "xfs_quota: cannot read the quota" >&2; exit 1 ;; esac`,
		"the row carries no limits": fmt.Sprintf(`case "$*" in *"report -p -b"*) printf '#%d 9\n' ;; esac`, xfsDeleteTestProjectID),
	} {
		t.Run(name, func(t *testing.T) {
			dataPath := t.TempDir()
			mgr := newXfsManagerForTest(dataPath)
			volumePath := filepath.Join(dataPath, xfsStageTestVolume)
			require.NoError(t, os.Mkdir(volumePath, 0o700))
			require.NoError(t, writeProjectIDFile(volumePath, xfsDeleteTestProjectID))
			installXFSQuotaFixture(t, fixture)

			err := mgr.Destroy(t.Context(), xfsStageTestVolume)
			require.ErrorContains(t, err, "before its deletion")
			require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending, "an unread quota row is not a storage fault")
			require.NotErrorIs(t, err, ErrVolumeDeleteHeld)
			assert.FileExists(t, filepath.Join(volumePath, projectIDFile), "the volume is untouched")
			assert.Empty(t, mgr.VolumeDeleteHolds().holds)
			assert.Empty(t, mgr.durableDeleteStages)
			assert.Equal(t, xfsDeleteTestProjectID, mgr.volumeToID[xfsStageTestVolume], "and keeps its project")
			left, err := os.ReadDir(dataPath)
			require.NoError(t, err)
			assert.Len(t, left, 1, "no tombstone was made")
		})
	}
}

// A rename whose parent sync failed leaves its record behind: the volume may
// be under either name after a crash. A second destroy of that volume in the
// same process must not start over on top of it, and must leave the record of
// the first rename in place.
func TestXFSDestroyOverAnUnresolvedRenameIsRefused(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	installXFSQuotaFixture(t, "")
	volume, err := parseManagedVolumeName(xfsStageTestVolume)
	require.NoError(t, err)
	// The state an ambiguous rename leaves: the directory is under its
	// tombstone's name, the record of the rename is kept, and the project
	// still belongs to the volume's name.
	tombstone, err := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: xfsDeleteTestProjectID, sizedMB: 0}, volume)
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(tombstone.hostPath(dataPath), 0o700))
	require.NoError(t, writeProjectIDFile(tombstone.hostPath(dataPath), xfsDeleteTestProjectID))
	mgr.activeIDs[xfsDeleteTestProjectID] = volume.value()
	mgr.volumeToID[volume.value()] = xfsDeleteTestProjectID
	require.NoError(t, mgr.rememberPendingTombstone(tombstone))

	err = mgr.Destroy(t.Context(), volume.value())
	require.ErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	assert.Equal(t, tombstone, mgr.durableDeleteStages[xfsDeleteTestProjectID], "the first rename's record is kept")
	assert.FileExists(t, filepath.Join(tombstone.hostPath(dataPath), projectIDFile), "and its tombstone is untouched")
}

// The read that sizes a tombstone runs before the rename, under the lease's
// namespace, for callers that may pass a context with no deadline of their
// own (the retention reaper). It is bounded by the destroy's inline budget: a
// quota command that does not answer leaves the volume as it is and returns
// an error the caller retries.
func TestXFSDestroySizeReadIsBoundedByItsInlineBudget(t *testing.T) {
	sleep, err := exec.LookPath("sleep")
	require.NoError(t, err)
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	volumePath := filepath.Join(dataPath, xfsStageTestVolume)
	require.NoError(t, os.Mkdir(volumePath, 0o700))
	require.NoError(t, writeProjectIDFile(volumePath, xfsDeleteTestProjectID))
	// exec: the command the manager kills must be the one that sleeps.
	installXFSQuotaFixture(t, fmt.Sprintf(`case "$*" in *"report -p -b"*) exec %s 60 ;; esac`, sleep))

	started := time.Now()
	err = mgr.destroyWithin(context.Background(), xfsStageTestVolume, removeCondemnedXFSEntry, 300*time.Millisecond)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "before its deletion")
	require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending, "a quota command that hangs is not a storage fault")
	require.NotErrorIs(t, err, ErrVolumeDeleteHeld)
	assert.Less(t, time.Since(started), 10*time.Second, "the destroy returns when its budget ends, not when its caller stops")
	assert.FileExists(t, filepath.Join(volumePath, projectIDFile), "the volume is untouched")
	assert.Empty(t, mgr.VolumeDeleteHolds().holds)
	assert.Empty(t, mgr.durableDeleteStages)
}

// The steps that destroy are reached only with a tombstone this manager
// recorded: one a destroy of this process made, or one the startup scan found
// on disk. A directory that merely carries a tombstone's name, and a name no
// hold has, are not cleaned up.
func TestXFSTombstoneCleanupNeedsARecordedDeletion(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	logPath := installXFSQuotaFixture(t, "")
	volume, err := parseManagedVolumeName(xfsStageTestVolume)
	require.NoError(t, err)
	unrecorded, err := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: xfsDeleteTestProjectID, sizedMB: 0}, volume)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(unrecorded.hostPath(dataPath), writablePathSubdir), 0o700))
	kept := filepath.Join(unrecorded.hostPath(dataPath), writablePathSubdir, "tenant-data")
	require.NoError(t, os.WriteFile(kept, []byte("x"), 0o600))
	root, err := os.OpenRoot(dataPath)
	require.NoError(t, err)
	defer func() { _ = root.Close() }()

	_, err = mgr.openXFSTombstone(root, unrecorded)
	require.ErrorContains(t, err, "no pending deletion records it")
	// Even a project ID that names it is not a record of its deletion.
	mgr.activeIDs[xfsDeleteTestProjectID] = unrecorded.value()
	_, err = mgr.openXFSTombstone(root, unrecorded)
	require.ErrorContains(t, err, "no pending deletion records it")

	require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), unrecorded.value()), "a name no hold has needs no work")
	outcome := mgr.cleanupXFSDeleteStageWith(t.Context(), unrecorded, removeCondemnedXFSEntry, removeFromXFSRoot)
	require.ErrorIs(t, outcome.result(), ErrVolumeMutationRecoveryPending,
		"an attempt on an unrecorded tombstone is a storage fault, not a cleanup")
	assert.FileExists(t, kept, "nothing of it is removed")
	assert.Empty(t, readQuotaLog(t, logPath), "and no quota command runs")

}

// A tombstone root that is still in its volume's project after the detach is
// a failure of this one deletion: the tombstone stays, counted, with its
// content, its limit and its project ID, and a later attempt tries again.
func TestXFSTombstoneRootStillInItsProjectIsHeldAndRetried(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	refused := errors.New("the kernel refused the detach")
	attributes := newFixedXFSProjectAttributes(linuxFSXAttr{XFlags: linuxFSXFlagProjInherit})
	attributes.detachRootErr = refused
	mgr.projectAttributes = attributes
	volumePath := filepath.Join(dataPath, xfsStageTestVolume)
	require.NoError(t, os.Mkdir(volumePath, 0o700))
	require.NoError(t, writeProjectIDFile(volumePath, xfsDeleteTestProjectID))
	logPath := installXFSQuotaFixture(t, "")

	require.NoError(t, mgr.Destroy(t.Context(), xfsStageTestVolume), "the rename committed the deletion")
	hold, tombstone := tombstoneForTest(t, mgr, xfsStageTestVolume)
	assert.Equal(t, holdReasonRootDetachFailed, hold.reason)
	assert.Equal(t, "root_detach_failed", hold.reason.String())
	assert.True(t, hold.phase == holdPhaseResidual, "the tombstone is counted all the same")
	assert.FileExists(t, filepath.Join(tombstone, projectIDFile), "nothing is removed before the root is detached")
	assert.NotContains(t, readQuotaLog(t, logPath), xfsLimitClearCmd(xfsDeleteTestProjectID))
	assert.Equal(t, hold.stage, mgr.activeIDs[xfsDeleteTestProjectID])

	require.ErrorIs(t, mgr.RetryHeldVolumeDelete(t.Context(), hold.stage), ErrVolumeDeleteHeld)
	require.ErrorIs(t, mgr.RetryHeldVolumeDelete(t.Context(), hold.stage), refused)

	mgr.projectAttributes = newFixedXFSProjectAttributes(linuxFSXAttr{XFlags: linuxFSXFlagProjInherit})
	require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), hold.stage))
	assert.NoDirExists(t, tombstone)
	assert.Empty(t, mgr.activeIDs)
	assert.Empty(t, mgr.VolumeDeleteHolds().holds)
}

// A tombstone whose root is in a project that is neither its volume's nor
// none is not this deletion's to judge: the attempt removes nothing, clears
// nothing, and reports a storage fault.
func TestXFSTombstoneRootInAnotherProjectIsAStorageFault(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	logPath := installXFSQuotaFixture(t, "")
	hold, tombstone := tombstonedVolumeForTest(t, mgr, xfsStageTestVolume, xfsDeleteTestProjectID)
	sized := readQuotaLog(t, logPath)

	for name, attr := range map[string]linuxFSXAttr{
		"another project":                   {ProjectID: xfsDeleteTestProjectID + 1},
		"another project, handed down":      {ProjectID: xfsDeleteTestProjectID + 1, XFlags: linuxFSXFlagProjInherit},
		"its own project is not a conflict": {ProjectID: xfsDeleteTestProjectID, XFlags: linuxFSXFlagProjInherit},
	} {
		t.Run(name, func(t *testing.T) {
			attributes := newFixedXFSProjectAttributes(attr)
			attributes.detachRootErr = errors.New("left as it is")
			mgr.projectAttributes = attributes
			err := mgr.RetryHeldVolumeDelete(t.Context(), hold.stage)
			if attr.ProjectID == xfsDeleteTestProjectID {
				require.ErrorIs(t, err, ErrVolumeDeleteHeld)
				require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending)
			} else {
				require.ErrorIs(t, err, ErrVolumeMutationRecoveryPending)
				require.ErrorContains(t, err, "neither its own project")
			}
			assert.FileExists(t, filepath.Join(tombstone, projectIDFile), "nothing is removed")
			assert.Equal(t, sized, readQuotaLog(t, logPath), "and no quota command runs")
			assert.Equal(t, hold.stage, mgr.activeIDs[xfsDeleteTestProjectID], "the project ID stays reserved")
		})
	}
}

// The name of a deleted volume is free from its rename on. A volume created
// under it again is given a project of its own, although its name hashes to
// the project its tombstone still reserves; deleting it leaves a second
// tombstone of the same volume name; and each tombstone is addressed, retried
// and finished by its own name only.
func TestXFSNameOfATombstonedVolumeIsFreeAgain(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	installXFSQuotaFixture(t, "")
	const volume = xfsStageTestVolume
	hashed := crc32.ChecksumIEEE([]byte(volume))
	first, firstPath := tombstonedVolumeForTest(t, mgr, volume, hashed)

	snapshot := mgr.VolumeDeleteHolds()
	assert.False(t, snapshot.deletePending(volume), "a tombstone does not hold its volume's name")

	volumePath, created, err := mgr.Create(t.Context(), volume, 64)
	require.NoError(t, err, "the name can be used again while its tombstone remains")
	require.True(t, created)
	againID, err := readProjectIDFile(volumePath)
	require.NoError(t, err)
	assert.NotEqual(t, hashed, againID, "the new volume must not be given the project its tombstone reserves")
	assert.Equal(t, againID, mgr.volumeToID[volume])
	assert.Equal(t, first.stage, mgr.activeIDs[hashed])
	assert.FileExists(t, filepath.Join(firstPath, writablePathSubdir, "tenant-data"), "the tombstone is untouched")

	deferral := mgr.DeferDeletesUntilExecutorRuns()
	err = mgr.Destroy(t.Context(), volume)
	deferral.End()
	require.NoError(t, err)
	holds := mgr.VolumeDeleteHolds().holds
	require.Len(t, holds, 2, "two tombstones of one volume name")
	var second volumeDeleteHoldView
	for id, hold := range holds {
		assert.Equal(t, hold.stage, id, "a tombstone is held under its own name")
		assert.Equal(t, volume, hold.volume.value())
		if hold.projectID == againID {
			second = hold
		}
	}
	require.NotEmpty(t, second.stage)
	require.NotEqual(t, first.stage, second.stage)

	require.NoError(t, mgr.Destroy(t.Context(), volume), "the name is gone: nothing to delete")
	require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), volume), "a volume name addresses no tombstone")
	require.Len(t, mgr.VolumeDeleteHolds().holds, 2)

	require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), second.stage))
	holds = mgr.VolumeDeleteHolds().holds
	require.Len(t, holds, 1, "finishing one tombstone leaves the other")
	assert.Contains(t, holds, first.stage)
	assert.DirExists(t, firstPath)
	assert.NotContains(t, mgr.activeIDs, againID)

	require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), first.stage))
	assert.Empty(t, mgr.VolumeDeleteHolds().holds)
	assert.Empty(t, mgr.activeIDs)
	left, err := os.ReadDir(dataPath)
	require.NoError(t, err)
	assert.Empty(t, left)
}

// The startup scan gives each tombstone its project ID, beside a volume, a
// create stage or other tombstones of the same volume name, and refuses a
// volume root in which two entries claim one project ID or a tombstone's
// marker names another project.
func TestXFSStartupScanRegistersTombstonesByProjectID(t *testing.T) {
	volume, err := parseManagedVolumeName(xfsStageTestVolume)
	require.NoError(t, err)
	tombstoneOf := func(projID uint32, boundMB int64) xfsDeleteStageName {
		t.Helper()
		stage, stageErr := newXFSTombstoneName(xfsTombstoneBound{sizedProjID: projID, sizedMB: boundMB}, volume)
		require.NoError(t, stageErr)
		return stage
	}
	plant := func(t *testing.T, dataPath string, stage xfsDeleteStageName, markerID uint32) {
		t.Helper()
		require.NoError(t, os.Mkdir(stage.hostPath(dataPath), 0o700))
		if markerID != 0 {
			require.NoError(t, writeProjectIDFile(stage.hostPath(dataPath), markerID))
		}
	}
	live := func(t *testing.T, dataPath string, projID uint32) {
		t.Helper()
		require.NoError(t, os.Mkdir(volume.hostPath(dataPath), 0o700))
		require.NoError(t, writeProjectIDFile(volume.hostPath(dataPath), projID))
	}

	t.Run("two tombstones and a volume of one name", func(t *testing.T) {
		dataPath := t.TempDir()
		older, newer := tombstoneOf(11, 64), tombstoneOf(12, 128)
		plant(t, dataPath, older, 11)
		plant(t, dataPath, newer, 0)
		live(t, dataPath, 13)
		mgr := newXfsManagerForTest(dataPath)
		require.NoError(t, mgr.loadProjectIDs())
		assert.Equal(t, map[uint32]string{11: older.value(), 12: newer.value(), 13: volume.value()}, mgr.activeIDs)
		assert.Equal(t, map[string]uint32{volume.value(): 13}, mgr.volumeToID)
		require.NoError(t, mgr.RequireNoUnheldVolumeMutations(t.Context()))
		require.NoError(t, mgr.RecoverInterruptedVolumeMutations(t.Context()))
		snapshot := mgr.VolumeDeleteHolds()
		require.Len(t, snapshot.holds, 2)
		assert.Equal(t, int64(64), snapshot.holds[older.value()].footprintMB)
		assert.Equal(t, int64(128), snapshot.holds[newer.value()].footprintMB)
		assert.Equal(t, int64(192), snapshot.admissionAccount().residualMB, "each is counted at the bound in its name")
		assert.False(t, snapshot.deletePending(volume.value()), "the live volume is not being deleted")
		assert.Equal(t, closeSlotRemaining, snapshot.slotState(volume.value()))
	})

	for name, tc := range map[string]struct {
		plant func(t *testing.T, dataPath string)
		want  string
	}{
		"a tombstone and a volume claim one project ID": {
			plant: func(t *testing.T, dataPath string) {
				plant(t, dataPath, tombstoneOf(11, 64), 11)
				live(t, dataPath, 11)
			},
			want: "duplicate project ID 11",
		},
		"two tombstones claim one project ID": {
			plant: func(t *testing.T, dataPath string) {
				plant(t, dataPath, tombstoneOf(11, 64), 11)
				plant(t, dataPath, tombstoneOf(11, 128), 11)
			},
			want: "duplicate project ID 11",
		},
		"a delete stage a 0.14 backend left": {
			plant: func(t *testing.T, dataPath string) {
				require.NoError(t, os.Mkdir(filepath.Join(dataPath, ".fred-xfs-delete-11-"+volume.value()), 0o700))
			},
			want: "a volume deletion a 0.14 backend left unfinished",
		},
		"a 0.14 delete stage beside its volume": {
			plant: func(t *testing.T, dataPath string) {
				live(t, dataPath, 11)
				require.NoError(t, os.Mkdir(filepath.Join(dataPath, ".fred-xfs-delete-11-"+volume.value()), 0o700))
			},
			want: "start 0.14 again and let it finish every held deletion before upgrading",
		},
		"a tombstone's marker names another project": {
			plant: func(t *testing.T, dataPath string) { plant(t, dataPath, tombstoneOf(11, 64), 12) },
			want:  "the marker names 12",
		},
		"a tombstone is not a directory": {
			plant: func(t *testing.T, dataPath string) {
				require.NoError(t, os.WriteFile(tombstoneOf(11, 64).hostPath(dataPath), nil, 0o600))
			},
			want: "not a real directory",
		},
	} {
		t.Run(name, func(t *testing.T) {
			dataPath := t.TempDir()
			tc.plant(t, dataPath)
			mgr := newXfsManagerForTest(dataPath)
			require.ErrorContains(t, mgr.loadProjectIDs(), tc.want)
			assert.Empty(t, mgr.activeIDs, "a refused scan publishes nothing")
		})
	}
}

// Fred removes a tombstone only as the last step of its cleanup. One that is
// gone before that is evidence removed from outside: its project may still
// have usage and a limit, so the project ID stays reserved and the attempt
// reports a storage fault. One that is gone after its own removal was
// attempted, and reported as failed, is finished.
func TestXFSVanishedTombstoneReleasesItsProjectOnlyAfterItsOwnRemoval(t *testing.T) {
	t.Run("removed from outside", func(t *testing.T) {
		dataPath := t.TempDir()
		mgr := newXfsManagerForTest(dataPath)
		logPath := installXFSQuotaFixture(t, "")
		hold, tombstone := tombstonedVolumeForTest(t, mgr, xfsStageTestVolume, xfsDeleteTestProjectID)
		sized := readQuotaLog(t, logPath)
		require.NoError(t, os.RemoveAll(tombstone))

		err := mgr.RetryHeldVolumeDelete(t.Context(), hold.stage)
		require.ErrorIs(t, err, ErrVolumeMutationRecoveryPending)
		require.ErrorContains(t, err, "disappeared before its cleanup reached its removal")
		assert.Equal(t, hold.stage, mgr.activeIDs[xfsDeleteTestProjectID], "the project ID stays reserved")
		assert.Equal(t, sized, readQuotaLog(t, logPath), "and its limit is not cleared")
	})

	t.Run("after its own removal", func(t *testing.T) {
		dataPath := t.TempDir()
		mgr := newXfsManagerForTest(dataPath)
		logPath := installXFSQuotaFixture(t, "")
		hold, tombstone := tombstonedVolumeForTest(t, mgr, xfsStageTestVolume, xfsDeleteTestProjectID)
		stage, err := parseXFSDeleteStageName(hold.stage)
		require.NoError(t, err)

		// The removal of the emptied tombstone reports a failure and leaves
		// it in place; the limits are already cleared.
		outcome := mgr.cleanupXFSDeleteStageWith(t.Context(), stage, removeCondemnedXFSEntry,
			func(*os.Root, string) error { return fmt.Errorf("rmdir: %w", os.ErrPermission) })
		require.ErrorIs(t, outcome.result(), ErrVolumeDeleteHeld)
		held, _ := tombstoneForTest(t, mgr, xfsStageTestVolume)
		require.Equal(t, holdReasonStageRemovalFailed, held.reason)
		require.Equal(t, 1, strings.Count(readQuotaLog(t, logPath), xfsLimitClearCmd(xfsDeleteTestProjectID)))
		require.DirExists(t, tombstone)

		require.NoError(t, os.Remove(tombstone))
		require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), hold.stage))
		assert.Empty(t, mgr.activeIDs, "the project ID is released")
		assert.Empty(t, mgr.VolumeDeleteHolds().holds)
		assert.Equal(t, 1, strings.Count(readQuotaLog(t, logPath), xfsLimitClearCmd(xfsDeleteTestProjectID)),
			"the limits are not cleared a second time")
	})
}

// The tombstone gauges count held tombstones only: how many, the disk
// admission counts for them in bytes, and when the oldest was first held. A
// 0.14 delete stage is in none of them.
func TestSampleVolumeDeleteHoldMetricsExportsTheTombstones(t *testing.T) {
	volume, err := parseManagedVolumeName(xfsStageTestVolume)
	require.NoError(t, err)
	older := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	newer := older.Add(time.Hour)
	view := func(stage string, tombstone bool, mb int64, since time.Time) volumeDeleteHoldView {
		return volumeDeleteHoldView{
			volume: volume, stage: stage, tombstone: tombstone,
			phase: holdPhaseResidual, footprintMB: mb, since: since,
		}
	}
	held := map[string]volumeDeleteHoldView{}
	b := &Backend{volumes: &mockVolumeManager{
		VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot { return volumeDeleteHoldSnapshot{holds: held} },
	}}

	b.sampleVolumeDeleteHoldMetrics()
	assert.Zero(t, testutil.ToFloat64(volumeTombstones))
	assert.Zero(t, testutil.ToFloat64(volumeTombstoneBytes))
	assert.Zero(t, testutil.ToFloat64(volumeTombstoneOldestTimestamp), "0 while no tombstone is held")

	held["a"] = view(".fred-xfs-delete-11-64m-"+volume.value(), true, 64, newer)
	held["b"] = view(".fred-xfs-delete-12-128m-"+volume.value(), true, 128, older)
	held[volume.value()] = view(".fred-xfs-delete-13-"+volume.value(), false, 512, older.Add(-time.Hour))
	b.sampleVolumeDeleteHoldMetrics()
	assert.InDelta(t, 2, testutil.ToFloat64(volumeTombstones), 0)
	assert.InDelta(t, 192<<20, testutil.ToFloat64(volumeTombstoneBytes), 0)
	assert.InDelta(t, older.Unix(), testutil.ToFloat64(volumeTombstoneOldestTimestamp), 0)
	assert.InDelta(t, 3, testutil.ToFloat64(volumeDeleteHolds.WithLabelValues(volumeDeleteHoldPhaseResidual)), 0,
		"the phase gauge still counts every hold")

	clear(held)
	b.sampleVolumeDeleteHoldMetrics()
	assert.Zero(t, testutil.ToFloat64(volumeTombstones))
	assert.Zero(t, testutil.ToFloat64(volumeTombstoneOldestTimestamp))
}
