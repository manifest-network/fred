package docker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// devOf returns the st_dev of path (the filesystem it lives on).
func devOf(t *testing.T, path string) uint64 {
	t.Helper()
	var st syscall.Stat_t
	require.NoError(t, syscall.Stat(path, &st))
	return st.Dev
}

// TestResolveMountpoint_ReturnsMountBoundary verifies that resolveMountpoint
// returns a real directory that is a mount boundary: either the filesystem
// root, or a directory whose parent lives on a different device. This is the
// invariant xfs_quota requires of its trailing filesystem argument.
func TestResolveMountpoint_ReturnsMountBoundary(t *testing.T) {
	dir := t.TempDir()

	mp, err := resolveMountpoint(dir)
	require.NoError(t, err)

	// Result must exist and be a genuine path ancestor of the input (or the
	// input itself). filepath.Rel is directory-boundary aware, unlike a raw
	// string prefix which would accept "/tmp" as a "prefix" of "/tmp2/x".
	_, statErr := os.Stat(mp)
	require.NoError(t, statErr, "mountpoint %q does not exist", mp)
	rel, relErr := filepath.Rel(mp, dir)
	require.NoError(t, relErr)
	assert.False(t, strings.HasPrefix(rel, ".."),
		"mountpoint %q is not an ancestor of %q (rel=%q)", mp, dir, rel)

	// Mount-boundary invariant: root, or parent is on a different device.
	if mp != string(os.PathSeparator) {
		parent := filepath.Dir(mp)
		assert.NotEqual(t, devOf(t, mp), devOf(t, parent),
			"resolveMountpoint returned %q whose parent %q is on the SAME device — not a mount boundary", mp, parent)
	}
}

// TestResolveMountpoint_NonexistentLeafWalksUp verifies that a volume_data_path
// that does not exist yet (its subdirectories are created lazily by Create)
// still resolves to the mountpoint of its nearest existing ancestor.
func TestResolveMountpoint_NonexistentLeafWalksUp(t *testing.T) {
	dir := t.TempDir()
	deep := filepath.Join(dir, "does", "not", "exist", "yet")

	got, err := resolveMountpoint(deep)
	require.NoError(t, err)

	want, err := resolveMountpoint(dir)
	require.NoError(t, err)

	assert.Equal(t, want, got,
		"nonexistent leaf should resolve to the same mountpoint as its existing ancestor")
}

// TestResolveMountpoint_Root verifies the root filesystem is its own mountpoint.
func TestResolveMountpoint_Root(t *testing.T) {
	got, err := resolveMountpoint("/")
	require.NoError(t, err)
	assert.Equal(t, "/", got)
}

// TestXfsEnsureQuota_MissingVolumeIsNoop verifies the non-resurrecting property:
// EnsureQuota on a volume that does not exist on disk returns nil WITHOUT running
// any xfs_quota command (so it needs no privilege and can't recreate a volume a
// concurrent deprovision just removed). Runs unprivileged — the missing-path
// branch returns before any exec.
func TestXfsEnsureQuota_MissingVolumeIsNoop(t *testing.T) {
	// Built directly rather than through newVolumeManager: the constructor now verifies that volume_data_path really is on the
	// filesystem it claims (ENG-687), and a t.TempDir() is tmpfs. This test is about
	// EnsureQuota's missing-path branch, not about construction.
	mgr := &xfsVolumeManager{
		dataPath:   t.TempDir(),
		mountPoint: "/",
		logger:     slog.Default(),
		activeIDs:  make(map[uint32]string),
		volumeToID: make(map[string]uint32),
	}
	outcome, err := mgr.EnsureQuota(context.Background(), "fred-550e8400-e29b-41d4-a716-446655440000-app-0", 100)
	require.NoError(t, err, "EnsureQuota on a missing volume must be a no-op")
	assert.Equal(t, volumeQuotaAbsent, outcome, "a missing volume is never reported as applied")
}

// TestNewVolumeManager_XFS_ResolvesMountpoint verifies that constructing the
// xfs manager over a volume_data_path that is a *subdirectory* of the mount
// (the production layout) resolves and stores the containing mount point
// separately from the subdirectory. xfs_quota's filesystem argument must be
// that mount point, not the subdir (ENG-449).
func TestNewVolumeManager_XFS_ResolvesMountpoint(t *testing.T) {
	mount := t.TempDir()
	dataPath := filepath.Join(mount, "volumes") // subdir, like /data/fred/volumes
	require.NoError(t, os.MkdirAll(dataPath, 0700))

	// newVolumeManager now verifies the path is really on the filesystem it is configured
	// as (ENG-687), and a t.TempDir() is tmpfs — so the manager is assembled here the same
	// way the constructor does. What this test pins is the ENG-449 field split, which lives
	// in resolveMountpoint and the struct, not in the probe.
	mount, err := resolveMountpoint(dataPath)
	require.NoError(t, err)
	xm := &xfsVolumeManager{dataPath: dataPath, mountPoint: mount, logger: slog.Default()}

	assert.Equal(t, dataPath, xm.dataPath, "dataPath must stay the configured subdir (volumes live here)")

	want, err := resolveMountpoint(dataPath)
	require.NoError(t, err)
	assert.Equal(t, want, xm.mountPoint, "mountPoint must be the resolved XFS mount")
	assert.NotEqual(t, xm.dataPath, xm.mountPoint,
		"regression (ENG-449): the xfs_quota filesystem arg must differ from the volumes subdir")
}

// TestXfsQuotaArgs_TrailingArgIsMountpoint pins the exact shape of every
// xfs_quota invocation: the trailing filesystem argument is the mount point,
// and per-directory commands name the subdirectory only inside -c. This is the
// unit-level guard for the ENG-449 regression (subdir passed as the fs arg).
func TestXfsQuotaArgs_TrailingArgIsMountpoint(t *testing.T) {
	const mount = "/data/fred"
	const root = "/data/fred/volumes"
	const projID = uint32(1501154529)

	volume, err := parseManagedVolumeName("fred-550e8400-e29b-41d4-a716-446655440000-app-0")
	require.NoError(t, err)
	stage, err := newXFSStageName(projID, volume)
	require.NoError(t, err)
	dir := stage.hostPath(root)
	setup := xfsQuotaArgs(xfsProjectSetupCmd(root, stage), mount)
	assert.Equal(t, mount, setup[len(setup)-1], "project -s: trailing fs arg must be the mount point")
	assert.Contains(t, strings.Join(setup, " "), "project -s -p "+dir,
		"project -s must name the subdir inside -c, not as the fs arg")

	limit := xfsQuotaArgs(xfsLimitCmd(projID, "100m", 262144), mount)
	assert.Equal(t, mount, limit[len(limit)-1], "limit -p: trailing fs arg must be the mount point")
	assert.Contains(t, strings.Join(limit, " "), "limit -p bhard=100m")

	report := xfsQuotaArgs("report -p -b -n -N", mount)
	assert.Equal(t, mount, report[len(report)-1], "report: trailing fs arg must be the mount point")
	assert.Equal(t, "report -p -b -n -N -L 1501154529 -U 1501154529", xfsProjectReportCmd("b", projID))
}

// newXfsManagerForTest builds an xfsVolumeManager over dataPath through the
// production constructor, with a fake attribute reader in place of the kernel
// ioctls — enough to exercise the marker/map logic (resolveProjectID) and the
// Destroy teardown path without any live XFS mount or xfs_quota tooling. Like
// every manager no Backend is starting, a first-time Destroy runs inline under
// its budget.
func newXfsManagerForTest(dataPath string) *xfsVolumeManager {
	mgr := newXFSVolumeManager(dataPath, dataPath, 0, slog.Default())
	mgr.projectAttributes = newFixedXFSProjectAttributes(linuxFSXAttr{XFlags: linuxFSXFlagProjInherit})
	return mgr
}

// heldForTest returns the one held deletion of volume, failing the test when
// there is none or more than one. A tombstone is held under its own name, so
// the deletion is found by the volume it deletes.
func heldForTest(
	t *testing.T,
	mgr interface {
		VolumeDeleteHolds() volumeDeleteHoldSnapshot
	},
	volume string,
) volumeDeleteHoldView {
	t.Helper()
	var found []volumeDeleteHoldView
	for _, hold := range mgr.VolumeDeleteHolds().holds {
		if hold.volume.value() == volume {
			found = append(found, hold)
		}
	}
	require.Len(t, found, 1, "volume %s must have exactly one held deletion", volume)
	return found[0]
}

// tombstoneForTest returns the held tombstone of volume and its path on disk.
func tombstoneForTest(t *testing.T, mgr *xfsVolumeManager, volume string) (volumeDeleteHoldView, string) {
	t.Helper()
	hold := heldForTest(t, mgr, volume)
	require.True(t, hold.tombstone, "the deletion of %s must be a tombstone", volume)
	return hold, filepath.Join(mgr.dataPath, hold.stage)
}

func installLoggingXFSQuota(t *testing.T) string {
	t.Helper()
	binDir := t.TempDir()
	logPath := filepath.Join(t.TempDir(), "xfs-quota.log")
	fakeQuota := filepath.Join(binDir, "xfs_quota")
	require.NoError(t, os.WriteFile(fakeQuota, []byte(`#!/bin/sh
printf '%s\n' "$*" >> "$FRED_TEST_XFS_LOG"
`), 0o700))
	t.Setenv("PATH", binDir)
	t.Setenv("FRED_TEST_XFS_LOG", logPath)
	return logPath
}

func TestXFSCreateExistingRepairsOnlyRootBeforeApplyingLimit(t *testing.T) {
	dataPath := t.TempDir()
	const (
		name   = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
		projID = uint32(4242)
	)
	dir := filepath.Join(dataPath, name)
	require.NoError(t, os.Mkdir(dir, 0o700))
	require.NoError(t, writeProjectIDFile(dir, projID))

	binDir := t.TempDir()
	logPath := filepath.Join(t.TempDir(), "xfs-quota.log")
	fakeQuota := filepath.Join(binDir, "xfs_quota")
	require.NoError(t, os.WriteFile(fakeQuota, []byte(`#!/bin/sh
printf '%s\n' "$*" >> "$FRED_TEST_XFS_LOG"
`), 0o700))
	t.Setenv("PATH", binDir)
	t.Setenv("FRED_TEST_XFS_LOG", logPath)
	mgr := newXfsManagerForTest(dataPath)
	var repairLog bytes.Buffer
	mgr.logger = slog.New(slog.NewTextHandler(&repairLog, nil))
	var reads, writes int
	mgr.projectAttributes = xfsProjectAttributeFuncs{
		read: func(root *os.Root) (linuxFSXAttr, error) {
			reads++
			if reads == 1 {
				return linuxFSXAttr{}, nil
			}
			return linuxFSXAttr{ProjectID: projID, XFlags: linuxFSXFlagProjInherit}, nil
		},
		set: func(root *os.Root, id uint32) error {
			writes++
			marker, err := readProjectIDFileInVolumeRoot(root)
			require.NoError(t, err)
			require.Equal(t, projID, marker)
			require.Equal(t, projID, id)
			require.NoFileExists(t, logPath, "root repair must precede quota mutation")
			return nil
		},
	}

	hostPath, created, err := mgr.Create(t.Context(), name, 100)
	require.NoError(t, err)
	assert.False(t, created)
	assert.Equal(t, dir, hostPath)
	commands, err := os.ReadFile(logPath)
	require.NoError(t, err)
	logText := string(commands)
	assert.NotContains(t, logText, "project -s", "even -d 0 traverses the tree with nftw")
	assert.Contains(t, logText, "limit -p bhard=100m")
	assert.Equal(t, 1, writes)
	assert.Equal(t, 2, reads, "root repair must be verified before reusing storage")
	assert.Contains(t, repairLog.String(), "repaired xfs volume root project attributes")
	assert.Contains(t, repairLog.String(), "descendants require offline verification")
	assert.Contains(t, repairLog.String(), "previous_project_id=0")
	assert.Contains(t, repairLog.String(), "project_id=4242")
}

func installChurningXFSQuota(t *testing.T) string {
	t.Helper()
	logPath := installLoggingXFSQuota(t)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("PATH"), "xfs_quota"), []byte(`#!/bin/sh
printf '%s\n' "$*" >> "$FRED_TEST_XFS_LOG"
case "$*" in
  *"project -s"*) printf '%s\n' 'simulated FTW_NS from tenant file churn' >&2; exit 1 ;;
esac
`), 0o700))
	return logPath
}

func TestXFSQuotaTaggedRootSkipsTenantWalk(t *testing.T) {
	for _, operation := range []string{"ensure", "reuse"} {
		t.Run(operation, func(t *testing.T) {
			dataPath := t.TempDir()
			const (
				name   = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
				projID = uint32(4242)
			)
			dir := filepath.Join(dataPath, name)
			require.NoError(t, os.Mkdir(dir, 0o700))
			require.NoError(t, writeProjectIDFile(dir, projID))
			logPath := installChurningXFSQuota(t)
			mgr := newXfsManagerForTest(dataPath)
			var reads int
			mgr.projectAttributes = xfsProjectAttributeReaderFunc(func(root *os.Root) (linuxFSXAttr, error) {
				reads++
				id, err := readProjectIDFileInVolumeRoot(root)
				require.NoError(t, err)
				require.Equal(t, projID, id, "attributes must be read from the attested volume root")
				return linuxFSXAttr{ProjectID: projID, XFlags: linuxFSXFlagProjInherit}, nil
			})
			if operation == "ensure" {
				require.NoError(t, ensureQuotaErr(mgr.EnsureQuota(t.Context(), name, 100)))
			} else {
				hostPath, created, err := mgr.Create(t.Context(), name, 100)
				require.NoError(t, err)
				assert.False(t, created)
				assert.Equal(t, dir, hostPath)
			}
			commands, err := os.ReadFile(logPath)
			require.NoError(t, err)
			assert.NotContains(t, string(commands), "project -s")
			assert.Contains(t, string(commands), xfsLimitCmd(projID, "100m", inodeHardFloor))
			assert.Equal(t, 1, reads)
		})
	}
}

func TestXFSQuotaRootRepairFailsClosed(t *testing.T) {
	const projID = uint32(4242)
	readFailure := errors.New("simulated project attribute ioctl failure")
	tests := []struct {
		name       string
		before     linuxFSXAttr
		after      linuxFSXAttr
		readErr    error
		verifyErr  error
		setupFails bool
		wantError  string
	}{
		{
			name:      "read failure",
			readErr:   readFailure,
			wantError: "read xfs root project attributes",
		},
		{
			name:   "wrong ID is repaired",
			before: linuxFSXAttr{ProjectID: 99, XFlags: linuxFSXFlagProjInherit},
			after:  linuxFSXAttr{ProjectID: projID, XFlags: linuxFSXFlagProjInherit},
		},
		{
			name:   "missing inheritance is repaired",
			before: linuxFSXAttr{ProjectID: projID},
			after:  linuxFSXAttr{ProjectID: projID, XFlags: linuxFSXFlagProjInherit},
		},
		{
			name:       "setup failure",
			setupFails: true,
			wantError:  "root project setup",
		},
		{
			name:      "verification failure",
			verifyErr: readFailure,
			wantError: "verify xfs root project attributes",
		},
		{
			name:      "setup left wrong ID",
			after:     linuxFSXAttr{ProjectID: 99, XFlags: linuxFSXFlagProjInherit},
			wantError: "did not establish project",
		},
		{
			name:      "setup left missing inheritance",
			after:     linuxFSXAttr{ProjectID: projID},
			wantError: "did not establish project",
		},
	}
	for _, operation := range []string{"ensure", "reuse"} {
		for _, tc := range tests {
			t.Run(operation+"/"+tc.name, func(t *testing.T) {
				const name = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
				dataPath := t.TempDir()
				dir := filepath.Join(dataPath, name)
				require.NoError(t, os.Mkdir(dir, 0o700))
				require.NoError(t, writeProjectIDFile(dir, projID))
				logPath := installChurningXFSQuota(t)
				mgr := newXfsManagerForTest(dataPath)
				var repairLog bytes.Buffer
				mgr.logger = slog.New(slog.NewTextHandler(&repairLog, nil))
				var reads, writes int
				mgr.projectAttributes = xfsProjectAttributeFuncs{
					read: func(*os.Root) (linuxFSXAttr, error) {
						reads++
						if reads == 1 {
							return tc.before, tc.readErr
						}
						return tc.after, tc.verifyErr
					},
					set: func(root *os.Root, id uint32) error {
						writes++
						require.Equal(t, projID, id)
						if tc.setupFails {
							return syscall.EPERM
						}
						return nil
					},
				}
				var err error
				if operation == "ensure" {
					_, err = mgr.EnsureQuota(t.Context(), name, 100)
				} else {
					_, _, err = mgr.Create(t.Context(), name, 100)
				}
				if tc.wantError != "" {
					require.ErrorContains(t, err, tc.wantError)
				} else {
					require.NoError(t, err)
				}
				if tc.wantError != "" {
					assert.NotContains(t, repairLog.String(), "repaired xfs volume root project attributes")
				} else {
					assert.Contains(t, repairLog.String(), "repaired xfs volume root project attributes")
				}
				if tc.readErr != nil {
					assert.Zero(t, writes)
					assert.NoFileExists(t, logPath, "unknown root association must not reach quota mutation")
					return
				}
				assert.Equal(t, 1, writes)
				if tc.wantError != "" {
					assert.NoFileExists(t, logPath, "unverified repair must not reach quota limits")
				} else {
					commands, err := os.ReadFile(logPath)
					require.NoError(t, err)
					assert.NotContains(t, string(commands), "project -s", "root repair must never enumerate descendants")
					assert.Contains(t, string(commands), xfsLimitCmd(projID, "100m", inodeHardFloor))
				}
			})
		}
	}
}

func TestXFSCreateEEXISTNeverGrantsCleanupAuthority(t *testing.T) {
	dataPath := t.TempDir()
	const name = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	dirPath := filepath.Join(dataPath, name)
	sentinelPath := filepath.Join(dirPath, "racer-owned")
	require.NoError(t, os.Mkdir(dirPath, 0o700))
	require.NoError(t, os.WriteFile(sentinelPath, []byte("keep"), 0o600))
	mgr := newXfsManagerForTest(dataPath)

	logPath := installLoggingXFSQuota(t)
	_, _, err := mgr.Create(t.Context(), name, 100)
	require.ErrorContains(t, err, "project ID marker")
	assert.FileExists(t, sentinelPath, "an EEXIST loser must not remove the racer's directory")
	assert.NoFileExists(t, filepath.Join(dirPath, projectIDFile), "an EEXIST loser must not retag the racer's directory")
	assert.NoFileExists(t, logPath, "unverified EEXIST must not reach xfs_quota")
	assert.Empty(t, mgr.activeIDs)
	assert.Empty(t, mgr.volumeToID)
}

func TestXFSCreateAssignmentFailurePreservesPreexistingAuthority(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	const (
		name      = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
		otherName = "fred-550e8400-e29b-41d4-a716-446655440000-app-1"
		projID    = uint32(4242)
	)
	// Deliberately inconsistent preexisting evidence makes reservation fail.
	// The fresh directory belongs to this call, but neither map entry does.
	mgr.volumeToID[name] = projID
	mgr.activeIDs[projID] = otherName

	_, _, err := mgr.Create(t.Context(), name, 100)
	require.ErrorContains(t, err, "project ID maps are inconsistent")
	assert.NoDirExists(t, filepath.Join(dataPath, name), "the definitely-created directory may be compensated")
	assert.Equal(t, projID, mgr.volumeToID[name], "preexisting reverse authority must survive compensation")
	assert.Equal(t, otherName, mgr.activeIDs[projID], "preexisting forward authority must survive compensation")
}

func TestXFSDurableStageCleanupRetainsProjectIDUntilRemoval(t *testing.T) {
	dataPath := t.TempDir()
	const name = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	volumeID, err := parseManagedVolumeName(name)
	require.NoError(t, err)
	mgr := newXfsManagerForTest(dataPath)
	reservedID, createdProjectID, err := mgr.reserveProjectIDWith(t.Context(), name, noQuotaRecord)
	require.NoError(t, err)
	require.NotNil(t, createdProjectID)
	stage, err := newXFSStageName(reservedID, volumeID)
	require.NoError(t, err)
	creationRoot, parent, err := openXFSRootCapabilities(dataPath)
	require.NoError(t, err)
	createdStage, err := createXFSStageDirectory(creationRoot, stage)
	require.NoError(t, err)
	require.NotNil(t, createdStage)
	require.NoError(t, parent.Sync())
	require.NoError(t, mgr.rememberDurableStage(stage))
	require.NoError(t, ensureXFSStageMarker(creationRoot, stage))
	require.NoError(t, creationRoot.Close())
	require.NoError(t, parent.Close())

	t.Setenv("PATH", t.TempDir())
	err = mgr.cleanupXFSStage(t.Context(), stage)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	assert.Equal(t, reservedID, mgr.volumeToID[name], "failed cleanup must retain the reverse reservation")
	assert.Equal(t, name, mgr.activeIDs[reservedID], "failed cleanup must retain the forward reservation")
	assert.DirExists(t, stage.hostPath(dataPath))

	installLoggingXFSQuota(t)
	require.NoError(t, mgr.cleanupXFSStage(t.Context(), stage))
	assert.NotContains(t, mgr.volumeToID, name)
	assert.NotContains(t, mgr.activeIDs, reservedID)
	assert.NoDirExists(t, stage.hostPath(dataPath))
}

func resolveProjectIDForTest(t *testing.T, mgr *xfsVolumeManager, id string) (uint32, bool) {
	t.Helper()
	volumeID, err := parseManagedVolumeName(id)
	require.NoError(t, err)
	root, err := os.OpenRoot(mgr.dataPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close() })
	return mgr.resolveProjectID(root, volumeID)
}

// TestResolveProjectID_UsesMarkerFile pins the ENG-459 resolution rule: the
// on-disk .fred-project-id marker (the authoritative record of the projID that was
// actually tagged + limited, and the only source that survives a restart) is used
// when no live map contradicts it. Resolving via the marker — never by recomputing crc32(id) — is
// required because assignProjectID's collision-probe can make the derived candidate
// differ from the assigned id, so a recompute-based clear could zero the wrong project.
func TestResolveProjectID_UsesMarkerFile(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)

	const id = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	dir := filepath.Join(dataPath, id)
	require.NoError(t, os.MkdirAll(dir, 0700))
	require.NoError(t, writeProjectIDFile(dir, 4242))

	got, ok := resolveProjectIDForTest(t, mgr, id)
	require.True(t, ok)
	assert.Equal(t, uint32(4242), got, "the on-disk marker is authoritative over the in-memory map")
}

// TestResolveProjectID_FallsBackToMapWhenNoMarker covers a volume whose directory
// (and marker) is already gone but which the live process still tracks in-memory —
// the projID is still resolvable so its quota can be cleared.
func TestResolveProjectID_FallsBackToMapWhenNoMarker(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)

	const id = "fred-550e8400-e29b-41d4-a716-446655440000-app-0" // no directory / marker on disk
	mgr.activeIDs[777] = id
	mgr.volumeToID[id] = 777

	got, ok := resolveProjectIDForTest(t, mgr, id)
	require.True(t, ok)
	assert.Equal(t, uint32(777), got)
}

// TestResolveProjectID_NotFoundWhenNeitherKnows covers the idempotent re-Destroy /
// never-created case: neither the marker nor the map knows the id, so there is no
// projID to clear (the caller skips the clear).
func TestResolveProjectID_NotFoundWhenNeitherKnows(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)

	_, ok := resolveProjectIDForTest(t, mgr, "fred-550e8400-e29b-41d4-a716-446655440000-app-0")
	assert.False(t, ok, "an already-cleared / never-created volume resolves to no projID")
}

// TestResolveProjectID_RejectsZeroMarker guards project ID 0 (XFS's reserved
// default project): a corrupt/hostile marker reading "0" must NOT resolve, so
// Destroy can never reset the default project's limits.
func TestResolveProjectID_RejectsZeroMarker(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)

	const id = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	dir := filepath.Join(dataPath, id)
	require.NoError(t, os.MkdirAll(dir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, projectIDFile), []byte("0"), 0o600))

	_, ok := resolveProjectIDForTest(t, mgr, id)
	assert.False(t, ok, "project ID 0 (reserved default project) must never resolve")
}

func TestXFSVolumeManagerRejectsDefaultProjectMarkerBeforeMutation(t *testing.T) {
	t.Parallel()

	dataPath := t.TempDir()
	const id = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	dir := filepath.Join(dataPath, id)
	require.NoError(t, os.Mkdir(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, projectIDFile), []byte("0"), 0o600))
	mgr := newXfsManagerForTest(dataPath)

	_, _, err := mgr.Create(context.Background(), id, 100)
	require.ErrorContains(t, err, "project ID 0 is reserved")
	require.ErrorContains(t, ensureQuotaErr(mgr.EnsureQuota(context.Background(), id, 100)), "project ID 0 is reserved")
	require.ErrorContains(t, mgr.loadProjectIDs(), "project ID 0 is reserved")
	assert.Empty(t, mgr.volumeToID)
	assert.Empty(t, mgr.activeIDs)
}

func TestXFSVolumeManagerAttestsRealDirectoryAndNonzeroMarker(t *testing.T) {
	t.Parallel()

	rootPath := t.TempDir()
	name := canonicalVolumeName("550e8400-e29b-41d4-a716-446655440000", "app", 0)
	dirPath := filepath.Join(rootPath, name)
	require.NoError(t, os.Mkdir(dirPath, 0o700))
	require.NoError(t, writeProjectIDFile(dirPath, 4242))
	managedName, err := parseManagedVolumeName(name)
	require.NoError(t, err)
	mgr := newXfsManagerForTest(rootPath)

	require.NoError(t, mgr.AttestManagedVolume(t.Context(), managedName))
	require.NoError(t, os.WriteFile(filepath.Join(dirPath, projectIDFile), []byte("0"), 0o600))
	require.ErrorContains(t, mgr.AttestManagedVolume(t.Context(), managedName), "project ID 0 is reserved")
}

// TestResolveProjectID_SkipsOnUnreadableMarker verifies that a marker that EXISTS
// but is unreadable/corrupt (not ErrNotExist) makes resolveProjectID skip rather
// than fall back to the in-memory map — the marker is authoritative, so guessing a
// possibly-wrong project when it is present-but-corrupt could clear a foreign one.
func TestResolveProjectID_SkipsOnUnreadableMarker(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)

	const id = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	dir := filepath.Join(dataPath, id)
	require.NoError(t, os.MkdirAll(dir, 0700))
	// A present-but-corrupt marker (unparseable content); the map even knows a projID.
	require.NoError(t, os.WriteFile(filepath.Join(dir, projectIDFile), []byte("not-a-number"), 0600))
	mgr.volumeToID[id] = 555

	_, ok := resolveProjectIDForTest(t, mgr, id)
	assert.False(t, ok, "a present-but-corrupt marker must skip the clear, not fall back to the map")
}

func TestProjectIDMarker_RejectsCrossVolumeSymlink(t *testing.T) {
	t.Parallel()

	dataPath := t.TempDir()
	const sourceName = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	const targetName = "fred-550e8400-e29b-41d4-a716-446655440000-app-1"
	sourceDir := filepath.Join(dataPath, sourceName)
	targetDir := filepath.Join(dataPath, targetName)
	require.NoError(t, os.Mkdir(sourceDir, 0o700))
	require.NoError(t, os.Mkdir(targetDir, 0o700))
	require.NoError(t, writeProjectIDFile(targetDir, 4242))
	require.NoError(t, os.Symlink(filepath.Join("..", targetName, projectIDFile), filepath.Join(sourceDir, projectIDFile)))

	root, err := os.OpenRoot(dataPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close() })
	source, err := parseManagedVolumeName(sourceName)
	require.NoError(t, err)

	_, err = readProjectIDFileAtRoot(root, source)
	require.Error(t, err)
	assert.ErrorContains(t, err, "not a regular file")
	err = writeProjectIDFileAtRoot(root, source, 9999)
	require.Error(t, err, "exclusive no-follow creation must reject a pre-existing marker symlink")

	got, err := readProjectIDFile(targetDir)
	require.NoError(t, err)
	assert.Equal(t, uint32(4242), got, "a foreign volume's marker must remain untouched")
}

// TestDestroy_QuotaClearFailure_RetainsTypedTombstoneAndCounts pins the
// deletion's crash window after its content is gone. The tombstone stays
// named until its dquot is definitely clear, so an xfs_quota failure is
// retryable after restart rather than leaking the collision-probed project ID.
func TestDestroy_QuotaClearFailure_RetainsTypedTombstoneAndCounts(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)

	const id = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	dir := filepath.Join(dataPath, id)
	require.NoError(t, os.MkdirAll(dir, 0700))
	require.NoError(t, writeProjectIDFile(dir, 4242))

	// Let both zero-usage proofs succeed, then fail only the dquot clear.
	binDir := t.TempDir()
	fakeQuota := filepath.Join(binDir, "xfs_quota")
	require.NoError(t, os.WriteFile(fakeQuota, []byte(`#!/bin/sh
case "$*" in
  *"bhard=0 bsoft=0 ihard=0 isoft=0"*) exit 19 ;;
esac
`), 0o700))
	t.Setenv("PATH", binDir)

	before := testutil.ToFloat64(volumeQuotaClearFailedTotal)
	// The rename committed the deletion, so the failed clear settles the
	// caller; the tombstone keeps the project ID reserved.
	require.NoError(t, mgr.Destroy(context.Background(), id))

	assert.NoDirExists(t, dir, "tenant bytes must no longer remain under the live volume name")
	hold, tombstone := tombstoneForTest(t, mgr, id)
	assert.DirExists(t, tombstone, "failed clear must retain durable delete authority")
	entries, readErr := os.ReadDir(tombstone)
	require.NoError(t, readErr)
	assert.Empty(t, entries, "all tenant bytes are gone before quota clear is attempted")
	assert.Equal(t, before+1, testutil.ToFloat64(volumeQuotaClearFailedTotal),
		"a clear failure must be recorded on the leak counter")
	assert.Equal(t, hold.stage, mgr.activeIDs[4242], "the project ID must remain reserved, by the tombstone, for retry")
	assert.NotContains(t, mgr.volumeToID, id, "the volume's name owns no project any more")
	assert.True(t, hold.phase == holdPhaseResidual)
	assert.Equal(t, holdReasonQuotaClearFailed, hold.reason)

	// A crash here loses every in-memory map after the tenant tree is gone but
	// before quota clear. The tombstone must independently rebuild authority
	// and make the idempotent clear/removal retry possible.
	restarted := newXfsManagerForTest(dataPath)
	require.NoError(t, restarted.loadProjectIDs())
	installLoggingXFSQuota(t)
	require.NoError(t, restarted.RecoverInterruptedVolumeMutations(t.Context()))
	recovered, _ := tombstoneForTest(t, restarted, id)
	assert.Equal(t, hold.stage, recovered.stage)
	require.NoError(t, restarted.RetryHeldVolumeDelete(t.Context(), recovered.stage))
	assert.NoDirExists(t, tombstone)
	assert.Empty(t, restarted.activeIDs)
	assert.Empty(t, restarted.volumeToID)
}

// A Destroy whose caller has already stopped commits nothing: the volume
// keeps its name. One whose caller stops after the rename leaves a tombstone
// that is counted and settles its caller, and the hold executor's retry
// finishes it, quota clear included.
func TestXFSDestroyStopsWithItsCallerAndTheRetryFinishes(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	const (
		name   = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
		projID = uint32(4242)
	)
	dirPath := filepath.Join(dataPath, name)
	require.NoError(t, os.Mkdir(dirPath, 0o700))
	require.NoError(t, writeProjectIDFile(dirPath, projID))
	logPath := installLoggingXFSQuota(t)

	stopped, cancelStopped := context.WithCancel(context.Background())
	cancelStopped()
	err := mgr.Destroy(stopped, name)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	assert.DirExists(t, dirPath, "a deletion its caller stopped before the rename commits nothing")
	assert.Empty(t, mgr.VolumeDeleteHolds().holds)

	// The caller stops while the first attempt runs, right after the rename.
	attributes := newFixedXFSProjectAttributes(linuxFSXAttr{XFlags: linuxFSXFlagProjInherit})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mgr.projectAttributes = xfsProjectAttributeFuncs{
		read: attributes.ReadProjectAttributes,
		set:  attributes.SetProjectID,
		detachRoot: func(root *os.Root) error {
			cancel()
			return attributes.DetachTombstoneRoot(root)
		},
	}
	require.NoError(t, mgr.Destroy(ctx, name), "the rename committed the deletion")
	hold, tombstone := tombstoneForTest(t, mgr, name)
	assert.Equal(t, holdReasonStopped, hold.reason)
	assert.True(t, hold.phase == holdPhaseResidual, "a tombstone is counted from its first record")
	assert.False(t, time.Now().Before(hold.nextAttempt), "a stopped attempt stays due")
	assert.NoDirExists(t, dirPath)
	assert.FileExists(t, filepath.Join(tombstone, projectIDFile), "a stopped attempt removes nothing more")

	require.NoError(t, mgr.RetryHeldVolumeDelete(t.Context(), hold.stage))
	assert.NoDirExists(t, tombstone)
	commands, err := os.ReadFile(logPath)
	require.NoError(t, err)
	assert.Contains(t, string(commands), xfsLimitClearCmd(projID))
	assert.Empty(t, mgr.VolumeDeleteHolds().holds)
}

func TestXFSRejectsForeignProjectIDAuthorityBeforeQuotaMutation(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	const (
		victimName = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
		ownerName  = "fred-550e8400-e29b-41d4-a716-446655440000-app-1"
		projID     = uint32(4242)
	)
	victimDir := filepath.Join(dataPath, victimName)
	sentinelPath := filepath.Join(victimDir, "tenant-data")
	require.NoError(t, os.Mkdir(victimDir, 0o700))
	require.NoError(t, writeProjectIDFile(victimDir, projID))
	require.NoError(t, os.WriteFile(sentinelPath, []byte("keep"), 0o600))
	mgr.mu.Lock()
	registerErr := mgr.registerProjectIDLocked(ownerName, projID)
	mgr.mu.Unlock()
	require.NoError(t, registerErr)
	logPath := installLoggingXFSQuota(t)

	_, _, err := mgr.Create(t.Context(), victimName, 100)
	require.ErrorContains(t, err, "already registered to volume")
	require.ErrorContains(t, ensureQuotaErr(mgr.EnsureQuota(t.Context(), victimName, 100)), "already registered to volume")
	require.ErrorContains(t, mgr.Destroy(t.Context(), victimName), "project ID authority conflicts")

	assert.NoFileExists(t, logPath, "foreign project authority must be rejected before xfs_quota")
	assert.FileExists(t, sentinelPath, "conflicting authority must not authorize recursive deletion")
	assert.Equal(t, ownerName, mgr.activeIDs[projID])
	assert.Equal(t, projID, mgr.volumeToID[ownerName])
	assert.NotContains(t, mgr.volumeToID, victimName)
}

func TestDestroy_RejectsTraversalBeforeFilesystemAccess(t *testing.T) {
	t.Parallel()

	parent := t.TempDir()
	dataPath := filepath.Join(parent, "volumes")
	require.NoError(t, os.Mkdir(dataPath, 0o700))
	victimDir := filepath.Join(parent, "victim")
	require.NoError(t, os.Mkdir(victimDir, 0o700))
	victim := filepath.Join(victimDir, "tenant-data")
	require.NoError(t, os.WriteFile(victim, []byte("keep"), 0o600))

	mgr := newXfsManagerForTest(dataPath)
	err := mgr.Destroy(context.Background(), filepath.Join("..", filepath.Base(victimDir)))
	require.Error(t, err)
	assert.ErrorContains(t, err, "validate xfs volume ID for destroy")
	assert.FileExists(t, victim, "an invalid volume ID must not reach recursive deletion")
}

// TestDestroy_RemoveAllFailure_KeepsQuotaAndTheTombstone pins the ordering
// invariant: the quota limit is cleared only AFTER every child of the
// tombstone is removed. A partial failure retains the tombstone, its bytes,
// its limit and its project ID, and the deletion stays committed and counted.
func TestDestroy_RemoveAllFailure_KeepsQuotaAndTheTombstone(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root bypasses directory permissions, so recursive removal would not fail")
	}
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)

	const id = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	const projID = uint32(4242)
	dir := filepath.Join(dataPath, id)
	require.NoError(t, os.MkdirAll(dir, 0700))
	require.NoError(t, writeProjectIDFile(dir, projID))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "data.bin"), []byte("x"), 0600))
	mgr.activeIDs[projID] = id
	mgr.volumeToID[id] = projID
	// Make the volume dir non-writable so its contents cannot be unlinked -> the removal fails.
	require.NoError(t, os.Chmod(dir, 0500))
	t.Cleanup(func() { _ = os.Chmod(dir, 0700) }) // let t.TempDir cleanup remove the tree

	logPath := installLoggingXFSQuota(t)
	before := testutil.ToFloat64(volumeQuotaClearFailedTotal)

	err := mgr.Destroy(context.Background(), id)
	require.NoError(t, err, "the rename committed the deletion; what its cleanup could not remove is the executor's")
	hold, tombstone := tombstoneForTest(t, mgr, id)
	t.Cleanup(func() { _ = os.Chmod(tombstone, 0700) })
	assert.Equal(t, holdReasonUndeletable, hold.reason)
	assert.True(t, hold.phase == holdPhaseResidual, "a tombstone is counted while its bytes remain")
	assert.NoDirExists(t, dir, "the volume's name is free")
	assert.FileExists(t, filepath.Join(tombstone, "data.bin"), "a partial removal retains the tombstone for an exact retry")
	assert.Equal(t, before, testutil.ToFloat64(volumeQuotaClearFailedTotal),
		"the quota limit must be left intact (clear not attempted) while the bytes survive")
	commands, readErr := os.ReadFile(logPath)
	if !errors.Is(readErr, os.ErrNotExist) {
		require.NoError(t, readErr)
	}
	assert.NotContains(t, string(commands), xfsLimitClearCmd(projID),
		"partial recursive deletion must not reach dquot clear")

	// The project ID must stay reserved, now by the tombstone: it must not be
	// reallocated while the inodes exist. The volume's name owns none.
	mgr.mu.Lock()
	_, stillMapped := mgr.volumeToID[id]
	owner := mgr.activeIDs[projID]
	mgr.mu.Unlock()
	assert.False(t, stillMapped, "the volume's name owns no project after its rename")
	assert.Equal(t, hold.stage, owner, "the projID must stay reserved in activeIDs (no premature reallocation)")
}

func TestInodeHardLimit(t *testing.T) {
	cases := []struct {
		name   string
		sizeMB int64
		minAvg int64
		want   int64
	}{
		{"small SKU, default ratio", 30720, 1024, 31457280},
		{"nano SKU, default ratio", 15360, 1024, 15728640},
		{"xlarge SKU, no overflow", 245760, 1024, 251658240},
		{"minAvg 0 uses default 1024", 30720, 0, 31457280},
		{"negative minAvg uses default", 30720, -5, 31457280},
		{"minAvg 2048 halves the ceiling", 30720, 2048, 15728640},
		{"ephemeral 64MB floored", 64, 1024, 262144}, // raw 65536 < floor
		{"sizeMB 0 floored", 0, 1024, 262144},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, inodeHardLimit(tc.sizeMB, tc.minAvg))
		})
	}
}

func TestXfsLimitCmd_IncludesIhard(t *testing.T) {
	assert.Equal(t, "limit -p bhard=30720m ihard=31457280 42", xfsLimitCmd(42, "30720m", 31457280))
}

func TestXfsLimitClearCmd_ClearsIhard(t *testing.T) {
	assert.Equal(t, "limit -p bhard=0 bsoft=0 ihard=0 isoft=0 42", xfsLimitClearCmd(42))
}
