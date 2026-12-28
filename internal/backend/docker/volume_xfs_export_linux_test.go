package docker

import (
	"context"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
)

func TestStoppedUsageExactBoundaries(t *testing.T) {
	v := selectedQuotaInstance(t).instanceVolume
	limit := uint64(v.bookedDiskBytes / xfsQuotaBasicBlock)
	count := uint64(v.bookedInodes)
	base := linuxProjectQuota{version: 1, flags: xfsProjectFlag, id: 52, blockCount: limit, blockHard: 4 * limit, inodeCount: count, inodeHard: 4 * count}
	used, err := base.stoppedUsage(v)
	require.NoError(t, err)
	require.Equal(t, v.bookedDiskBytes, used)
	for name, change := range map[string]func(*linuxProjectQuota){
		"unknown":            func(q *linuxProjectQuota) { q.version = 0 },
		"default":            func(q *linuxProjectQuota) { q.id = 0 },
		"other quota":        func(q *linuxProjectQuota) { q.flags = 0 },
		"no marker":          func(q *linuxProjectQuota) { q.inodeCount = 1 },
		"realtime":           func(q *linuxProjectQuota) { q.realtimeCount = 1 },
		"unlimited blocks":   func(q *linuxProjectQuota) { q.blockHard = 0 },
		"unlimited inodes":   func(q *linuxProjectQuota) { q.inodeHard = 0 },
		"source over blocks": func(q *linuxProjectQuota) { q.blockHard = q.blockCount - 1 },
		"source over inodes": func(q *linuxProjectQuota) { q.inodeHard = q.inodeCount - 1 },
	} {
		t.Run(name, func(t *testing.T) {
			q := base
			change(&q)
			used, err := q.stoppedUsage(v)
			require.ErrorIs(t, err, errExportStorage)
			require.Zero(t, used)
		})
	}
	q := base
	q.inodeCount++
	_, err = q.stoppedUsage(v)
	require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
	q = base
	q.blockHard = math.MaxUint64
	q.blockCount = math.MaxInt64/xfsQuotaBasicBlock + 1
	_, err = q.stoppedUsage(v)
	require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
}

func TestStoppedQuotaRefusalAcrossTiers(t *testing.T) {
	for _, size := range []int64{30, 120, 240} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			f := migrationFitCase(t)
			f.profiles[0].DiskMB = size * 1024
			layout := f.plan(t)
			seen := 0
			got, err := layout.measureStopped(t.Context(), func(context.Context, string) (int64, error) {
				seen++
				if seen == 2 {
					return 0, fmt.Errorf("local /hidden/project/52: %w", backend.ErrDemoteDataExceedsTier)
				}
				return 0, nil
			})
			require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
			require.ErrorContains(t, err, "instance 1")
			require.NotContains(t, err.Error(), "hidden")
			require.Zero(t, got)
		})
	}
}

func TestExportStorageNoAuthority(t *testing.T) {
	var r *retainedReservation
	use := func(heldExport) error { t.Fatal("empty storage authority"); return nil }
	for _, x := range []*retainedReservation{r, {}} {
		require.ErrorIs(t, x.measureSource(t.Context(), transferPlan{}, migration.Transfer{}, use), errExportStorage)
	}
	require.ErrorIs(t, (heldExport{}).recheckSourceFiles(t.Context()), errExportStorage)
}

func TestExportStorageNeedsReservationBeforeFit(t *testing.T) {
	f := migrationFitCase(t)
	f.profiles[0].DiskMB = 4
	planned := planWithFitCase(t, f)
	plan, err := planned.layout()
	require.NoError(t, err)
	scope := planned.scope(t)
	released := &reservedVolumeSet{lifetime: new(volumeReservationLifetime)}
	released.release()
	volumes := plan.plannedLayout.volumes()
	require.Len(t, volumes, 2)
	first, last := volumes[0].retainedInstanceName, volumes[1].retainedInstanceName
	a, b := fsidentity.Identity{Device: 37, Inode: 5}, fsidentity.Identity{Device: 37, Inode: 7}
	owner := new(volumeAccessCoordinator)
	live, err := owner.reserve(t.Context(), []fsidentity.Identity{a, b})
	require.NoError(t, err)
	defer live.release()
	partial := *live
	partial.entries = maps.Clone(live.entries)
	delete(partial.entries, b)
	empty := *live
	empty.entries = nil
	names := map[managedVolumeName]fsidentity.Identity{first: a, last: b}
	for reason, reserved := range map[string]*managedVolumeReservation{
		"nil":              nil,
		"missing-set":      {},
		"missing-lifetime": {reservation: &reservedVolumeSet{}},
		"released":         {reservation: released},
		"missing-name":     {reservation: live, identities: map[managedVolumeName]fsidentity.Identity{first: a}},
		"absent":           {reservation: live, identities: map[managedVolumeName]fsidentity.Identity{first: a, last: {}}},
		"alias":            {reservation: live, identities: map[managedVolumeName]fsidentity.Identity{first: a, last: a}},
		"other-directory":  {reservation: live, identities: map[managedVolumeName]fsidentity.Identity{first: a, last: {Device: b.Device, Inode: b.Inode + 1}}},
		"missing-entry":    {reservation: &partial, identities: names},
		"no-entries":       {reservation: &empty, identities: names},
	} {
		t.Run(reason, func(t *testing.T) {
			r := retainedReservation{
				retainedManager: &xfsVolumeManager{},
				reservedRoots:   reserved,
				inspectGrant:    func(context.Context) error { t.Fatal("inspected without reservation"); return nil },
			}
			err := r.measureSource(t.Context(), plan, scope, func(heldExport) error { t.Fatal("used invalid reservation"); return nil })
			require.ErrorIs(t, err, errExportStorage)
			require.NotErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
		})
	}
}

func TestTransferMountPinChecks(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, projectIDFile)
	require.NoError(t, os.WriteFile(marker, []byte("52"), 0o600))
	parent, err := os.Open(dir)
	require.NoError(t, err)
	defer func() { _ = parent.Close() }()
	file, err := os.Open(marker)
	require.NoError(t, err)
	defer func() { _ = file.Close() }()
	closed, err := os.Open(dir)
	require.NoError(t, err)
	require.NoError(t, closed.Close())

	// An unscanned manager must fail closed even when the handles share a mount.
	unscanned := &xfsVolumeManager{dataPath: dir}
	require.False(t, unscanned.sameTransferMount(parent))
	require.False(t, unscanned.sameTransferMount(parent, file))

	x := &xfsVolumeManager{dataPath: dir}
	require.NoError(t, x.PinIdentityRoot())
	require.NoError(t, x.loadProjectIDs())
	require.Equal(t, pinnedMountID(parent), x.scannedVolumeMount)
	if x.scannedVolumeMount == 0 {
		require.False(t, x.sameTransferMount(parent))
		pin, err := x.pinTransferParent()
		require.Nil(t, pin)
		require.ErrorIs(t, err, errExportStorage)
		return
	}
	require.True(t, x.sameTransferMount(parent))
	require.True(t, x.sameTransferMount(parent, file))
	require.False(t, x.sameTransferMount(nil, parent))
	require.False(t, x.sameTransferMount(parent, nil))
	require.False(t, x.sameTransferMount(closed, parent))
	require.False(t, x.sameTransferMount(parent, closed))
	require.False(t, (*xfsVolumeManager)(nil).sameTransferMount(parent))
	require.False(t, (&xfsVolumeManager{dataPath: filepath.Join(dir, "missing"), scannedVolumeMount: x.scannedVolumeMount}).sameTransferMount(parent))

	// A descriptor on another mount (procfs) must fail the mount-ID check.
	proc, err := os.Open("/proc/self")
	require.NoError(t, err)
	defer func() { _ = proc.Close() }()
	require.False(t, x.sameTransferMount(parent, proc))
	require.False(t, x.sameTransferMount(proc, parent))

	// A parent mount that differs from the allocator's startup scan must
	// fail even when all open descriptors and dataPath share the new mount.
	drifted := &xfsVolumeManager{dataPath: dir, scannedVolumeRoot: x.scannedVolumeRoot, scannedVolumeMount: pinnedMountID(proc)}
	require.NoError(t, drifted.PinIdentityRoot())
	require.NotZero(t, drifted.scannedVolumeMount)
	require.NotEqual(t, x.scannedVolumeMount, drifted.scannedVolumeMount)
	require.False(t, drifted.sameTransferMount(parent))
	require.False(t, drifted.sameTransferMount(parent, file))

	// The test runner can itself have an XFS temporary directory.
	var fs unix.Statfs_t
	require.NoError(t, unix.Fstatfs(int(parent.Fd()), &fs))
	pin, err := x.pinTransferParent()
	if uint64(fs.Type) == linuxXFSFilesystemMagic {
		require.NoError(t, err)
		require.NotNil(t, pin)
		require.True(t, x.sameTransferMount(pin, parent))
		require.NoError(t, pin.Close())
		require.False(t, x.sameTransferMount(pin))
	} else {
		require.Nil(t, pin)
		require.ErrorIs(t, err, errExportStorage)
	}
	for _, mgr := range []*xfsVolumeManager{nil, {}, unscanned, drifted} {
		got, err := mgr.pinTransferParent()
		require.Nil(t, got)
		require.ErrorIs(t, err, errExportStorage)
	}

	// openSourceFiles and initial inspectSourceFiles require a pinned parent.
	r := &retainedReservation{retainedManager: x}
	var emptyName managedVolumeName
	opened, err := r.openSourceFiles(emptyName, nil)
	require.Nil(t, opened)
	require.ErrorIs(t, err, errExportStorage)
	_, err = r.inspectSourceFiles(t.Context(), migrationVolume{}, &retainedFiles{stoppedDirectory: parent, stoppedMarker: file}, nil, nil)
	require.ErrorIs(t, err, errExportStorage)
}

func TestTransferMountProbeErrors(t *testing.T) {
	// No ID on an otherwise healthy filesystem allows ordinary startup.
	// A failed descriptor or I/O error cannot provide that observation.
	for _, unsupported := range []error{nil, unix.ENOSYS} {
		id, err := classifyStatxMount(unix.Statx_t{}, unsupported)
		require.NoError(t, err)
		require.Zero(t, id)
	}
	for _, bad := range []error{unix.EIO, unix.ESTALE, unix.EBADF, unix.EOPNOTSUPP} {
		id, err := classifyStatxMount(unix.Statx_t{Mask: unix.STATX_MNT_ID, Mnt_id: 9}, bad)
		require.ErrorIs(t, err, bad)
		require.Zero(t, id)
	}
	for _, mask := range []uint32{unix.STATX_MNT_ID_UNIQUE, unix.STATX_MNT_ID} {
		got, err := classifyStatxMount(unix.Statx_t{Mask: mask, Mnt_id: 42}, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(42), got)
		_, err = classifyStatxMount(unix.Statx_t{Mask: mask}, nil)
		require.ErrorIs(t, err, errVolumeRootIdentityDrift)
	}
	got, err := classifyStatxMount(unix.Statx_t{Mask: unix.STATX_BASIC_STATS, Mnt_id: 42}, nil)
	require.NoError(t, err)
	require.Zero(t, got)
	_, err = statxPathMountID("")
	require.ErrorIs(t, err, os.ErrInvalid)
	_, err = statxPathMountID(filepath.Join(t.TempDir(), "missing"))
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = statxMountID(nil)
	require.ErrorIs(t, err, os.ErrInvalid)
	dir, err := os.Open(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, dir.Close())
	for _, f := range []*os.File{nil, dir} {
		id, err := statxMountID(f)
		require.Error(t, err)
		require.Zero(t, id)
		require.Zero(t, pinnedMountID(f))
	}
}

func TestTransferMountOlderKernelWithoutMountIDs(t *testing.T) {
	// Linux 6.8+ reports STATX_MNT_ID_UNIQUE; Linux 5.8-6.7 reports STATX_MNT_ID;
	// kernels without either leave both bits clear and must yield 0.
	require.Equal(t, uint64(1<<33|9), mountIDFromStatx(unix.Statx_t{Mask: unix.STATX_MNT_ID_UNIQUE, Mnt_id: 1<<33 | 9}))
	require.Equal(t, uint64(42), mountIDFromStatx(unix.Statx_t{Mask: unix.STATX_MNT_ID, Mnt_id: 42}))
	require.Zero(t, mountIDFromStatx(unix.Statx_t{Mask: unix.STATX_BASIC_STATS, Mnt_id: 42}))
	require.Zero(t, mountIDFromStatx(unix.Statx_t{Mask: 0, Mnt_id: 42}))
	require.Zero(t, mountIDFromStatx(unix.Statx_t{Mask: unix.STATX_MNT_ID, Mnt_id: 0}))
	require.Zero(t, mountIDFromStatx(unix.Statx_t{Mask: unix.STATX_MNT_ID_UNIQUE, Mnt_id: 0}))

	// Two zero mount observations (older kernel without STATX_MNT_ID) must
	// not break startup scanning, whereas any disagreement must fail closed.
	got, err := consistentMountID(0, 0)
	require.NoError(t, err)
	require.Zero(t, got)
	got, err = consistentMountID(77, 77)
	require.NoError(t, err)
	require.Equal(t, uint64(77), got)
	for _, pair := range [][2]uint64{{77, 78}, {77, 0}, {0, 77}} {
		got, err = consistentMountID(pair[0], pair[1])
		require.ErrorIs(t, err, errVolumeRootIdentityDrift)
		require.Zero(t, got)
	}

	// With scannedVolumeMount == 0 (simulating a startup scan on a kernel
	// without mount IDs), ordinary XFS allocation, rename, listing, and
	// startup recovery sync must keep working while transfer operations fail closed.
	dir := t.TempDir()
	volA := "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	volB := "fred-retained-550e8400-e29b-41d4-a716-446655440000-app-0"
	require.NoError(t, os.Mkdir(filepath.Join(dir, volA), 0o700))
	require.NoError(t, writeProjectIDFile(filepath.Join(dir, volA), 101))

	x := newXfsManagerForTest(dir)
	require.NoError(t, x.PinIdentityRoot())
	require.NoError(t, x.loadProjectIDs())
	// Recovery must agree with the original scan, even if neither
	// returned an ID. On a newer kernel an unknown scan followed by
	// a known ID is drift, not evidence of an older kernel.
	require.NoError(t, x.RecoverInterruptedVolumeMutations(t.Context()))
	observed := x.scannedVolumeMount
	x.scannedVolumeMount = 0
	if observed != 0 {
		require.ErrorIs(t, x.syncRecoveredNamespace(), errVolumeRootIdentityDrift)
		require.ErrorIs(t, x.loadProjectIDs(), errVolumeRootIdentityDrift)
		require.Zero(t, x.scannedVolumeMount)
	}

	// Ordinary allocation remains usable without transfer evidence.
	id, res, err := x.reserveProjectIDWith(t.Context(), "fred-550e8400-e29b-41d4-a716-446655440000-app-1", noQuotaRecord)
	require.NoError(t, err)
	require.NotZero(t, id)
	require.NotNil(t, res)
	x.releaseCreatedProjectID(res)
	installLoggingXFSQuota(t)
	var stamped uint32
	x.projectAttributes = xfsProjectAttributeFuncs{
		set: func(_ *os.Root, projectID uint32) error { stamped = projectID; return nil },
		read: func(*os.Root) (linuxFSXAttr, error) {
			return linuxFSXAttr{ProjectID: stamped, XFlags: linuxFSXFlagProjInherit}, nil
		},
	}
	volC := "fred-550e8400-e29b-41d4-a716-446655440000-app-2"
	createdPath, created, err := x.Create(t.Context(), volC, 32)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, filepath.Join(dir, volC), createdPath)
	require.NoError(t, x.RenameVolume(t.Context(), volA, volB))
	listed, err := x.List()
	require.NoError(t, err)
	require.ElementsMatch(t, []string{volB, volC}, listed)

	// Cross-node export and import checks fail closed when mount ID is 0.
	parent, err := os.Open(dir)
	require.NoError(t, err)
	defer func() { _ = parent.Close() }()
	require.False(t, x.sameTransferMount(parent))
	pin, err := x.pinTransferParent()
	require.Nil(t, pin)
	require.ErrorIs(t, err, errExportStorage)
	nameB, err := parseManagedVolumeName(volB)
	require.NoError(t, err)
	_, err = x.sourceProject(nameB, x.scannedVolumeRoot)
	require.ErrorIs(t, err, errExportStorage)

	// A drifted nonzero scannedVolumeMount must still block recovery sync.
	x.scannedVolumeMount = pinnedMountID(parent) + 1
	require.ErrorIs(t, x.RecoverInterruptedVolumeMutations(t.Context()), errVolumeRootIdentityDrift)
}
