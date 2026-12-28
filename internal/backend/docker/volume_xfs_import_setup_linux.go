package docker

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/util"
)

var errImportSetup = fmt.Errorf("%w: cannot establish private XFS import stage", backend.ErrInvalidState)

// freshImport describes the exact empty stage at setup completion.
// No file handle or authority to run, publish or remove a stage escapes.
type freshImport struct {
	freshName    xfsImportName
	freshRoot    fsidentity.Identity
	freshMarker  uint64
	setupReceipt shared.StageReceipt
	stageBinding shared.StagePin
}

// Private to one synchronous WithStage callback. Only the volume owner
// binds the guard to its store, local device and selected instance.
type xfsImportWork struct {
	importManager  *xfsVolumeManager
	selectedImport plannedInstance
	importRoot     *os.Root
	importParent   *fsidentity.Directory
	importDevice   *os.File
	recheckGrant   func() error
	pendingFiles   *importFiles
}

func (x *xfsVolumeManager) prepareImport(ctx context.Context, store *shared.RetentionStore, selected plannedInstance, permit shared.StagePermit, files *importFiles) (freshImport, error) {
	var none freshImport
	t := selected.instanceScope
	if !files.unusedImportFiles() || x == nil || store == nil || util.IsNilInterface(ctx) || t.Validate() != nil ||
		selected.durableCount < t.Volume || selected.durableCount > backend.MaxOperationQuantity || x.VerifyIdentityRoot() != nil {
		return none, errImportSetup
	}
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return none, err
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()
	dir, err := openXFSRootDirectory(root)
	if err != nil {
		return none, err
	}
	defer func() { _ = dir.Close() }()
	if !x.sameTransferMount(dir) {
		return none, errImportSetup
	}
	device := parent.Identity().Device
	var stage freshImport
	receipt, err := permit.WithStage(ctx, store, t, device, func(guard shared.StageGuard) error {
		work := xfsImportWork{importManager: x, selectedImport: selected, importRoot: root, importParent: parent, importDevice: dir,
			pendingFiles: files, recheckGrant: func() error { return guard.Check(store, t, device) }}
		var setupErr error
		stage, setupErr = work.makeStage(ctx)
		if setupErr != nil {
			return setupErr
		}
		layout := shared.StageLayout{
			Bindings:  selected.instanceVolume.durableBindings,
			Durable:   selected.durableCount,
			ProjectID: stage.freshName.importID,
		}
		if !x.sameTransferMount(dir, files.heldDirectory, files.heldMarker) {
			return errImportSetup
		}
		stage.stageBinding, setupErr = guard.PinStage(store, t, device, files.heldDirectory, files.heldMarker, layout)
		return setupErr
	})
	if err != nil {
		return none, err
	}
	stage.setupReceipt = receipt
	return stage, nil
}

func (w *xfsImportWork) currentImport(ctx context.Context, extra ...*os.File) error {
	if w == nil || w.pendingFiles == nil || util.IsNilInterface(ctx) || w.recheckGrant == nil || w.importRoot == nil || w.importParent == nil ||
		w.importDevice == nil || w.importManager == nil || w.selectedImport.instanceScope.Validate() != nil {
		return errImportSetup
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	x := w.importManager
	x.mu.Lock()
	ready := x.scannedVolumeRoot.Equal(w.importParent.Identity()) && x.scannedVolumeMount != 0 &&
		x.importNames != nil && x.activeIDs != nil && x.volumeToID != nil
	x.mu.Unlock()
	// A setgid parent makes mkdir inherit a mode that the private
	// stage check must reject. Refuse before reserving a project.
	var st unix.Stat_t
	if !ready || w.importParent.VerifyPath() != nil || x.VerifyIdentityRoot() != nil ||
		!x.sameTransferMount(w.importDevice, extra...) ||
		unix.Fstat(int(w.importDevice.Fd()), &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&unix.S_ISGID != 0 ||
		st.Dev != w.importParent.Identity().Device || st.Ino != w.importParent.Identity().Inode {
		return errImportSetup
	}
	return w.recheckGrant()
}

// Only the synchronous lookup on this pinned XFS directory can prove an
// unused ID. In particular a kernel read error cannot allocate a project.
func (w *xfsImportWork) importProjectOccupied(ctx context.Context, id uint32) (bool, error) {
	if id == math.MaxUint32 {
		return true, nil
	}
	if err := w.currentImport(ctx); err != nil {
		return true, err
	}
	_, err := readImportQuota(ctx, w.importDevice, id)
	if errors.Is(err, errAbsentProject) {
		return false, nil
	}
	return true, err
}

func (w *xfsImportWork) reserveImportProject(ctx context.Context) (xfsImportName, error) {
	var none xfsImportName
	if err := w.currentImport(ctx); err != nil {
		return none, err
	}
	sum, err := w.selectedImport.instanceScope.Digest()
	if err != nil {
		return none, err
	}
	key := importAllocation(sum)
	x := w.importManager
	id, reservation, err := x.reserveProjectIDWith(ctx, key, w.importProjectOccupied)
	if err != nil {
		return none, err
	}
	if reservation == nil {
		return none, shared.ErrTransferBusy
	}
	if _, err := w.selectedImport.importLimits(id); err != nil {
		x.releaseCreatedProjectID(reservation)
		return none, err
	}
	n, err := newXFSImportName(id, sum)
	if err != nil {
		x.releaseCreatedProjectID(reservation)
		return none, err
	}
	if err := w.currentImport(ctx); err != nil {
		x.releaseCreatedProjectID(reservation)
		return none, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if _, exists := x.importNames[sum]; exists || x.activeIDs[id] != key || x.volumeToID[key] != id ||
		!x.scannedVolumeRoot.Equal(w.importParent.Identity()) || x.scannedVolumeMount == 0 {
		return none, errImportSetup
	}
	if x.liveImports == nil {
		x.liveImports = make(map[[sha256.Size]byte]xfsImportName)
	}
	x.importNames[sum], x.liveImports[sum] = n, n
	return n, nil
}

// From registration onward even an inconclusive mkdir retains the ID.
// Only separately authorized recovery can release it.
func (w *xfsImportWork) checkAllocation(ctx context.Context, n xfsImportName, extra ...*os.File) error {
	if err := w.currentImport(ctx, extra...); err != nil {
		return err
	}
	return w.importManager.checkLiveImport(w.selectedImport, n)
}

func (x *xfsVolumeManager) checkLiveImport(selected plannedInstance, n xfsImportName) error {
	sum, err := selected.instanceScope.Digest()
	if err != nil || sum != n.attemptHash || n.importID == 0 {
		return errImportSetup
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.liveImports[sum] != n || !x.indexedImportLocked(n) {
		return errImportSetup
	}
	return nil
}

// Restart reserves the namespace and project without reviving a setup
// attempt. Only a still-live setup may additionally rely on liveImports.
func (x *xfsVolumeManager) indexedImportLocked(n xfsImportName) bool {
	sum := n.attemptHash
	expected, err := newXFSImportName(n.importID, sum)
	key := importAllocation(sum)
	return err == nil && n == expected && x.importNames[sum] == n &&
		x.activeIDs[n.importID] == key && x.volumeToID[key] == n.importID
}

// allocatedImport exists only after exclusive mkdir, parent sync and
// opening the same new directory without crossing a mount.
type allocatedImport struct {
	stageWork          *xfsImportWork
	allocatedName      xfsImportName
	allocatedRoot      *os.Root
	allocatedDirectory *os.File
	allocatedIdentity  fsidentity.Identity
}

func (w *xfsImportWork) makeStage(ctx context.Context) (freshImport, error) {
	var none freshImport
	if err := w.currentImport(ctx); err != nil {
		return none, err
	}
	// A default ACL or an inheriting parent can change access or charge
	// another project as early as mkdir. Refuse before reserving anything.
	if err := neutralImportDirectory(w.importDevice); err != nil {
		return none, err
	}
	n, err := w.reserveImportProject(ctx)
	if err != nil {
		return none, err
	}
	if err := w.checkAllocation(ctx, n); err != nil {
		return none, err
	}
	if err := neutralImportDirectory(w.importDevice); err != nil {
		return none, err
	}
	if err := w.currentImport(ctx); err != nil {
		return none, err
	}
	if err := w.importRoot.Mkdir(n.value(), 0o700); err != nil {
		return none, fmt.Errorf("create private import: %w", err)
	}
	if err := w.checkAllocation(ctx, n); err != nil {
		return none, err
	}
	if err := w.importParent.Sync(); err != nil {
		return none, fmt.Errorf("sync private import parent: %w", err)
	}
	st, err := importEntryStat(w.importDevice, n.importEntry)
	if err != nil || !privateImportRoot(st, w.importParent.Identity().Device) {
		return none, errImportSetup
	}
	root, err := w.importRoot.OpenRoot(n.value())
	if err != nil {
		return none, err
	}
	defer func() { _ = root.Close() }()
	dir, err := openXFSRootDirectory(root)
	if err != nil {
		return none, err
	}
	defer func() { _ = dir.Close() }()
	if err := w.currentImport(ctx, dir); err != nil {
		return none, err
	}
	a := allocatedImport{stageWork: w, allocatedName: n, allocatedRoot: root, allocatedDirectory: dir,
		allocatedIdentity: fsidentity.Identity{Device: st.Dev, Inode: st.Ino}}
	return a.configureImport(ctx)
}

// Check each immediate child with openat2, including the local marker.
// A same-filesystem bind mount can share both device and inode.
func importEntryStat(parent *os.File, entry storagePathComponent) (unix.Stat_t, error) {
	var st unix.Stat_t
	fd, err := unix.Openat2(int(parent.Fd()), string(entry), &unix.OpenHow{
		Flags:   unix.O_CLOEXEC | unix.O_PATH | unix.O_NOFOLLOW,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return st, err
	}
	defer func() { _ = unix.Close(fd) }()
	err = unix.Fstat(fd, &st)
	return st, err
}

func privateImportRoot(st unix.Stat_t, dev uint64) bool {
	return ownedImportRoot(st, dev) && st.Nlink == 2
}

func ownedImportRoot(st unix.Stat_t, dev uint64) bool {
	return st.Dev == dev && st.Ino != 0 && st.Mode == unix.S_IFDIR|0o700 &&
		st.Uid == uint32(os.Geteuid()) && st.Nlink >= 2
}

func (a *allocatedImport) checkStageRoot(ctx context.Context) error {
	if a == nil || a.stageWork == nil || a.allocatedRoot == nil || a.allocatedDirectory == nil || !a.allocatedIdentity.Valid() {
		return errImportSetup
	}
	if err := a.stageWork.checkAllocation(ctx, a.allocatedName, a.allocatedDirectory); err != nil {
		return err
	}
	st, err := importEntryStat(a.stageWork.importDevice, a.allocatedName.importEntry)
	var pinned unix.Stat_t
	if err != nil || !privateImportRoot(st, a.stageWork.importParent.Identity().Device) ||
		st.Ino != a.allocatedIdentity.Inode || st.Dev != a.allocatedIdentity.Device ||
		unix.Fstat(int(a.allocatedDirectory.Fd()), &pinned) != nil || pinned.Ino != st.Ino || pinned.Dev != st.Dev {
		return errImportSetup
	}
	return a.stageWork.recheckGrant()
}

// Read one more than the maximum acceptable count.
func (a *allocatedImport) checkInitialEntries(expected ...string) error {
	return checkImportEntries(a.allocatedDirectory, expected...)
}

// Open a new description for each scan. A dup shares the directory
// offset, so a later scan could miss an extra entry.
func checkImportEntries(directory *os.File, expected ...string) error {
	if directory == nil {
		return errImportSetup
	}
	raw, err := directory.SyscallConn()
	if err != nil {
		return errors.Join(errImportSetup, err)
	}
	var fd int
	var openErr error
	err = raw.Control(func(base uintptr) {
		fd, openErr = unix.Openat2(int(base), ".", &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
		})
	})
	if err != nil || openErr != nil {
		return errors.Join(errImportSetup, err, openErr)
	}
	dir := os.NewFile(uintptr(fd), "private import directory")
	defer func() { _ = dir.Close() }()
	names, err := dir.Readdirnames(len(expected) + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if slices.Equal(names, expected) {
		return nil
	}
	return errImportSetup
}
