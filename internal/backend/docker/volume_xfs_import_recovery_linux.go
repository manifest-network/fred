package docker

import (
	"context"
	"os"
	"strconv"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/util"
)

// checkRecordedStage only observes the current storage envelope. No
// descriptor, reader, grant or transferable proof leaves this scope.
// In particular the daemon never walks the recovered payload.
func (v storageInspection) checkRecordedStage(ctx context.Context, plan transferPlan, record shared.RecordedImport) error {
	x := v.stageManager
	if x == nil || util.IsNilInterface(ctx) || v.stillLocal == nil || v.refreshBackend == nil ||
		v.currentMember == nil || v.compareMember == nil {
		return errImportSetup
	}
	if err := v.stillLocal(ctx); err != nil {
		return err
	}
	scope, err := v.currentMember(ctx, record)
	if err != nil {
		return err
	}
	selected, err := plan.selectInstance(scope)
	if err != nil {
		return err
	}
	if err := v.refreshBackend(ctx); err != nil {
		return err
	}
	if err := v.stillLocal(ctx); err != nil {
		return err
	}
	return withImportFiles(func(files *importFiles) error {
		id, err := x.openRecordedPair(ctx, selected, files)
		if err != nil {
			return err
		}
		// Compare both measured inodes before reading even the private
		// marker. Leave the pool and journal unlocked during XFS I/O.
		facts := shared.RecordedStageFacts{Durable: selected.durableCount, ProjectID: id.directoryName.importID,
			RootInode: id.directoryID.Inode, MarkerInode: id.importMarkerInode}
		if err := v.compareMember(ctx, record, facts); err != nil {
			return err
		}
		if err := v.refreshBackend(ctx); err != nil {
			return err
		}
		if err := v.stillLocal(ctx); err != nil {
			return err
		}
		if err := x.inspectImportObjects(ctx, selected, id, files, importDelivered); err != nil {
			return err
		}
		n, err := x.recordedImportName(selected)
		if err != nil || n != id.directoryName {
			return errImportSetup
		}
		if err := v.compareMember(ctx, record, facts); err != nil {
			return err
		}
		return v.stillLocal(ctx)
	})
}

// Both directions of the startup index must agree with the transfer.
// A lookup never registers the name as a new in-process allocation.
func (x *xfsVolumeManager) recordedImportName(selected plannedInstance) (xfsImportName, error) {
	sum, err := selected.instanceScope.Digest()
	if err != nil {
		return xfsImportName{}, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	n := x.importNames[sum]
	live, exists := x.liveImports[sum]
	if n.attemptHash != sum || !x.indexedImportLocked(n) || (exists && live != n) {
		return xfsImportName{}, errImportSetup
	}
	return n, nil
}

// Always called with fresh, private files in withImportFiles. The
// enclosing scope closes partial results as well as a complete pair.
func (x *xfsVolumeManager) openRecordedPair(ctx context.Context, selected plannedInstance, files *importFiles) (importIdentity, error) {
	var none importIdentity
	if x == nil || util.IsNilInterface(ctx) || !files.unusedImportFiles() {
		return none, errImportSetup
	}
	if err := ctx.Err(); err != nil {
		return none, err
	}
	if x.VerifyIdentityRoot() != nil {
		return none, errImportSetup
	}
	n, err := x.recordedImportName(selected)
	if err != nil {
		return none, err
	}
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return none, err
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()
	x.mu.Lock()
	scanned := x.scannedVolumeRoot.Equal(parent.Identity())
	mount := x.scannedVolumeMount
	x.mu.Unlock()
	if !scanned || mount == 0 || parent.VerifyPath() != nil {
		return none, errImportSetup
	}
	dir, err := openXFSRootDirectory(root)
	if err != nil {
		return none, err
	}
	defer func() { _ = dir.Close() }()
	// NO_XDEV starts below dir. A bind over the parent after the
	// allocator scan can have the very same device and inode.
	if !x.sameTransferMount(dir) {
		return none, errImportSetup
	}
	if err := ctx.Err(); err != nil {
		return none, err
	}
	fd, err := unix.Openat2(int(dir.Fd()), n.value(), &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NOATIME,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return none, err
	}
	files.heldDirectory = os.NewFile(uintptr(fd), "recorded import directory")
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || !ownedImportRoot(st, parent.Identity().Device) || st.Nlink < 3 {
		return none, errImportSetup
	}
	id := fsidentity.Identity{Device: st.Dev, Inode: st.Ino}
	marker, err := files.openRecordedMarker(id)
	if err != nil {
		return none, err
	}
	if !x.sameTransferMount(dir, files.heldDirectory, files.heldMarker) || parent.VerifyPath() != nil {
		return none, errImportSetup
	}
	return importIdentity{directoryName: n, directoryID: id, importMarkerInode: marker}, nil
}

// Classify the entry without opening a possible device or pipe. Reopen
// only the pinned regular inode, never the mutable directory entry.
func (p *importFiles) openRecordedMarker(id fsidentity.Identity) (uint64, error) {
	path, err := unix.Openat2(int(p.heldDirectory.Fd()), projectIDFile, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC | unix.O_NOFOLLOW,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return 0, err
	}
	defer func() { _ = unix.Close(path) }()
	var st unix.Stat_t
	if unix.Fstat(path, &st) != nil || st.Dev != id.Device || st.Ino == 0 || st.Ino == id.Inode ||
		st.Mode != unix.S_IFREG|0o600 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return 0, errImportSetup
	}
	// Use a pinned procfs directory for this process. The descriptor
	// number remains allocated through the reopen and identity check.
	proc, err := unix.Open("/proc/self/fd", unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = unix.Close(proc) }()
	var fs unix.Statfs_t
	if unix.Fstatfs(proc, &fs) != nil || fs.Type != unix.PROC_SUPER_MAGIC {
		return 0, errImportSetup
	}
	fd, err := unix.Openat(proc, strconv.Itoa(path),
		unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOCTTY|unix.O_NOATIME, 0)
	if err != nil {
		return 0, err
	}
	p.heldMarker = os.NewFile(uintptr(fd), "recorded import marker")
	var opened unix.Stat_t
	if unix.Fstat(fd, &opened) != nil || opened.Dev != st.Dev || opened.Ino != st.Ino {
		return 0, errImportSetup
	}
	return st.Ino, nil
}
