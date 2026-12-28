package docker

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/fsidentity"
)

const transferMountMask = unix.STATX_MNT_ID_UNIQUE | unix.STATX_MNT_ID

// mountIDFromStatx extracts the kernel mount ID from a statx result.
// Prefer STATX_MNT_ID_UNIQUE on Linux 6.8+ so unmounting and remounting
// cannot reuse the number; fall back to STATX_MNT_ID on Linux 5.8-6.7
// where stacked binds still receive a distinct ID and open pins keep the
// original mount alive. Return 0 when the kernel reports neither.
func mountIDFromStatx(st unix.Statx_t) uint64 {
	if st.Mnt_id == 0 {
		return 0
	}
	if st.Mask&unix.STATX_MNT_ID_UNIQUE != 0 || st.Mask&unix.STATX_MNT_ID != 0 {
		return st.Mnt_id
	}
	return 0
}

// classifyStatxMount distinguishes an unavailable mount ID (Linux < 4.11
// ENOSYS or Linux 4.11-5.7 without STATX_MNT_ID) from a real statx error
// such as EIO so startup scans never mistake an I/O failure for an older kernel.
func classifyStatxMount(st unix.Statx_t, err error) (uint64, error) {
	if err != nil {
		if errors.Is(err, unix.ENOSYS) {
			return 0, nil
		}
		return 0, err
	}
	// A kernel advertising an ID must supply a usable value. A
	// malformed response cannot establish the no-ID fallback.
	if st.Mask&transferMountMask != 0 && st.Mnt_id == 0 {
		return 0, errVolumeRootIdentityDrift
	}
	return mountIDFromStatx(st), nil
}

// consistentMountID requires two capabilities opened for the same parent
// directory to agree on their mount identity. On older kernels without
// STATX_MNT_ID both observations are 0, which lets the startup scan
// reserve the namespace while cross-node transfer checks still fail closed.
func consistentMountID(rootMount, parentMount uint64) (uint64, error) {
	if rootMount != parentMount {
		return 0, errVolumeRootIdentityDrift
	}
	return rootMount, nil
}

// The parent may itself be covered by a same-inode bind, either before
// inventory or during measurement. NO_XDEV starts below the opened parent
// and cannot detect that change. Require every pinned handle and the
// current data path to match the mount recorded by the allocator's startup
// scan while keeping the original mount alive via pinned handles across
// every volume check.
func (x *xfsVolumeManager) sameTransferMount(first *os.File, rest ...*os.File) bool {
	if x == nil {
		return false
	}
	x.mu.Lock()
	scanned := x.scannedVolumeMount
	x.mu.Unlock()
	if scanned == 0 {
		return false
	}
	id := pinnedMountID(first)
	if id == 0 || id != scanned {
		return false
	}
	for _, pin := range rest {
		if pinnedMountID(pin) != id {
			return false
		}
	}
	return pathMountID(x.dataPath) == id
}

// Each transfer opens the data directory twice. The rooted lookup and
// the identity witness must belong to the same scanned mount. A bind
// between the opens can preserve the directory device and inode even
// when it is detached before either path check.
func (x *xfsVolumeManager) openTransferDevice(root *os.Root, parent *fsidentity.Directory) (*os.File, error) {
	if x == nil || root == nil || parent == nil {
		return nil, errImportSetup
	}
	witness, err := parent.OpenSelf()
	if err != nil {
		return nil, err
	}
	defer func() { _ = witness.Close() }()
	dir, err := openXFSRootDirectory(root)
	if err != nil {
		return nil, err
	}
	if !x.sameTransferMount(dir, witness) {
		_ = dir.Close()
		return nil, errImportSetup
	}
	return dir, nil
}

// Keep the XFS parent mount alive across multi-volume measurement.
// Close the temporary root capabilities once the directory pin is verified.
func (x *xfsVolumeManager) pinTransferParent() (*os.File, error) {
	if x == nil || x.VerifyIdentityRoot() != nil {
		return nil, errExportStorage
	}
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return nil, errExportStorage
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()
	x.mu.Lock()
	scanned := x.scannedVolumeRoot.Equal(parent.Identity()) && x.scannedVolumeMount != 0
	x.mu.Unlock()
	if !scanned || parent.VerifyPath() != nil {
		return nil, errExportStorage
	}
	device, err := x.openTransferDevice(root, parent)
	if err != nil {
		return nil, errExportStorage
	}
	if parent.VerifyPath() != nil || x.VerifyIdentityRoot() != nil {
		_ = device.Close()
		return nil, errExportStorage
	}
	return device, nil
}

func capabilityMountID(root *os.Root, parent *fsidentity.Directory) (uint64, error) {
	if root == nil || parent == nil {
		return 0, errVolumeRootIdentityDrift
	}
	rootDir, err := root.Open(".")
	if err != nil {
		return 0, err
	}
	rootMount, err := statxMountID(rootDir)
	_ = rootDir.Close()
	if err != nil {
		return 0, err
	}
	parentDir, err := parent.OpenSelf()
	if err != nil {
		return 0, err
	}
	parentMount, err := statxMountID(parentDir)
	_ = parentDir.Close()
	if err != nil {
		return 0, err
	}
	return consistentMountID(rootMount, parentMount)
}

func statxPathMountID(path string) (uint64, error) {
	if path == "" {
		return 0, os.ErrInvalid
	}
	var now unix.Statx_t
	err := unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW, transferMountMask, &now)
	return classifyStatxMount(now, err)
}

// Transfer checks require nonzero agreement. Only those checks may
// collapse a failed lookup and a missing ID into the same refusal.
func pathMountID(path string) uint64 {
	id, err := statxPathMountID(path)
	if err != nil {
		return 0
	}
	return id
}

func statxMountID(f *os.File) (uint64, error) {
	if f == nil {
		return 0, os.ErrInvalid
	}
	raw, err := f.SyscallConn()
	if err != nil {
		return 0, err
	}
	var (
		st      unix.Statx_t
		statErr error
	)
	err = raw.Control(func(fd uintptr) {
		statErr = unix.Statx(int(fd), "", unix.AT_EMPTY_PATH, transferMountMask, &st)
	})
	if err != nil {
		return 0, err
	}
	return classifyStatxMount(st, statErr)
}

func pinnedMountID(f *os.File) uint64 {
	id, err := statxMountID(f)
	if err != nil {
		return 0
	}
	return id
}
