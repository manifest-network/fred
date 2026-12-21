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
	device, err := openXFSRootDirectory(root)
	if err != nil {
		return nil, errExportStorage
	}
	if !x.sameTransferMount(device) || parent.VerifyPath() != nil || x.VerifyIdentityRoot() != nil {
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
	rootMount, err := readPinnedMountID(rootDir)
	_ = rootDir.Close()
	if err != nil {
		return 0, err
	}
	parentDir, err := parent.OpenSelf()
	if err != nil {
		return 0, err
	}
	parentMount, err := readPinnedMountID(parentDir)
	_ = parentDir.Close()
	if err != nil {
		return 0, err
	}
	return consistentMountID(rootMount, parentMount)
}

func pathMountID(path string) uint64 {
	if path == "" {
		return 0
	}
	var now unix.Statx_t
	if unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW, transferMountMask, &now) != nil {
		return 0
	}
	return mountIDFromStatx(now)
}

// Transfer checks reject zero regardless of why an ID is missing.
// A startup scan needs the error as well, since it may accept two
// successful observations on a kernel without mount IDs.
func pinnedMountID(f *os.File) uint64 {
	id, _ := readPinnedMountID(f)
	return id
}

func readPinnedMountID(f *os.File) (uint64, error) {
	if f == nil {
		return 0, os.ErrInvalid
	}
	raw, err := f.SyscallConn()
	if err != nil {
		return 0, err
	}
	var st unix.Statx_t
	var probeErr error
	if err := raw.Control(func(fd uintptr) {
		probeErr = unix.Statx(int(fd), "", unix.AT_EMPTY_PATH, transferMountMask, &st)
	}); err != nil {
		return 0, err
	}
	return observedMountID(st, probeErr)
}

func observedMountID(st unix.Statx_t, err error) (uint64, error) {
	if err == nil {
		return mountIDFromStatx(st), nil
	}
	if errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EOPNOTSUPP) {
		return 0, nil
	}
	return 0, err
}
