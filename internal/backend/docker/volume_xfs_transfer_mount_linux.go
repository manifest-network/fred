package docker

import (
	"os"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/fsidentity"
)

const transferMountMask = unix.STATX_MNT_ID_UNIQUE | unix.STATX_MNT_ID

// transferMountID records the kernel mount identity for an XFS parent or
// pinned file. Prefer STATX_MNT_ID_UNIQUE on Linux 6.8+ so unmounting and
// remounting cannot reuse the number; fall back to STATX_MNT_ID on older
// kernels where stacked binds still receive a distinct ID and open pins
// keep the original mount alive.
type transferMountID struct {
	id     uint64
	unique bool
}

func (m transferMountID) valid() bool {
	return m.id != 0
}

func mountIDFromStatx(st unix.Statx_t) transferMountID {
	if st.Mnt_id == 0 {
		return transferMountID{}
	}
	if st.Mask&unix.STATX_MNT_ID_UNIQUE != 0 {
		return transferMountID{id: st.Mnt_id, unique: true}
	}
	if st.Mask&unix.STATX_MNT_ID != 0 {
		return transferMountID{id: st.Mnt_id}
	}
	return transferMountID{}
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
	if !scanned.valid() {
		return false
	}
	id := pinnedMountID(first)
	if !id.valid() || id != scanned {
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
	scanned := x.scannedVolumeRoot.Equal(parent.Identity()) && x.scannedVolumeMount.valid()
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

func capabilityMountID(root *os.Root, parent *fsidentity.Directory) transferMountID {
	if root == nil || parent == nil {
		return transferMountID{}
	}
	rootDir, err := root.Open(".")
	if err != nil {
		return transferMountID{}
	}
	rootMount := pinnedMountID(rootDir)
	_ = rootDir.Close()
	if !rootMount.valid() {
		return transferMountID{}
	}
	parentDir, err := parent.OpenSelf()
	if err != nil {
		return transferMountID{}
	}
	parentMount := pinnedMountID(parentDir)
	_ = parentDir.Close()
	if parentMount != rootMount {
		return transferMountID{}
	}
	return rootMount
}

func pathMountID(path string) transferMountID {
	if path == "" {
		return transferMountID{}
	}
	var now unix.Statx_t
	if unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW, transferMountMask, &now) != nil {
		return transferMountID{}
	}
	return mountIDFromStatx(now)
}

func pinnedMountID(f *os.File) transferMountID {
	if f == nil {
		return transferMountID{}
	}
	raw, err := f.SyscallConn()
	if err != nil {
		return transferMountID{}
	}
	var id transferMountID
	err = raw.Control(func(fd uintptr) {
		var st unix.Statx_t
		if unix.Statx(int(fd), "", unix.AT_EMPTY_PATH, transferMountMask, &st) == nil {
			id = mountIDFromStatx(st)
		}
	})
	if err != nil {
		return transferMountID{}
	}
	return id
}
