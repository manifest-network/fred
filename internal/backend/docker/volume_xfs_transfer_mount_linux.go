package docker

import (
	"os"

	"golang.org/x/sys/unix"
)

// The parent may itself be covered by a same-inode bind. NO_XDEV
// starts below the opened parent and cannot detect that change. Keep
// the original mount alive via pinned handles across every volume check.
// Compare the mount of the lookup, any extra pins and the current data
// path against those pins on each return.
func (x *xfsVolumeManager) sameTransferMount(first *os.File, rest ...*os.File) bool {
	id := pinnedMountID(first)
	if id == 0 {
		return false
	}
	for _, pin := range rest {
		if pinnedMountID(pin) != id {
			return false
		}
	}
	var now unix.Statx_t
	return x != nil && unix.Statx(unix.AT_FDCWD, x.dataPath, unix.AT_SYMLINK_NOFOLLOW, unix.STATX_MNT_ID, &now) == nil &&
		now.Mask&unix.STATX_MNT_ID != 0 && now.Mnt_id == id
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
	scanned := x.scannedVolumeRoot.Equal(parent.Identity())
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

func pinnedMountID(f *os.File) uint64 {
	if f == nil {
		return 0
	}
	raw, err := f.SyscallConn()
	if err != nil {
		return 0
	}
	var id uint64
	err = raw.Control(func(fd uintptr) {
		var st unix.Statx_t
		if unix.Statx(int(fd), "", unix.AT_EMPTY_PATH, unix.STATX_MNT_ID, &st) == nil && st.Mask&unix.STATX_MNT_ID != 0 {
			id = st.Mnt_id
		}
	})
	if err != nil {
		return 0
	}
	return id
}
