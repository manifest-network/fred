package docker

import (
	"os"

	"golang.org/x/sys/unix"
)

// The parent may itself be covered by a same-inode bind. NO_XDEV
// starts below the opened parent and cannot detect that change. Keep
// the original mount alive via the two pins. Compare the mount of the
// lookup and the current data path against those pins on each return.
func (x *xfsVolumeManager) sameTransferMount(parent, volume, marker *os.File) bool {
	id := pinnedMountID(volume)
	if id == 0 || pinnedMountID(marker) != id || pinnedMountID(parent) != id {
		return false
	}
	var now unix.Statx_t
	return x != nil && unix.Statx(unix.AT_FDCWD, x.dataPath, unix.AT_SYMLINK_NOFOLLOW, unix.STATX_MNT_ID, &now) == nil &&
		now.Mask&unix.STATX_MNT_ID != 0 && now.Mnt_id == id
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
