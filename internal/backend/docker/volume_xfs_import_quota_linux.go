package docker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend"
)

// linux/dqblk_xfs.h and linux/quota.h. These commands are QCMD(XQM_CMD(n),
// PRJQUOTA). Direct XFS quota records use 512-byte basic blocks. The CLI
// reports used by the ordinary volume lifecycle use a different unit.
const (
	xfsGetProject      uintptr = ('X'<<16 | 3<<8 | 2)
	xfsGetQuotaState   uintptr = ('X'<<16 | 8<<8 | 2)
	xfsProjectEnabled          = 1<<4 | 1<<5 // FS_QUOTA_PDQ_ACCT and FS_QUOTA_PDQ_ENFD
	xfsProjectFlag             = 1 << 1      // FS_PROJ_QUOTA
	xfsQuotaBasicBlock         = 512
)

// fs_quota_statv v1 and fs_disk_quota v1, including unused fields.
// Preserve the kernel layout on both sides of the syscall.
type linuxQuotaState struct {
	version int8
	_       uint8
	flags   uint16
	_       [156]byte
}

type linuxProjectQuota struct {
	version                                   int8
	flags                                     int8
	mask                                      uint16
	id                                        uint32
	blockHard, blockSoft                      uint64
	inodeHard, inodeSoft                      uint64
	blockCount, inodeCount                    uint64
	_                                         [16]byte
	realtimeHard, realtimeSoft, realtimeCount uint64
	_                                         [16]byte
}

var (
	errAbsentProject = errors.New("XFS project has no quota record")
	errImportQuota   = fmt.Errorf("%w: cannot establish XFS import quotas", backend.ErrInvalidState)
)

func (s linuxQuotaState) enforced() bool {
	return s.version == 1 && s.flags&xfsProjectEnabled == xfsProjectEnabled
}

// Only query the exact directory descriptor opened by the volume owner.
// Control pins it across both calls, including concurrent Close. A missing
// record is distinct from missing support, disabled enforcement and a
// failed read. Only the GETQUOTA call can establish absence.
func readImportQuota(ctx context.Context, dir *os.File, id uint32) (linuxProjectQuota, error) {
	var none linuxProjectQuota
	if ctx == nil || dir == nil || id == 0 || id == math.MaxUint32 {
		return none, errImportQuota
	}
	if err := ctx.Err(); err != nil {
		return none, err
	}
	raw, err := dir.SyscallConn()
	if err != nil {
		return none, err
	}
	var row linuxProjectQuota
	var failure error
	err = raw.Control(func(fd uintptr) {
		var st unix.Stat_t
		var fs unix.Statfs_t
		if unix.Fstat(int(fd), &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR ||
			unix.Fstatfs(int(fd), &fs) != nil || uint64(fs.Type) != linuxXFSFilesystemMagic {
			failure = errImportQuota
			return
		}
		state := linuxQuotaState{version: 1}
		_, _, errno := unix.Syscall6(unix.SYS_QUOTACTL_FD, fd, xfsGetQuotaState, 0,
			uintptr(unsafe.Pointer(&state)), 0, 0) // #nosec G103 -- Linux fs_quota_statv v1 output
		if errno != 0 {
			failure = fmt.Errorf("read XFS project quota state: %w", errno)
			return
		}
		if !state.enforced() {
			failure = errImportQuota
			return
		}
		_, _, errno = unix.Syscall6(unix.SYS_QUOTACTL_FD, fd, xfsGetProject, uintptr(id),
			uintptr(unsafe.Pointer(&row)), 0, 0) // #nosec G103 -- Linux fs_disk_quota v1 output
		switch {
		case errno == unix.ENOENT:
			failure = errAbsentProject
		case errno != 0:
			failure = fmt.Errorf("read XFS project quota: %w", errno)
		case !row.forProject(id):
			failure = errImportQuota
		}
	})
	if err != nil {
		return none, err
	}
	if err := ctx.Err(); err != nil {
		return none, err
	}
	if failure != nil {
		return none, failure
	}
	return row, nil
}

func (q linuxProjectQuota) forProject(id uint32) bool {
	return id != 0 && id != math.MaxUint32 && q.version == 1 && q.flags == xfsProjectFlag && q.id == id
}

// Recheck the entire local record against the exact frozen limits. The
// stage must already own its root and marker. Even a matching count is
// insufficient proof of their identities or of a successful transfer.
func (p plannedInstance) checkImportQuota(id uint32, q linuxProjectQuota) error {
	v := p.instanceVolume
	if p.instanceScope.Validate() != nil || !q.forProject(id) ||
		v.bookedDiskBytes <= 0 || v.bookedDiskBytes%xfsQuotaBasicBlock != 0 || v.bookedInodes < 2 ||
		q.blockHard != uint64(v.bookedDiskBytes/xfsQuotaBasicBlock) || q.inodeHard != uint64(v.bookedInodes) ||
		q.blockSoft != 0 || q.inodeSoft != 0 || q.inodeCount < 2 ||
		q.realtimeHard != 0 || q.realtimeSoft != 0 || q.realtimeCount != 0 {
		return errImportQuota
	}
	// Compare in basic blocks to avoid overflowing a byte conversion.
	if q.blockCount > q.blockHard || q.inodeCount > q.inodeHard {
		return backend.ErrDemoteDataExceedsTier
	}
	return nil
}
