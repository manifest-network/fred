package docker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"strconv"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/fsidentity"
)

// QCMD(Q_XSETQLIM, PRJQUOTA). Set both hard limits and clear soft
// limits in a single synchronous operation on this filesystem.
const (
	xfsSetImportLimits uintptr = 'X'<<16 | 4<<8 | 2
	xfsImportMask              = 1 | 2 | 4 | 8 // ISOFT, IHARD, BSOFT, BHARD
)

// Only a selected, booked durable instance can describe the limits.
// Never copy a source project number or recompute from local defaults.
func (p plannedInstance) importLimits(id uint32) (linuxProjectQuota, error) {
	var none linuxProjectQuota
	v := p.instanceVolume
	if p.instanceScope.Validate() != nil || id == 0 || id == math.MaxUint32 ||
		v.bookedDiskBytes <= 0 || v.bookedDiskBytes%xfsQuotaBasicBlock != 0 || v.bookedInodes < 2 {
		return none, errImportQuota
	}
	return linuxProjectQuota{version: 1, flags: xfsProjectFlag, mask: xfsImportMask, id: id,
		blockHard: uint64(v.bookedDiskBytes / xfsQuotaBasicBlock), inodeHard: uint64(v.bookedInodes)}, nil
}

func (q linuxProjectQuota) matchesLimits(limits linuxProjectQuota) bool {
	return q.forProject(limits.id) && limits.blockHard != 0 && limits.inodeHard >= 2 &&
		q.blockHard == limits.blockHard && q.inodeHard == limits.inodeHard && q.blockSoft == 0 && q.inodeSoft == 0 &&
		q.realtimeHard == 0 && q.realtimeSoft == 0 && q.realtimeCount == 0
}

// The stage is still empty and has not been assigned the project.
// A helper subprocess could outlive the lock and change a reused ID.
func (a *allocatedImport) setImportQuota(ctx context.Context) error {
	if err := a.checkStageRoot(ctx); err != nil {
		return err
	}
	id := a.allocatedName.importID
	limits, err := a.stageWork.selectedImport.importLimits(id)
	if err != nil {
		return err
	}
	if err := a.checkInitialEntries(); err != nil {
		return err
	}
	if err := neutralImportDirectory(a.allocatedDirectory); err != nil {
		return err
	}
	_, err = readImportQuota(ctx, a.allocatedDirectory, id)
	if !errors.Is(err, errAbsentProject) {
		return errImportQuota
	}
	if err := a.checkStageRoot(ctx); err != nil {
		return err
	}
	raw, err := a.allocatedDirectory.SyscallConn()
	if err != nil {
		return err
	}
	var errno unix.Errno
	err = raw.Control(func(fd uintptr) {
		_, _, errno = unix.Syscall6(unix.SYS_QUOTACTL_FD, fd, xfsSetImportLimits, uintptr(id),
			uintptr(unsafe.Pointer(&limits)), 0, 0) // #nosec G103 -- Linux fs_disk_quota v1 input
	})
	if err != nil {
		return err
	}
	if errno != 0 {
		return fmt.Errorf("set XFS import quotas: %w", errno)
	}
	row, err := readImportQuota(ctx, a.allocatedDirectory, id)
	if err != nil {
		return err
	}
	if !row.matchesLimits(limits) || row.inodeCount != 0 || row.blockCount != 0 {
		return errImportQuota
	}
	return nil
}

const linuxRTInherit = 0x00000100 // FS_XFLAG_RTINHERIT

func neutralImportDirectory(dir *os.File) error {
	attr, err := readXFSProjectAttributes(dir)
	if err != nil || attr.ProjectID != 0 || attr.XFlags&(linuxFSXFlagProjInherit|linuxRTInherit) != 0 {
		return errImportSetup
	}
	if _, err := unix.Fgetxattr(int(dir.Fd()), "system.posix_acl_default", nil); !errors.Is(err, unix.ENODATA) {
		return errImportSetup
	}
	return nil
}

func (a *allocatedImport) checkRootProject(ctx context.Context) error {
	if err := a.checkStageRoot(ctx); err != nil {
		return err
	}
	attr, err := readXFSProjectAttributes(a.allocatedDirectory)
	if err != nil || attr.ProjectID != a.allocatedName.importID ||
		attr.XFlags&(linuxFSXFlagProjInherit|linuxRTInherit) != linuxFSXFlagProjInherit {
		return errImportSetup
	}
	return a.stageWork.recheckGrant()
}

// Reuse the pinned directory. An intervening read of project attributes
// may block, so check the grant again immediately before the ioctl.
func (a *allocatedImport) tagImport(ctx context.Context) error {
	if err := a.checkStageRoot(ctx); err != nil {
		return err
	}
	attr, err := readXFSProjectAttributes(a.allocatedDirectory)
	if err != nil || attr.ProjectID != 0 || attr.XFlags&(linuxFSXFlagProjInherit|linuxRTInherit) != 0 {
		return errImportSetup
	}
	attr.ProjectID = a.allocatedName.importID
	attr.XFlags |= linuxFSXFlagProjInherit
	if err := a.checkStageRoot(ctx); err != nil {
		return err
	}
	errno := xfsAttributeIoctl(int(a.allocatedDirectory.Fd()), linuxFSIOCFSSetXAttr, &attr)
	runtime.KeepAlive(a.allocatedDirectory)
	if errno != 0 {
		return errno
	}
	return nil
}

// Separate creation, write and sync. Losing the claim between any two
// effects leaves the exact partial stage for charged recovery.
func (a *allocatedImport) writeImportMarker(ctx context.Context) (err error) {
	if err := a.checkRootProject(ctx); err != nil {
		return err
	}
	file, err := a.allocatedRoot.OpenFile(projectIDFile, os.O_CREATE|os.O_EXCL|os.O_WRONLY|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	if _, err := a.pinnedImportMarker(file); err != nil {
		return err
	}
	data := strconv.FormatUint(uint64(a.allocatedName.importID), 10)
	if err := a.checkRootProject(ctx); err != nil {
		return err
	}
	if _, err := file.WriteString(data); err != nil {
		return err
	}
	if _, err := a.pinnedImportMarker(file); err != nil {
		return err
	}
	if err := a.checkRootProject(ctx); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	return a.holdCreatedImport(file)
}

func (a *allocatedImport) configureImport(ctx context.Context) (freshImport, error) {
	var none freshImport
	if err := a.setImportQuota(ctx); err != nil {
		return none, err
	}
	id := a.allocatedName.importID
	if err := a.tagImport(ctx); err != nil {
		return none, err
	}
	if err := a.checkRootProject(ctx); err != nil {
		return none, err
	}
	if err := a.checkInitialEntries(); err != nil {
		return none, err
	}
	if err := a.writeImportMarker(ctx); err != nil {
		return none, err
	}
	if err := a.checkRootProject(ctx); err != nil {
		return none, err
	}
	if err := a.allocatedDirectory.Sync(); err != nil {
		return none, err
	}
	if err := a.checkRootProject(ctx); err != nil {
		return none, err
	}
	if err := a.checkInitialEntries(projectIDFile); err != nil {
		return none, err
	}
	marker, err := a.checkImportMarker()
	if err != nil {
		return none, err
	}
	row, err := readImportQuota(ctx, a.allocatedDirectory, id)
	if err != nil {
		return none, err
	}
	if err := a.stageWork.selectedImport.checkImportQuota(id, row); err != nil {
		return none, err
	}
	if row.inodeCount != 2 {
		return none, errImportQuota
	}
	if err := a.checkStageRoot(ctx); err != nil {
		return none, err
	}
	return freshImport{freshName: a.allocatedName, freshRoot: a.allocatedIdentity, freshMarker: marker}, nil
}

// The marker must itself have inherited the new project. A file
// containing the right number on the wrong project is insufficient.
func (a *allocatedImport) pinnedImportMarker(file *os.File) (uint64, error) {
	return a.allocatedName.confirmImportMarker(a.allocatedDirectory, a.allocatedIdentity, file)
}

func (n xfsImportName) confirmImportMarker(dir *os.File, root fsidentity.Identity, file *os.File) (uint64, error) {
	return checkProjectMarker(dir, root, file, n.importID)
}

// Both roles require the same local marker checks. A marker supplies
// no authority to choose the project or to reopen a different volume.
func checkProjectMarker(dir *os.File, root fsidentity.Identity, file *os.File, project uint32) (uint64, error) {
	st, err := importEntryStat(dir, projectIDFile)
	if err != nil || st.Dev != root.Device || st.Ino == 0 || st.Ino == root.Inode ||
		st.Mode != unix.S_IFREG|0o600 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return 0, errImportSetup
	}
	var pinned unix.Stat_t
	if unix.Fstat(int(file.Fd()), &pinned) != nil || pinned.Ino != st.Ino || pinned.Dev != st.Dev || pinned.Nlink != 1 {
		return 0, errImportSetup
	}
	attr, err := readXFSProjectAttributes(file)
	if err != nil || project == 0 || attr.ProjectID != project {
		return 0, errImportSetup
	}
	return pinned.Ino, nil
}

func (a *allocatedImport) checkImportMarker() (uint64, error) {
	file := a.stageWork.pendingFiles.heldMarker
	if file == nil {
		return 0, errImportSetup
	}
	ino, err := a.pinnedImportMarker(file)
	if err != nil || !containsProjectID(file, a.allocatedName.importID) {
		return 0, errImportSetup
	}
	return ino, nil
}

func containsProjectID(file *os.File, id uint32) bool {
	data, err := io.ReadAll(io.NewSectionReader(file, 0, 11))
	return err == nil && string(data) == strconv.FormatUint(uint64(id), 10)
}
