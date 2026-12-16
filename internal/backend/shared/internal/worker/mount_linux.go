package worker

import (
	"errors"
	"io"
	"os"
	"runtime"
	"strconv"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/migration"
)

var errIsolation = errors.New("cannot isolate migration worker")

// This code belongs exclusively to a disposable, trusted loader. Run
// as PID 1 of a fresh child PID namespace with the parent's procfs
// initially mounted. Never return its thread to a Go thread pool. The
// process must either exec after dropping privilege or terminate.
type loaderSpace struct{ loaderThread *isolatedThread }
type isolatedThread struct {
	loaderTID        int
	loaderMount      uint64
	loaderNSDevice   uint64
	receivedRoot     *acceptedRoot
	imageSpent       atomic.Bool
	volumeSpent      atomic.Bool
	inspectionResult atomic.Pointer[inspectedVolume]
	viewSpent        atomic.Bool
	viewMounted      atomic.Bool
	reductionSpent   atomic.Bool
	rightsReduced    atomic.Bool
	sealSpent        atomic.Bool
	filterSpent      atomic.Bool
	filterInstalled  atomic.Bool
	execSpent        atomic.Bool
}

// A loader process owns one irreversible entry. Even failure after the
// first check must not leave a fresh thread eligible for a second loan.
var loaderEntered atomic.Bool

// No namespace fallback. In particular, never change propagation before
// successful unshare and independent readback of this thread's namespace.
func enterLoaderSpace() (loaderSpace, error) {
	var none loaderSpace
	if unix.Getpid() != 1 || !loaderEntered.CompareAndSwap(false, true) {
		return none, errIsolation
	}
	runtime.LockOSThread()
	// /proc/self uses the PID namespace of the procfs mount. A child
	// which is PID 1 here must have a distinct PID there. Do not require
	// access to another process's /proc/1/ns/pid or CAP_SYS_PTRACE.
	var fs unix.Statfs_t
	outer, err := os.Readlink("/proc/self")
	if err != nil || unix.Statfs("/proc", &fs) != nil || fs.Type != unix.PROC_SUPER_MAGIC {
		return none, errIsolation
	}
	pid, err := strconv.ParseUint(outer, 10, 31)
	var self, mounts unix.Stat_t
	if err != nil || pid <= 1 || strconv.FormatUint(pid, 10) != outer ||
		unix.Stat("/proc/thread-self/ns/pid", &self) != nil || self.Ino == 0 || self.Dev == 0 ||
		unix.Stat("/proc/thread-self/ns/mnt", &mounts) != nil || mounts.Ino == 0 || mounts.Dev != self.Dev {
		return none, errIsolation
	}
	// All three switches are required. Read back each namespace on
	// this locked thread, using the original nsfs device as the anchor.
	paths := [...]string{"/proc/thread-self/ns/net", "/proc/thread-self/ns/ipc", "/proc/thread-self/ns/uts"}
	var observed [len(paths)]uint64
	for i, path := range paths {
		var before unix.Stat_t
		if unix.Stat(path, &before) != nil || before.Ino == 0 || before.Dev != self.Dev {
			return none, errIsolation
		}
		observed[i] = before.Ino
	}
	if unix.Unshare(unix.CLONE_NEWNET|unix.CLONE_NEWIPC|unix.CLONE_NEWUTS) != nil {
		return none, errIsolation
	}
	for i, path := range paths {
		var after unix.Stat_t
		if unix.Stat(path, &after) != nil || after.Dev != self.Dev || after.Ino == 0 || after.Ino == observed[i] {
			return none, errIsolation
		}
	}
	return loaderSpace{loaderThread: &isolatedThread{loaderTID: unix.Gettid(), loaderMount: mounts.Ino, loaderNSDevice: mounts.Dev}}, nil
}

func (s loaderSpace) onLoaderThread() bool {
	l := s.loaderThread
	var here unix.Stat_t
	return l != nil && unix.Getpid() == 1 && l.loaderTID == unix.Gettid() && l.loaderMount != 0 && l.loaderNSDevice != 0 &&
		unix.Stat("/proc/thread-self/ns/mnt", &here) == nil && here.Dev == l.loaderNSDevice && here.Ino == l.loaderMount
}

// Receiving and mounting are deliberately separate. The trusted source
// inspector still needs its descriptor and procfs before pivot. Keep
// the child's role attached to the accepted loan throughout.
type loaderVolume struct{ *acceptedRoot }
type acceptedRoot struct {
	loaderAnchor     treeAnchor
	loaderTransfer   migration.Transfer
	loaderCommitment rootExpectation
}

func (s loaderSpace) acceptVolume(image privateRuntime, endpoint *os.File, want rootExpectation, by time.Time) (loaderVolume, error) {
	if !s.onLoaderThread() || !image.belongsTo(s, want.loanRole) || s.loaderThread.viewSpent.Load() ||
		!s.loaderThread.volumeSpent.CompareAndSwap(false, true) {
		if endpoint != nil {
			_ = endpoint.Close()
		}
		return loaderVolume{}, errIsolation
	}
	a, t, err := receiveLoan(endpoint, want, by)
	if err != nil {
		return loaderVolume{}, errIsolation
	}
	s.loaderThread.receivedRoot = &acceptedRoot{loaderAnchor: a, loaderTransfer: t, loaderCommitment: want}
	return loaderVolume{acceptedRoot: s.loaderThread.receivedRoot}, nil
}

// A mounted view is still privileged. It cannot authorize execution.
type mountedView struct {
	viewThread *isolatedThread
}

const (
	// ST_NOSYMFOLLOW in Linux include/linux/statfs.h.
	// x/sys/unix exposes the mount attribute but not the statfs flag.
	statNoSymFollow = 0x2000
	mountClone      = unix.AT_EMPTY_PATH | unix.OPEN_TREE_CLONE | unix.OPEN_TREE_CLOEXEC
	mountEmptyPaths = unix.MOVE_MOUNT_F_EMPTY_PATH | unix.MOVE_MOUNT_T_EMPTY_PATH
	mountBasic      = unix.MOUNT_ATTR_NODEV | unix.MOUNT_ATTR_NOSUID
	mountData       = mountBasic | unix.MOUNT_ATTR_NOEXEC | unix.MOUNT_ATTR_NOSYMFOLLOW
	mountMask       = mountData | unix.MOUNT_ATTR_RDONLY
	mountRuntime    = mountBasic | unix.MOUNT_ATTR_RDONLY
)

// open_tree must see the original mounts in the calling thread's
// namespace. Make the detached copies first. Do not attach anything
// or change propagation on the host's existing mounts.
type privateMounts struct {
	mountThread  *isolatedThread
	privateMount uint64
}

func (s loaderSpace) unshareMounts() (privateMounts, error) {
	var after unix.Stat_t
	if !s.onLoaderThread() || !s.loaderThread.viewSpent.Load() ||
		unix.Unshare(unix.CLONE_NEWNS) != nil ||
		unix.Stat("/proc/thread-self/ns/mnt", &after) != nil || after.Ino == 0 || after.Dev != s.loaderThread.loaderNSDevice || after.Ino == s.loaderThread.loaderMount ||
		unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, "") != nil {
		return privateMounts{}, errIsolation
	}
	return privateMounts{mountThread: s.loaderThread, privateMount: after.Ino}, nil
}

func (s privateMounts) attachClone(fd, target int) error {
	l := s.mountThread
	var here unix.Stat_t
	if l == nil || !l.viewSpent.Load() || unix.Getpid() != 1 || unix.Gettid() != l.loaderTID ||
		s.privateMount == 0 || s.privateMount == l.loaderMount ||
		unix.Stat("/proc/thread-self/ns/mnt", &here) != nil || here.Dev != l.loaderNSDevice || s.privateMount != here.Ino ||
		unix.MoveMount(fd, "", target, "", mountEmptyPaths) != nil {
		return errIsolation
	}
	return nil
}

func (s privateMounts) attachMask(source, target int) error {
	mask, err := cloneRestricted(source, mountMask)
	if err != nil {
		return errIsolation
	}
	defer func() { _ = unix.Close(mask) }()
	return s.attachClone(mask, target)
}

// Clone just this mount, without submounts. Set restrictions while it is
// detached. Attach by pinned descriptor, never by a tenant-supplied path.
// The caller keeps the new mount descriptor until pivot.
func cloneRestricted(source int, attrs uint64) (int, error) {
	if attrs != mountData && attrs != mountMask {
		return -1, errIsolation
	}
	fd, err := unix.OpenTree(source, "", mountClone)
	if err != nil {
		return -1, errIsolation
	}
	flags := &unix.MountAttr{Attr_set: attrs, Propagation: unix.MS_PRIVATE}
	var fs unix.Statfs_t
	if unix.MountSetattr(fd, "", unix.AT_EMPTY_PATH, flags) != nil ||
		unix.Fstatfs(fd, &fs) != nil || fs.Flags&(unix.ST_NOSUID|unix.ST_NODEV) != unix.ST_NOSUID|unix.ST_NODEV ||
		(fs.Flags&unix.ST_RDONLY != 0) != (attrs&unix.MOUNT_ATTR_RDONLY != 0) ||
		(attrs&unix.MOUNT_ATTR_NOEXEC != 0 && fs.Flags&unix.ST_NOEXEC == 0) ||
		(attrs&unix.MOUNT_ATTR_NOSYMFOLLOW != 0 && fs.Flags&statNoSymFollow == 0) {
		_ = unix.Close(fd)
		return -1, errIsolation
	}
	return fd, nil
}

func mountEntry(parent int, name string, directoryOnly bool) (int, error) {
	flags := uint64(unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC)
	if directoryOnly {
		flags |= unix.O_DIRECTORY
	}
	return unix.Openat2(parent, name, &unix.OpenHow{Flags: flags, Resolve: resolveVolume})
}

// Use trusted empty objects from the read-only runtime. A masked
// mountpoint cannot be unlinked from a writable stage. No files are
// created in a volume and no marker or workspace bytes are read.
func (s privateMounts) hidePrivate(root, data int, v loaderVolume) error {
	marker, err := mountEntry(data, volumetree.ProjectMarker, false)
	if err != nil {
		return errIsolation
	}
	defer func() { _ = unix.Close(marker) }()
	empty, err := mountEntry(root, "empty-file", false)
	if err != nil {
		return errIsolation
	}
	defer func() { _ = unix.Close(empty) }()
	var st unix.Stat_t
	if unix.Fstat(marker, &st) != nil || !sameObservation(st, v.loaderAnchor.marker) ||
		unix.Fstat(empty, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size != 0 || st.Uid != 0 || st.Mode&0022 != 0 {
		return errIsolation
	}
	if s.attachMask(empty, marker) != nil {
		return errIsolation
	}

	scratch, err := mountEntry(data, volumetree.WritablePaths, true)
	if err == unix.ENOENT {
		return nil
	}
	if err != nil {
		return errIsolation
	}
	defer func() { _ = unix.Close(scratch) }()
	if v.loaderCommitment.loanRole != stoppedTree {
		return errIsolation
	}
	blank, err := mountEntry(root, "empty-dir", true)
	if err != nil {
		return errIsolation
	}
	defer func() { _ = unix.Close(blank) }()
	if unix.Fstat(blank, &st) != nil || st.Uid != 0 || st.Mode&0022 != 0 || !blankDirectory(blank) {
		return errIsolation
	}
	return s.attachMask(blank, scratch)
}

func blankDirectory(pin int) bool {
	fd, err := unix.Openat2(pin, ".", &unix.OpenHow{Flags: readDirectory, Resolve: resolveVolume})
	if err != nil {
		return false
	}
	dir := os.NewFile(uintptr(fd), "workspace mask")
	defer func() { _ = dir.Close() }()
	names, err := dir.Readdirnames(1)
	return len(names) == 0 && err == io.EOF
}

// Attach the loader's private runtime over a fixed mount point visible
// only in the new namespace, with no host bundle lookup. This
// method borrows both descriptors. The loader still owes their closure.
func (s loaderSpace) mountVolume(image privateRuntime, ready inspectedVolume) (mountedView, error) {
	var none mountedView
	v := ready.forMount
	if !s.onLoaderThread() {
		return none, errIsolation
	}
	proof := s.loaderThread.inspectionResult.Load()
	if proof == nil || proof.forMount != v || v.acceptedRoot == nil ||
		!image.belongsTo(s, v.loaderCommitment.loanRole) || v.acceptedRoot != s.loaderThread.receivedRoot || v.loaderAnchor.volume == nil ||
		v.loaderTransfer.Validate() != nil ||
		!s.loaderThread.viewSpent.CompareAndSwap(false, true) {
		return none, errIsolation
	}

	// Hold independent references. A concurrent descriptor close cannot
	// redirect one of the mount operations to a newly opened object.
	// fsmount already produced a detached, private mount. Linux
	// 5.15 cannot clone this unattached mount with open_tree.
	root, err := duplicateMount(image.imageRoot)
	if err != nil {
		return none, errIsolation
	}
	defer func() { _ = unix.Close(root) }()
	a := v.loaderAnchor
	source, err := duplicateMount(a.volume)
	if err != nil {
		return none, errIsolation
	}
	defer func() { _ = unix.Close(source) }()
	var fs unix.Statfs_t
	var st unix.Stat_t
	if unix.Fstat(root, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Uid != 0 || st.Mode&0022 != 0 ||
		unix.Fstatfs(root, &fs) != nil || !runtimeRestricted(fs) ||
		unix.Fstatfs(source, &fs) != nil || fs.Type != unix.XFS_SUPER_MAGIC ||
		unix.Fstat(source, &st) != nil || !sameObservation(st, a.root) {
		return none, errIsolation
	}
	attrs := uint64(mountData)
	if v.loaderCommitment.loanRole == stoppedTree {
		attrs = mountMask
	}
	data, err := cloneRestricted(source, attrs)
	if err != nil {
		return none, errIsolation
	}
	defer func() { _ = unix.Close(data) }()
	private, err := s.unshareMounts()
	if err != nil {
		return none, errIsolation
	}
	at, err := unix.Openat2(unix.AT_FDCWD, "/tmp", &unix.OpenHow{
		Flags:   unix.O_CLOEXEC | unix.O_PATH | unix.O_DIRECTORY,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return none, errIsolation
	}
	defer func() { _ = unix.Close(at) }()
	if private.attachClone(root, at) != nil {
		return none, errIsolation
	}
	target, err := mountEntry(root, "volume", true)
	if err != nil {
		return none, errIsolation
	}
	defer func() { _ = unix.Close(target) }()
	if private.attachClone(data, target) != nil || unix.Fstat(data, &st) != nil || !sameObservation(st, a.root) ||
		private.hidePrivate(root, data, v) != nil || unix.Fstat(data, &st) != nil || !sameObservation(st, a.root) ||
		unix.Fchdir(root) != nil ||
		unix.PivotRoot(".", ".") != nil || unix.Unmount(".", unix.MNT_DETACH) != nil || unix.Chdir("/") != nil {
		return none, errIsolation
	}
	s.loaderThread.viewMounted.Store(true)
	return mountedView{viewThread: s.loaderThread}, nil
}

func duplicateMount(file *os.File) (int, error) {
	conn, err := file.SyscallConn()
	if err != nil {
		return -1, errIsolation
	}
	fd := -1
	err = conn.Control(func(raw uintptr) { fd, _ = unix.FcntlInt(raw, unix.F_DUPFD_CLOEXEC, 5) })
	if err != nil || fd < 0 {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
		return -1, errIsolation
	}
	return fd, nil
}
