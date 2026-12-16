package worker

import (
	"crypto/sha256"
	"hash"
	"io"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// A deployment qualifies one exact release on a kernel and role. The
// digest is a trusted local input. It never comes from the provisioning
// directory, a tenant, or the other endpoint of the transfer.
type runtimeTarget struct {
	imageRole   treeSide
	imageDigest [sha256.Size]byte
}

// No raw host directory is a runtime. Each image belongs to one
// disposable loader and is closed after that loader pivots.
type privateRuntime struct {
	imageOwner *isolatedThread
	imageRole  treeSide
	imageRoot  *os.File
}

func (i privateRuntime) belongsTo(s loaderSpace, role treeSide) bool {
	if i.imageOwner == nil || i.imageOwner != s.loaderThread || !i.imageOwner.imageSpent.Load() ||
		i.imageRoot == nil || role != i.imageRole || (role != stoppedTree && role != stagedTree) {
		return false
	}
	st, err := i.imageRoot.Stat()
	return err == nil && st.IsDir()
}

const (
	maxRuntimeFiles = 64
	maxRuntimeBytes = 64 << 20
)

// Local bundles are flat. Recreate the dynamic loader and library
// directories ourselves. No archives, symlinks, environment, devices,
// capabilities or other metadata are imported.
func runtimePath(name string) string {
	switch name {
	case "rsync", "bridge":
		return name
	case "ld-linux-x86-64.so.2":
		return "lib64/" + name
	}
	stem, version, ok := strings.Cut(name, ".so.")
	if len(name) > 255 || !strings.HasPrefix(stem, "lib") || len(stem) == 3 || !ok || version == "" {
		return ""
	}
	for _, ch := range name {
		if ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' ||
			ch == '.' || ch == '-' || ch == '_' || ch == '+' {
			continue
		}
		return ""
	}
	return "usr/lib/" + name
}

func (t runtimeTarget) runtimeHash() (hash.Hash, error) {
	var host unix.Utsname
	if runtime.GOARCH != "amd64" || t.imageRole.dataRights() == 0 || t.imageDigest == [sha256.Size]byte{} ||
		unix.Uname(&host) != nil || host.Release[0] == 0 {
		return nil, errIsolation
	}
	h := sha256.New()
	_, _ = h.Write([]byte("fred/rsync-runtime/v1\x00"))
	writeField(h, []byte(runtime.GOARCH))
	writeField(h, []byte(unix.ByteSliceToString(host.Release[:])))
	writeNumber(h, uint64(t.imageRole))
	return h, nil
}

// An unattached mount has no host pathname. The entire copy is
// disposable, including on a failed write, hash mismatch or crash.
type runtimeDraft struct{ draftMount *os.File }

func (s loaderSpace) buildRuntime(bundle *os.File, target runtimeTarget) (privateRuntime, error) {
	var none privateRuntime
	l := s.loaderThread
	if !s.onLoaderThread() || bundle == nil || l.volumeSpent.Load() || l.viewSpent.Load() ||
		!serviceCredential() || !l.imageSpent.CompareAndSwap(false, true) {
		return none, errIsolation
	}
	h, err := target.runtimeHash()
	rights, rightsErr := callingRights()
	if err != nil || rightsErr != nil || !rights.bootstrapFor(target.imageRole) ||
		rights[0].Effective != uint32(loaderRights) {
		return none, errIsolation
	}
	draft, err := s.runtimeMount()
	if err != nil {
		return none, errIsolation
	}
	if draft.populateRuntime(bundle, h) != nil || [sha256.Size]byte(h.Sum(nil)) != target.imageDigest ||
		!s.onLoaderThread() || !draft.freezeRuntime() {
		_ = draft.draftMount.Close()
		return none, errIsolation
	}
	return privateRuntime{imageOwner: l, imageRole: target.imageRole, imageRoot: draft.draftMount}, nil
}

func (s loaderSpace) runtimeMount() (runtimeDraft, error) {
	var none runtimeDraft
	if !s.onLoaderThread() || !s.loaderThread.imageSpent.Load() {
		return none, errIsolation
	}
	fd, err := unix.Fsopen("tmpfs", unix.FSOPEN_CLOEXEC)
	if err != nil {
		return none, errIsolation
	}
	defer func() { _ = unix.Close(fd) }()
	if unix.FsconfigSetString(fd, "size", strconv.Itoa(maxRuntimeBytes)) != nil ||
		unix.FsconfigSetString(fd, "nr_inodes", strconv.Itoa(maxRuntimeFiles+16)) != nil ||
		unix.FsconfigSetString(fd, "mode", "0755") != nil ||
		unix.FsconfigSetString(fd, "uid", "0") != nil || unix.FsconfigSetString(fd, "gid", "0") != nil ||
		unix.FsconfigCreate(fd) != nil {
		return none, errIsolation
	}
	m, err := unix.Fsmount(fd, unix.FSMOUNT_CLOEXEC, mountBasic)
	if err != nil {
		return none, errIsolation
	}
	return runtimeDraft{draftMount: os.NewFile(uintptr(m), "private runtime")}, nil
}

func (d runtimeDraft) freezeRuntime() bool {
	if d.draftMount == nil {
		return false
	}
	defer runtime.KeepAlive(d.draftMount)
	fd := int(d.draftMount.Fd())
	var fs unix.Statfs_t
	return unix.MountSetattr(fd, "", unix.AT_EMPTY_PATH, &unix.MountAttr{Attr_set: mountRuntime, Propagation: unix.MS_PRIVATE}) == nil &&
		unix.Fstatfs(fd, &fs) == nil && fs.Type == unix.TMPFS_MAGIC && runtimeRestricted(fs)
}

func runtimeRestricted(fs unix.Statfs_t) bool {
	const required = unix.ST_RDONLY | unix.ST_NODEV | unix.ST_NOSUID
	return fs.Flags&(required|unix.ST_NOEXEC) == required
}

// Each regular file consumes whole pages in the private tmpfs. Bound
// the allocation before copying so the last write cannot exceed it.
func runtimeCharge(size int64) int64 {
	if size <= 0 || size > maxRuntimeBytes {
		return 0
	}
	page := int64(os.Getpagesize())
	return (size + page - 1) / page * page
}

func (d runtimeDraft) populateRuntime(bundle *os.File, h hash.Hash) error {
	if d.draftMount == nil || bundle == nil || h == nil {
		return errIsolation
	}
	defer runtime.KeepAlive(d.draftMount)
	var st unix.Stat_t
	root, err := duplicateMount(bundle)
	if err != nil {
		return errIsolation
	}
	defer func() { _ = unix.Close(root) }()
	if unix.Fstat(root, &st) != nil || st.Uid != 0 || st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&0022 != 0 {
		return errIsolation
	}
	// Use a fresh directory offset even when the parent has inspected
	// this bundle. Refuse an unbounded or incomplete input list.
	fd, err := unix.Openat2(root, ".", &unix.OpenHow{Flags: readDirectory, Resolve: resolveVolume})
	if err != nil {
		return errIsolation
	}
	dir := os.NewFile(uintptr(fd), "runtime listing")
	names, err := dir.Readdirnames(maxRuntimeFiles + 1)
	if dir.Close() != nil || err != nil || len(names) > maxRuntimeFiles ||
		!slices.Contains(names, "rsync") || !slices.Contains(names, "bridge") ||
		!slices.Contains(names, "ld-linux-x86-64.so.2") || !slices.Contains(names, "libc.so.6") {
		return errIsolation
	}
	slices.Sort(names)
	dst := int(d.draftMount.Fd())
	for _, sub := range []string{"lib64", "usr", "usr/lib", "volume", "empty-dir"} {
		if unix.Mkdirat(dst, sub, 0755) != nil || unix.Fchownat(dst, sub, 0, 0, unix.AT_SYMLINK_NOFOLLOW) != nil ||
			unix.Fchmodat(dst, sub, 0755, 0) != nil {
			return errIsolation
		}
	}
	empty, err := d.runtimeFile("empty-file", 0444)
	if err != nil || empty.Close() != nil {
		return errIsolation
	}
	proc, err := openProcDescriptors()
	if err != nil {
		return errIsolation
	}
	defer func() { _ = unix.Close(proc) }()
	reader := treeReader{rootFD: root, procFD: proc}
	writeNumber(h, uint64(len(names)))
	left := int64(maxRuntimeBytes)
	for _, name := range names {
		path := runtimePath(name)
		if path == "" {
			return errIsolation
		}
		st, err := listedIdentity(root, name)
		charge := runtimeCharge(st.Size)
		if err != nil || st.Uid != 0 || st.Mode&unix.S_IFMT != unix.S_IFREG ||
			st.Nlink != 1 || st.Mode&06022 != 0 || charge == 0 || charge > left {
			return errIsolation
		}
		left -= charge
		writeField(h, []byte(name))
		writeNumber(h, uint64(st.Size))
		if err := d.copyAsset(reader, name, path, st, h); err != nil {
			return errIsolation
		}
	}
	return nil
}

func (d runtimeDraft) runtimeFile(path string, mode uint32) (*os.File, error) {
	if d.draftMount == nil {
		return nil, errIsolation
	}
	fd, err := unix.Openat2(int(d.draftMount.Fd()), path, &unix.OpenHow{
		Flags: unix.O_CLOEXEC | unix.O_CREAT | unix.O_EXCL | unix.O_WRONLY | unix.O_NOFOLLOW,
		Mode:  uint64(mode), Resolve: resolveVolume,
	})
	runtime.KeepAlive(d.draftMount)
	if err != nil {
		return nil, errIsolation
	}
	if unix.Fchown(fd, 0, 0) != nil || unix.Fchmod(fd, mode) != nil {
		_ = unix.Close(fd)
		return nil, errIsolation
	}
	return os.NewFile(uintptr(fd), "runtime entry"), nil
}

// Hash the bytes written from the pinned regular inode. Checking an
// earlier read alone would allow a replacement between hashing and copy.
func (d runtimeDraft) copyAsset(r treeReader, name, path string, st unix.Stat_t, h hash.Hash) error {
	pin, err := r.pinMember(name, st)
	if err != nil {
		return errIsolation
	}
	defer func() { _ = unix.Close(pin) }()
	fd, err := r.openPinned(pin, st)
	if err != nil {
		return errIsolation
	}
	src := os.NewFile(uintptr(fd), "runtime input")
	defer func() { _ = src.Close() }()
	mode := uint32(0555)
	if strings.HasPrefix(path, "usr/lib/") {
		mode = 0444
	}
	dst, err := d.runtimeFile(path, mode)
	if err != nil {
		return errIsolation
	}
	n, err := io.CopyN(io.MultiWriter(dst, h), src, st.Size)
	var after unix.Stat_t
	if dst.Close() != nil || err != nil || n != st.Size || unix.Fstat(fd, &after) != nil || !sameObservation(st, after) {
		return errIsolation
	}
	return nil
}
