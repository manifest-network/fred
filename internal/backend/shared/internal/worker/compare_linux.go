package worker

import (
	"context"
	"crypto/sha256"
	"hash"
	"maps"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/migration"
)

// Only the transfer and the ordered, versioned digest cross the host
// boundary together with sparse requirements. Never transmit host inode
// numbers, directory handles, marker bytes, tenant names or link targets
// as verification instructions.
type treeSummary struct {
	scope  [sha256.Size]byte
	digest [sha256.Size]byte
	sparse []sparseFile
}
type sparseFile struct {
	ordinal int // one-based position of the first name, in byte order
	gaps    []hole
}

// The observations deliberately have different Go representations.
// Neither a match nor a summary authorizes a launch or adoption.
type stoppedObservation struct{ sourceSummary *treeSummary }
type receivedObservation struct{ stageSummary *treeSummary }

func (a treeAnchor) observeStopped(ctx context.Context, t migration.Transfer) (stoppedObservation, error) {
	got, err := a.observeTree(ctx, stoppedTree, t)
	if err != nil {
		return stoppedObservation{}, err
	}
	return stoppedObservation{sourceSummary: got}, nil
}

func (a treeAnchor) observeReceived(ctx context.Context, t migration.Transfer) (receivedObservation, error) {
	got, err := a.observeTree(ctx, stagedTree, t)
	if err != nil {
		return receivedObservation{}, err
	}
	return receivedObservation{stageSummary: got}, nil
}

func (a stoppedObservation) matches(b receivedObservation, t migration.Transfer) bool {
	return a.describeTree().matches(b, t)
}

func (d comparisonDescription) matches(b receivedObservation, t migration.Transfer) bool {
	after := b.stageSummary
	if _, err := d.descriptionCount(t); err != nil || after == nil || d.describedTransfer != after.scope ||
		d.describedTree != after.digest {
		return false
	}
	got := after.sparse
	for _, file := range d.requiredHoles {
		for len(got) != 0 && got[0].ordinal < file.ordinal {
			got = got[1:]
		}
		if len(got) == 0 || got[0].ordinal != file.ordinal || !preservesHoles(file.gaps, got[0].gaps) {
			return false
		}
		got = got[1:]
	}
	return true
}

// Observe only a quiescent volume whose root, marker and project the
// owner has already attested. Check names and link closure before any
// file read. The second pass uses sorted, root-relative O_PATH lookups,
// rechecking each entry against that inventory before inspecting it.
func (a treeAnchor) observeTree(ctx context.Context, side treeSide, t migration.Transfer) (*treeSummary, error) {
	scope, err := t.Digest()
	if err != nil {
		return nil, errTree
	}
	tree, err := a.inventory(ctx, side)
	if err != nil {
		return nil, err
	}
	root, err := a.checkRoot(side)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	proc, err := openProcDescriptors()
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(proc) }()
	reader := treeReader{
		rootFD: int(root.Fd()), procFD: proc, attrs: newAttributeReader(), files: newContentReader(),
	}
	h := sha256.New()
	_, _ = h.Write([]byte("fred/tree/v1\x00"))
	_, _ = h.Write(scope[:])
	targets := a.bindings.Targets()
	writeNumber(h, uint64(len(targets)))
	for _, name := range targets {
		writeField(h, []byte(name))
	}
	names := slices.Sorted(maps.Keys(tree.entries))
	writeNumber(h, uint64(len(names)))
	var sparse []sparseFile
	for i, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		st := tree.entries[name]
		first := tree.groups[st.Ino].first
		writeField(h, []byte(name))
		writeField(h, []byte(first))
		gaps, err := reader.inspectMember(ctx, h, name, first, st)
		if err != nil {
			return nil, err
		}
		if len(gaps) > 0 {
			sparse = append(sparse, sparseFile{ordinal: i + 1, gaps: gaps})
		}
	}
	again, err := a.checkRoot(side)
	if err != nil {
		return nil, err
	}
	_ = again.Close()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &treeSummary{scope: scope, digest: [sha256.Size]byte(h.Sum(nil)), sparse: sparse}, nil
}

type treeReader struct {
	rootFD, procFD int
	attrs          *attributeReader
	files          *contentReader
}

const descriptorPath = "/proc/self/fd"

// Linux O_PATH does not support ordinary reads. Reopen that exact pinned
// inode via the trusted local procfs instead of resolving a tenant name
// a second time as a potentially different file or device.
func openProcDescriptors() (int, error) {
	fd, err := unix.Open(descriptorPath, readDirectory, 0)
	if err != nil {
		return -1, errTree
	}
	var fs unix.Statfs_t
	if unix.Fstatfs(fd, &fs) != nil || fs.Type != unix.PROC_SUPER_MAGIC {
		_ = unix.Close(fd)
		return -1, errTree
	}
	return fd, nil
}

func (r treeReader) pinMember(name string, want unix.Stat_t) (int, error) {
	pin, err := unix.Openat2(r.rootFD, name, &unix.OpenHow{
		Flags: unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_PATH, Resolve: resolveVolume,
	})
	if err != nil {
		return -1, errTree
	}
	var st unix.Stat_t
	if unix.Fstat(pin, &st) != nil || !sameObservation(want, st) {
		_ = unix.Close(pin)
		return -1, errTree
	}
	return pin, nil
}

func (r treeReader) openPinned(pin int, want unix.Stat_t) (int, error) {
	kind := want.Mode & unix.S_IFMT
	if kind != unix.S_IFREG && kind != unix.S_IFDIR {
		return -1, errTree
	}
	fd, err := unix.Openat(r.procFD, strconv.Itoa(pin), unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOATIME|unix.O_NOCTTY|unix.O_NONBLOCK, 0)
	if err != nil {
		return -1, errTree
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || !sameObservation(want, st) {
		_ = unix.Close(fd)
		return -1, errTree
	}
	return fd, nil
}

func (r treeReader) inspectMember(ctx context.Context, h hash.Hash, name, first string, st unix.Stat_t) ([]hole, error) {
	pin, err := r.pinMember(name, st)
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(pin) }()
	// The representative supplies metadata and payload exactly once.
	// All other names were bound to it in the same hash stream.
	if name != first {
		return nil, nil
	}
	switch st.Mode & unix.S_IFMT {
	case unix.S_IFLNK:
		return nil, r.readSymbolic(h, pin, name, st)
	case unix.S_IFREG, unix.S_IFDIR:
		fd, err := r.openPinned(pin, st)
		if err != nil {
			return nil, errTree
		}
		defer func() { _ = unix.Close(fd) }()
		meta, err := r.attrs.readMetadata(ctx, fd, st)
		if err != nil {
			return nil, err
		}
		_, _ = h.Write(meta.metadataSHA256[:])
		if st.Mode&unix.S_IFMT == unix.S_IFDIR {
			return nil, nil
		}
		contents, err := r.files.readRegular(ctx, fd, st)
		if err != nil {
			return nil, err
		}
		_, _ = h.Write(contents.logicalSHA256[:])
		return contents.holes, nil
	default:
		return nil, errTree
	}
}

// The deployment's Linux 5.15 has no listxattrat. Anchor llistxattr at
// the pinned parent, with a single component in the final position. It
// must not follow the link. Refuse any attribute on a symlink, and take
// the target directly from the pinned symlink descriptor.
func (r treeReader) readSymbolic(h hash.Hash, pin int, name string, want unix.Stat_t) error {
	i := strings.LastIndexByte(name, '/')
	if i <= 0 || want.Size <= 0 || want.Size >= volumetree.MaxPathBytes {
		return errTree
	}
	parent, err := unix.Openat2(r.rootFD, name[:i], &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_CLOEXEC | unix.O_DIRECTORY | unix.O_NOFOLLOW, Resolve: resolveVolume,
	})
	if err != nil {
		return errTree
	}
	defer func() { _ = unix.Close(parent) }()
	base := name[i+1:]
	before, err := listedIdentity(parent, base)
	if err != nil || !sameObservation(want, before) {
		return errTree
	}
	if n, err := unix.Llistxattr(descriptorPath+"/"+strconv.Itoa(parent)+"/"+base, nil); err != nil || n != 0 {
		return errMetadata
	}
	var target [volumetree.MaxPathBytes]byte
	n, err := unix.Readlinkat(pin, "", target[:])
	if err != nil || int64(n) != want.Size {
		return errTree
	}
	after, err := listedIdentity(parent, base)
	if err != nil || !sameObservation(want, after) {
		return errTree
	}
	meta, err := metadataHash(want)
	if err != nil {
		return err
	}
	writeNumber(meta, 0)
	_, _ = h.Write(meta.Sum(nil))
	writeField(h, target[:n])
	return nil
}
