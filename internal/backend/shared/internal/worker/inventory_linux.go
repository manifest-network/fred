package worker

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/fstree"
)

var errTree = errors.New("cannot establish complete migration tree")

const (
	maxTreeEntries = 1 << 18
	maxTreeNames   = 32 << 20
	resolveVolume  = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV
)

type treeSide uint8

const (
	stoppedTree treeSide = iota + 1
	stagedTree
)

// The storage owner must supply the attested root and local marker
// identities, the exact instance and independent exclusion of writers.
// A successful inventory is a necessary observation under those
// assumptions. It cannot attest XFS project ownership or grant access.
type treeAnchor struct {
	volume       *os.File
	root, marker unix.Stat_t
	bindings     volumetree.Bindings
}

type linkGroup struct {
	first string
	count int
}

// All objects are on the same device and mount. Inode numbers stay local.
// The first name by byte order represents the group on either host.
type treeInventory struct {
	entries map[string]unix.Stat_t
	groups  map[uint64]linkGroup
}

type inventoryWalk struct {
	tree          treeInventory
	bindings      volumetree.Bindings
	device        uint64
	nameBytesLeft int
	parents       []string
}

// inventory checks the entire durable namespace before reading any
// tenant payload or extended attribute. An external hard link can
// otherwise expose another volume even through a no-follow open.
func (a treeAnchor) inventory(ctx context.Context, side treeSide) (treeInventory, error) {
	var none treeInventory
	if ctx == nil || (side != stoppedTree && side != stagedTree) ||
		a.volume == nil || a.root.Mode&unix.S_IFMT != unix.S_IFDIR || a.root.Ino == 0 ||
		a.marker.Mode&unix.S_IFMT != unix.S_IFREG || a.marker.Nlink != 1 ||
		a.marker.Dev != a.root.Dev || a.marker.Ino == 0 || a.marker.Ino == a.root.Ino ||
		len(a.bindings.Targets()) == 0 {
		return none, errTree
	}
	if err := ctx.Err(); err != nil {
		return none, err
	}
	root, err := a.checkRoot(side)
	if err != nil {
		return none, err
	}
	defer func() { _ = root.Close() }()
	w := inventoryWalk{
		tree:     treeInventory{entries: make(map[string]unix.Stat_t), groups: make(map[uint64]linkGroup)},
		bindings: a.bindings, device: a.root.Dev, nameBytesLeft: maxTreeNames,
	}
	for _, top := range a.bindings.Roots() {
		name, err := fstree.ParseName(top)
		if err != nil {
			return none, errTree
		}
		w.parents = nil
		report, err := fstree.WalkBeneath(ctx, root, name, &w)
		if cause := ctx.Err(); cause != nil {
			return none, cause
		}
		if err != nil || !report.Complete() {
			return none, errTree
		}
	}
	if !w.complete() {
		return none, errTree
	}
	again, err := a.checkRoot(side)
	if err != nil {
		return none, err
	}
	_ = again.Close()
	if err := ctx.Err(); err != nil {
		return none, err
	}
	return w.tree, nil
}

// Open a distinct directory description. Reading a dup would share
// the caller's offset and could hide entries on subsequent observations.
func (a treeAnchor) checkRoot(side treeSide) (*os.File, error) {
	conn, err := a.volume.SyscallConn()
	if err != nil {
		return nil, errTree
	}
	var root *os.File
	err = conn.Control(func(fd uintptr) {
		child, err := unix.Openat2(int(fd), ".", &unix.OpenHow{
			Flags: readDirectory, Resolve: resolveVolume,
		})
		if err == nil {
			root = os.NewFile(uintptr(child), "migration directory")
		}
	})
	if err != nil || root == nil {
		if root != nil {
			_ = root.Close()
		}
		return nil, errTree
	}
	if !a.rootNamesMatch(root, side) {
		_ = root.Close()
		return nil, errTree
	}
	return root, nil
}

// Bound the nonrecursive root listing. Only a stopped source may still
// have the real writable-path directory. Never descend into it.
func (a treeAnchor) rootNamesMatch(root *os.File, side treeSide) bool {
	names, err := root.Readdirnames(volumetree.MaxVolumes + 3)
	if err != nil && !errors.Is(err, io.EOF) {
		return false
	}
	want := append(a.bindings.Roots(), volumetree.ProjectMarker)
	if side == stoppedTree && slices.Contains(names, volumetree.WritablePaths) {
		want = append(want, volumetree.WritablePaths)
	}
	slices.Sort(names)
	slices.Sort(want)
	if !slices.Equal(names, want) {
		return false
	}

	conn, err := root.SyscallConn()
	if err != nil {
		return false
	}
	matched := false
	err = conn.Control(func(fd uintptr) {
		var st unix.Stat_t
		if unix.Fstat(int(fd), &st) != nil || !sameObservation(a.root, st) {
			return
		}
		for _, name := range names {
			id, err := listedIdentity(int(fd), name)
			if err != nil || id.Dev != st.Dev {
				return
			}
			if name == volumetree.ProjectMarker {
				if !sameObservation(a.marker, id) {
					return
				}
			} else if id.Mode&unix.S_IFMT != unix.S_IFDIR {
				return
			}
		}
		matched = true
	})
	return err == nil && matched
}

// Inspect the directory entry itself. O_PATH avoids opening a device or
// blocking on a FIFO. No mount crossing is allowed, including bind mounts
// of individual files that would not change st_dev.
func listedIdentity(parent int, name string) (unix.Stat_t, error) {
	var none unix.Stat_t
	if _, err := fstree.ParseName(name); err != nil {
		return none, errTree
	}
	fd, err := unix.Openat2(parent, name, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC, Resolve: resolveVolume,
	})
	if err != nil {
		return none, errTree
	}
	defer func() { _ = unix.Close(fd) }()
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil {
		return none, errTree
	}
	return st, nil
}

func (w *inventoryWalk) Directory(dir fstree.BorrowedDir, depth int) error {
	st, err := dir.Stat()
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR {
		return errTree
	}
	name, err := w.add(dir.ListedName(), depth, st)
	if err != nil {
		return err
	}
	w.parents = append(w.parents[:depth], name)
	return nil
}

func (w *inventoryWalk) Entry(parent fstree.BorrowedDir, name string, dtype uint8, depth int) error {
	if depth == 0 {
		return errTree
	}
	return parent.Control(func(fd int) error {
		st, err := listedIdentity(fd, name)
		if err != nil {
			return errTree
		}
		switch st.Mode & unix.S_IFMT {
		case unix.S_IFLNK:
			if dtype != unix.DT_LNK {
				return errTree
			}
		case unix.S_IFREG:
			if dtype != unix.DT_REG {
				return errTree
			}
		default:
			return errTree
		}
		_, err = w.add(name, depth, st)
		return err
	})
}

func (w *inventoryWalk) add(base string, depth int, st unix.Stat_t) (string, error) {
	if depth < 0 || depth > len(w.parents) || len(w.tree.entries) >= maxTreeEntries ||
		st.Dev != w.device || st.Nlink == 0 || st.Ino == 0 {
		return "", errTree
	}
	if _, err := fstree.ParseName(base); err != nil {
		return "", errTree
	}
	name := base
	if depth > 0 {
		name = w.parents[depth-1] + "/" + base
	}
	if len(name) > w.nameBytesLeft {
		return "", errTree
	}
	dir := st.Mode&unix.S_IFMT == unix.S_IFDIR
	if !dir && st.Nlink > maxTreeEntries {
		return "", errTree
	}
	location := w.bindings.Locate(name)
	if location == volumetree.Outside || (!dir && location != volumetree.Descendant) {
		return "", errTree
	}
	// The comparison opens each member relative to the pinned root
	// with a single openat2. A longer descendant still belongs to the
	// tenant. Refuse the entire inventory before reading any payload.
	if len(name) >= unix.PathMax {
		return "", errTree
	}
	if _, duplicate := w.tree.entries[name]; duplicate {
		return "", errTree
	}
	group, found := w.tree.groups[st.Ino]
	if found {
		if dir || !sameObservation(st, w.tree.entries[group.first]) || group.count >= int(st.Nlink) {
			return "", errTree
		}
		group.first = min(group.first, name)
	} else {
		group.first = name
	}
	group.count++
	w.tree.groups[st.Ino] = group
	w.tree.entries[name] = st
	w.nameBytesLeft -= len(name)
	return name, nil
}

func (w *inventoryWalk) complete() bool {
	for _, target := range w.bindings.Targets() {
		if w.tree.entries[target].Mode&unix.S_IFMT != unix.S_IFDIR {
			return false
		}
	}
	for _, group := range w.tree.groups {
		st := w.tree.entries[group.first]
		if st.Mode&unix.S_IFMT != unix.S_IFDIR && group.count != int(st.Nlink) {
			return false
		}
	}
	return len(w.tree.entries) != 0
}
