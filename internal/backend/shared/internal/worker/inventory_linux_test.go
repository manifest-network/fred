package worker

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
)

func treeFixture(t *testing.T) string {
	t.Helper()
	return treeFixtureIn(t, t.TempDir())
}
func treeFixtureIn(t *testing.T, dir string) string {
	t.Helper()
	for _, path := range []string{"data", "var/db", "var/shared/cache", "data/_wp"} {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, path), 0700))
	}
	for _, name := range []string{".fred-project-id", "data/.fred-project-id", "var/db/x", "var/db/\xff\n"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("382"), 0600))
	}
	return dir
}

func observeAnchor(t *testing.T, dir string) treeAnchor {
	t.Helper()
	volume, err := os.Open(dir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = volume.Close() })
	marker, err := listedIdentity(int(volume.Fd()), volumetree.ProjectMarker)
	require.NoError(t, err)
	plan, err := volumetree.Parse([]string{"/data", "/var/db", "/var/shared/cache"})
	require.NoError(t, err)
	return treeAnchor{volume: volume, root: fileStat(t, volume), marker: marker, bindings: plan}
}

func TestInventoryComplete(t *testing.T) {
	dir := treeFixture(t)
	require.NoError(t, os.Link(filepath.Join(dir, "var/db/x"), filepath.Join(dir, "data/alias")))
	require.NoError(t, os.Symlink("/does/not/exist", filepath.Join(dir, "data/symbolic")))
	require.NoError(t, os.Symlink("../var/db/x", filepath.Join(dir, "data/relative")))
	anchor := observeAnchor(t, dir)
	// Starting at the end of the caller's directory cannot hide entries.
	_, err := anchor.volume.Readdirnames(-1)
	require.NoError(t, err)
	for _, side := range []treeSide{stoppedTree, stagedTree, stoppedTree} {
		got, err := anchor.inventory(t.Context(), side)
		require.NoError(t, err)
		require.Len(t, got.entries, 12)
		require.NotContains(t, got.entries, ".fred-project-id")
		for _, path := range []string{"var/shared", "var/shared/cache", "data/.fred-project-id", "data/_wp", "data/alias", "var/db/x", "var/db/\xff\n"} {
			require.Contains(t, got.entries, path)
		}
		for _, path := range []string{"data/symbolic", "data/relative"} {
			require.EqualValues(t, unix.S_IFLNK, got.entries[path].Mode&unix.S_IFMT)
		}
		alias := got.entries["data/alias"]
		require.Equal(t, got.entries["var/db/x"].Ino, alias.Ino)
		require.Equal(t, linkGroup{first: "data/alias", count: 2}, got.groups[alias.Ino])
	}
}

func TestInventoryIgnoresOnlyStoppedScaffolding(t *testing.T) {
	dir := treeFixture(t)
	require.NoError(t, os.Mkdir(filepath.Join(dir, "_wp"), 0700))
	// This unsupported object would refuse the entire observation if
	// the walk ever entered the ephemeral subtree.
	require.NoError(t, unix.Mkfifo(filepath.Join(dir, "_wp", "pipe"), 0600))
	anchor := observeAnchor(t, dir)
	got, err := anchor.inventory(t.Context(), stoppedTree)
	require.NoError(t, err)
	require.NotContains(t, got.entries, "_wp")
	require.Contains(t, got.entries, "data/_wp")
	got, err = anchor.inventory(t.Context(), stagedTree)
	require.ErrorIs(t, err, errTree)
	require.Zero(t, got)
	// A link crossing the durable boundary is never safe to skip.
	require.NoError(t, os.Link(filepath.Join(dir, "var/db/x"), filepath.Join(dir, "_wp", "alias")))
	got, err = anchor.inventory(t.Context(), stoppedTree)
	require.ErrorIs(t, err, errTree)
	require.Zero(t, got)
}

func TestInventoryRefusesPartialAndAmbiguousTrees(t *testing.T) {
	for _, kind := range []string{"unknown root", "missing root", "missing declared directory", "undeclared sibling", "symlink root", "symlink intermediate", "symlink target", "symlink marker", "symlink scratch", "marker alias", "foreign hard link", "special file", "path overflow"} {
		t.Run(kind, func(t *testing.T) {
			dir := treeFixture(t)
			p := func(name string) string { return filepath.Join(dir, name) }
			replace := func(name string) {
				require.NoError(t, os.Rename(p(name), filepath.Join(t.TempDir(), "moved")))
				require.NoError(t, os.Symlink(t.TempDir(), p(name)))
			}
			switch kind {
			case "unknown root":
				require.NoError(t, os.Mkdir(p("other"), 0700))
			case "missing root":
				require.NoError(t, os.Rename(p("data"), filepath.Join(t.TempDir(), "moved")))
			case "missing declared directory":
				require.NoError(t, os.Remove(p("var/shared/cache")))
			case "undeclared sibling":
				require.NoError(t, os.Mkdir(p("var/tmp"), 0700))
			case "symlink root":
				replace("data")
			case "symlink intermediate":
				replace("var/shared")
			case "symlink target":
				replace("var/shared/cache")
			case "symlink marker":
				replace(".fred-project-id")
			case "symlink scratch":
				require.NoError(t, os.Symlink(p("data"), p("_wp")))
			case "marker alias":
				require.NoError(t, os.Link(p(".fred-project-id"), p("data/marker")))
			case "foreign hard link":
				require.NoError(t, os.Link(p("var/db/x"), filepath.Join(t.TempDir(), "foreign")))
			case "special file":
				require.NoError(t, unix.Mkfifo(p("data/pipe"), 0600))
			case "path overflow":
				root, err := os.OpenRoot(p("data"))
				require.NoError(t, err)
				for range 16 {
					part := strings.Repeat("x", 255)
					require.NoError(t, root.Mkdir(part, 0700))
					next, err := root.OpenRoot(part)
					require.NoError(t, err)
					require.NoError(t, root.Close())
					root = next
				}
				require.NoError(t, root.Close())
			}
			a := observeAnchor(t, dir)
			for _, side := range []treeSide{stoppedTree, stagedTree} {
				got, err := a.inventory(t.Context(), side)
				require.ErrorIs(t, err, errTree)
				require.Zero(t, got)
				require.NotContains(t, err.Error(), dir)
			}
			_, err := os.Lstat(p(".fred-project-id"))
			require.NoError(t, err)
		})
	}
}

func TestInventoryRefusesStaleHandlesAndCancellation(t *testing.T) {
	dir := treeFixture(t)
	a := observeAnchor(t, dir)
	other := observeAnchor(t, treeFixture(t))
	for _, bad := range []treeAnchor{{}, {volume: other.volume, root: a.root, marker: a.marker, bindings: a.bindings}, {volume: a.volume, root: a.root, marker: other.marker, bindings: a.bindings}, {volume: a.volume, root: a.root, marker: a.marker}} {
		got, err := bad.inventory(t.Context(), stoppedTree)
		require.ErrorIs(t, err, errTree)
		require.Zero(t, got)
	}
	for _, name := range []string{"../var", "a/b", "", "..", "."} {
		_, err := listedIdentity(int(a.volume.Fd()), name)
		require.ErrorIs(t, err, errTree)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := a.inventory(ctx, stoppedTree)
	require.ErrorIs(t, err, context.Canceled)
	_, err = a.inventory(t.Context(), 0)
	require.ErrorIs(t, err, errTree)
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".fred-project-id"), []byte("99"), 0600))
	_, err = a.inventory(t.Context(), stoppedTree)
	require.ErrorIs(t, err, errTree)
	require.NoError(t, a.volume.Close())
	_, err = a.inventory(t.Context(), stoppedTree)
	require.ErrorIs(t, err, errTree)
}

func TestInventoryComponentAndNameLimits(t *testing.T) {
	a := observeAnchor(t, treeFixture(t))
	w := inventoryWalk{bindings: a.bindings, device: a.root.Dev, nameBytesLeft: len("data"), tree: treeInventory{entries: map[string]unix.Stat_t{}, groups: map[uint64]linkGroup{}}}
	_, err := w.add("data", 0, a.root)
	require.NoError(t, err)
	require.Zero(t, w.nameBytesLeft)
	_, err = w.add("var", 0, a.root)
	require.ErrorIs(t, err, errTree)
	w.nameBytesLeft = maxTreeNames
	_, err = w.add("data", 0, a.root)
	require.ErrorIs(t, err, errTree)
	_, err = w.add("var", 0, a.root)
	require.ErrorIs(t, err, errTree, "two directory names cannot share an inode")
	require.False(t, w.complete())

	w.parents = []string{"data"}
	file := a.root
	file.Mode = unix.S_IFREG | 0o600
	file.Ino++
	file.Nlink = maxTreeEntries + 1
	_, err = w.add("too-many", 1, file)
	require.ErrorIs(t, err, errTree)
	require.NotContains(t, w.tree.entries, "data/too-many")
	require.NotContains(t, w.tree.groups, file.Ino)
	file.Nlink = maxTreeEntries
	_, err = w.add("boundary", 1, file)
	require.NoError(t, err)
	require.False(t, w.complete(), "the inventory must still account for the remaining links")
}

func TestInventoryPathMaxBoundary(t *testing.T) {
	a := observeAnchor(t, treeFixture(t))
	w := inventoryWalk{bindings: a.bindings, device: a.root.Dev, nameBytesLeft: maxTreeNames, tree: treeInventory{entries: map[string]unix.Stat_t{}, groups: map[uint64]linkGroup{}}}
	// Each component fits NAME_MAX. Include every separator and leave
	// a byte for the terminating NUL used by openat2.
	parent := "data" + strings.Repeat("/"+strings.Repeat("x", 255), 15)
	w.parents = []string{parent}
	last := strings.Repeat("y", unix.PathMax-1-len(parent)-1)
	_, err := w.add(last+"z", 1, a.root)
	require.ErrorIs(t, err, errTree)
	require.Empty(t, w.tree.entries)
	require.Empty(t, w.tree.groups)
	require.Equal(t, maxTreeNames, w.nameBytesLeft)
	got, err := w.add(last, 1, a.root)
	require.NoError(t, err)
	require.Len(t, got, unix.PathMax-1)
}
