//go:build integration

package docker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/testutil"
)

func isolatedWriterMount(t *testing.T) string {
	t.Helper()
	mount := testutil.SetupXFSLoopback(t)
	// A recursive copy on a shared mount can propagate its unmount
	// back to the original. Isolate only this disposable filesystem.
	require.NoError(t, unix.Mount("", mount, "", unix.MS_PRIVATE|unix.MS_REC, ""))
	return mount
}

// Reproduce a bind with a read-only root and one writable XFS child.
// Docker's inventory only advertises the setting of the root.
func readOnlyWriterMirror(t *testing.T, mount, parent, child string) string {
	t.Helper()
	mirror, err := os.MkdirTemp(mount, "mirror-")
	require.NoError(t, err)
	require.NoError(t, unix.Mount(parent, mirror, "", unix.MS_BIND|unix.MS_REC, ""))
	t.Cleanup(func() { require.NoError(t, unix.Unmount(mirror, 0)) })
	nested := filepath.Join(mirror, child)
	t.Cleanup(func() { require.NoError(t, unix.Unmount(nested, 0)) })
	require.NoError(t, unix.Mount("", mirror, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""))
	var fs unix.Statfs_t
	require.NoError(t, unix.Statfs(mirror, &fs))
	require.NotZero(t, fs.Flags&unix.ST_RDONLY)
	require.NoError(t, unix.Statfs(nested, &fs))
	require.Zero(t, fs.Flags&unix.ST_RDONLY)
	return mirror
}

// The selected volume is the first of two. Any writer of the second
// invalidates the measurement and blocks both exports.
func TestIntegration_XFS_ExportWriters(t *testing.T) {
	mount := isolatedWriterMount(t)
	f := makeExportDisk(t, mount)
	ctx := t.Context()
	lease := f.scope.Source.Intent.SourceLease
	last := f.names[1].value()
	root := f.manager.HostPath(last)
	old := f.manager.HostPath(canonicalFromRetained(last))
	nested := filepath.Join(root, "data")
	require.NoError(t, os.MkdirAll(filepath.Join(nested, "child"), 0700))
	// A Docker mount recorded before retention can still use the old
	// inode even after another directory appears at its reported path.
	require.NoError(t, os.Mkdir(old, 0700))
	unrelated, err := os.MkdirTemp(mount, "unrelated-")
	require.NoError(t, err)
	parent, err := os.MkdirTemp(mount, "recursive-")
	require.NoError(t, err)
	alias := filepath.Join(parent, "alias")
	require.NoError(t, os.Mkdir(alias, 0700))
	require.NoError(t, unix.Mount(nested, alias, "", unix.MS_BIND, ""))
	t.Cleanup(func() { require.NoError(t, unix.Unmount(alias, 0)) })
	mirror := readOnlyWriterMirror(t, mount, parent, "alias")
	mirrored := filepath.Join(mirror, "alias")
	require.NoError(t, os.WriteFile(filepath.Join(mirrored, "probe"), []byte("write"), 0600))
	require.NoError(t, os.Remove(filepath.Join(nested, "probe")))
	parentLink := filepath.Join(unrelated, "parent")
	require.NoError(t, os.Symlink(parent, parentLink))
	link, previous := filepath.Join(unrelated, "link"), filepath.Join(unrelated, "previous")
	require.NoError(t, os.Symlink(nested, link))
	require.NoError(t, os.Symlink(old, previous))
	missing := filepath.Join(unrelated, "gone")
	var outside *retainedReservation
	var identities []fsidentity.Identity
	require.NoError(t, f.inspect(ctx, context.Context.Err, func(h heldExport) error {
		outside = h.sourceReservation
		_, err := outside.writerInventory("another")
		require.ErrorIs(t, err, errExportStorage)
		w, err := outside.writerInventory(lease)
		require.NoError(t, err)
		require.Len(t, w.physicalIDs, len(f.names))
		for _, name := range f.names {
			id := outside.reservedRoots.identities[name]
			require.Equal(t, id, w.physicalIDs[name.value()])
			identities = append(identities, id)
			func() {
				limited, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
				defer cancel()
				release, err := f.backend.volumeAccess.retainNamespace(limited, []managedVolumeName{name})
				if release != nil {
					release()
				}
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}()
			func() {
				limited, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
				defer cancel()
				claim, err := f.backend.volumeAccess.reserve(limited, []fsidentity.Identity{id})
				if claim != nil {
					claim.release()
				}
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}()
		}
		writer := func(kind, source string, ro bool) ContainerInfo {
			return ContainerInfo{ContainerID: "candidate", Mounts: []ContainerMount{{Type: kind, Source: source, ReadOnly: ro}}}
		}
		// Replace a classified path or an ancestor before inspecting it.
		for _, leaf := range []bool{true, false} {
			dir, err := os.MkdirTemp(unrelated, "observed-")
			require.NoError(t, err)
			path := filepath.Join(dir, "child")
			require.NoError(t, os.Mkdir(path, 0700))
			affected, err := protectedVolumesAffectSource(w.rootsByName, path)
			require.NoError(t, err)
			require.False(t, affected)
			replace, target := dir, nested
			if leaf {
				replace, target = path, root
			}
			require.NoError(t, os.Rename(replace, replace+"-old"))
			require.NoError(t, os.Symlink(target, replace))
			_, err = inspectWriterMount(path)
			require.ErrorIs(t, err, errExportStorage)
		}
		// A tenant can repoint links below its own managed root. A
		// different lease cannot force this export to follow them.
		otherLease := uuid.NewString()
		tenant := tenantLinkedVolumeSource(t, mount, otherLease, root)
		relTenant, err := filepath.Rel(mount, tenant)
		require.NoError(t, err)
		uncleanTenant := previous + "/../../" + relTenant
		require.Equal(t, tenant, filepath.Clean(uncleanTenant))
		for _, readOnly := range []bool{true, false} {
			bind := writer("bind", tenant, readOnly)
			require.ErrorIs(t, w.checkWriters(ctx, []ContainerInfo{bind}), errExportStorage)
			bind.LeaseUUID = otherLease
			require.NoError(t, w.checkWriters(ctx, []ContainerInfo{bind}))
			// Cleaning before checking the reported path would hide
			// the first link and make the source look Fred-managed.
			bind.Mounts[0].Source = uncleanTenant
			require.ErrorIs(t, w.checkWriters(ctx, []ContainerInfo{bind}), errExportStorage)
		}
		disjoint := writer("bind", unrelated, false)
		require.NoError(t, w.checkWriters(ctx, []ContainerInfo{disjoint, writer("bind", root, true), writer("tmpfs", "", false), writer("volume", nested, true)}))
		require.NoError(t, w.checkWriters(ctx, []ContainerInfo{writer("bind", alias, true), writer("volume", unrelated, true)}))
		require.ErrorIs(t, w.checkWriters(ctx, []ContainerInfo{writer("bind", mirror, true)}), errExportStorage)
		for _, bad := range []ContainerInfo{
			writer("bind", parent, true), writer("bind", parentLink, true), writer("volume", parent, true),
			writer("bind", missing, true), writer("volume", "", true), writer("unknown", unrelated, true),
			{}, {ContainerID: "same", LeaseUUID: lease},
			writer("bind", root, false), writer("bind", nested, false), writer("volume", nested, false),
			writer("bind", filepath.Dir(root), false), writer("bind", link, false), writer("bind", alias, false), writer("bind", parent, false),
			// This path is below the second mount. Only the mount ID
			// distinguishes it from an unrelated directory on this device.
			writer("bind", filepath.Join(alias, "child"), false),
			writer("bind", old, false), writer("bind", previous, false), writer("bind", missing, false),
			writer("bind", "relative", false), writer("volume", "", false), writer("unknown", unrelated, false),
		} {
			require.ErrorIs(t, w.checkWriters(ctx, []ContainerInfo{disjoint, bad}), errExportStorage, "%+v", bad)
		}
		stopped, cancel := context.WithCancel(ctx)
		cancel()
		require.ErrorIs(t, w.checkWriters(stopped, nil), context.Canceled)
		return nil
	}))
	_, err = outside.writerInventory(lease)
	require.ErrorIs(t, err, errExportStorage)
	limited, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	release, err := f.backend.volumeAccess.retainNamespace(limited, f.names)
	require.NoError(t, err)
	defer release()
	claim, err := f.backend.volumeAccess.reserve(limited, identities)
	require.NoError(t, err)
	claim.release()
}

func TestIntegration_XFS_ExportMovedChild(t *testing.T) {
	mount := isolatedWriterMount(t)
	f := makeExportDisk(t, mount)
	ctx := t.Context()
	last := f.names[1].value()
	canonical := canonicalFromRetained(last)
	root, old := f.manager.HostPath(last), f.manager.HostPath(canonical)
	require.NoError(t, f.manager.RenameVolume(ctx, last, canonical))
	link := filepath.Join(mount, "prior")
	require.NoError(t, os.Symlink(old, link))
	child := filepath.Join(old, "sub", "alias")
	require.NoError(t, os.MkdirAll(child, 0700))
	first := f.manager.HostPath(f.names[0].value())
	require.NoError(t, unix.Mount(first, child, "", unix.MS_BIND, ""))
	t.Cleanup(func() { require.NoError(t, unix.Unmount(child, 0)) })
	prior := filepath.Join(link, "sub")
	mirror := readOnlyWriterMirror(t, mount, prior, "alias")
	writable, err := os.MkdirTemp(mount, "writable-")
	require.NoError(t, err)
	require.NoError(t, unix.Mount(prior, writable, "", unix.MS_BIND, ""))
	t.Cleanup(func() { require.NoError(t, unix.Unmount(writable, 0)) })
	// A previously bound container keeps the first volume writable
	// under a read-only bind of the second. The mount follows rename.
	require.NoError(t, f.manager.RenameVolume(ctx, canonical, last))
	child = filepath.Join(root, "sub", "alias")
	require.NoError(t, os.MkdirAll(filepath.Join(old, "sub"), 0700))
	// Write through the very same recursive bind established before
	// retention. Check the result through both current XFS paths.
	probe := filepath.Join(mirror, "alias", "probe")
	require.NoError(t, os.WriteFile(probe, []byte("write"), 0600))
	data, err := os.ReadFile(filepath.Join(child, "probe"))
	require.NoError(t, err)
	require.Equal(t, "write", string(data))
	require.NoError(t, os.Remove(filepath.Join(first, "probe")))
	require.NoError(t, os.WriteFile(filepath.Join(writable, "probe"), []byte("other"), 0600))
	data, err = os.ReadFile(filepath.Join(root, "sub", "probe"))
	require.NoError(t, err)
	require.Equal(t, "other", string(data))
	require.NoError(t, os.Remove(filepath.Join(root, "sub", "probe")))
	require.NoError(t, f.inspect(ctx, context.Context.Err, func(h heldExport) error {
		w, err := h.sourceReservation.writerInventory(f.scope.Source.Intent.SourceLease)
		require.NoError(t, err)
		check := func(path string, readOnly bool) error {
			t.Helper()
			writer := ContainerInfo{ContainerID: "earlier", Mounts: []ContainerMount{{Type: "bind", Source: path, ReadOnly: readOnly}}}
			return w.checkWriters(ctx, []ContainerInfo{writer})
		}
		sub := filepath.Join(old, "sub")
		for _, path := range []string{root, mirror, old, sub, link, prior} {
			require.ErrorIs(t, check(path, true), errExportStorage, "%s", path)
		}
		// The same mounted sources now resolve through the former
		// canonical path to an unrelated, writable directory.
		other, err := os.MkdirTemp(mount, "other-")
		require.NoError(t, err)
		// A refusal must precede any directory open on the link target.
		// A direct writable bind exercises the same watcher as a control.
		watcher, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
		require.NoError(t, err)
		defer func() { _ = unix.Close(watcher) }()
		watch, err := unix.InotifyAddWatch(watcher, other, unix.IN_OPEN)
		require.NoError(t, err)
		watched := map[int]string{watch: other}
		require.NoError(t, check(other, true))
		require.NoError(t, check(other, false))
		require.Equal(t, map[string]bool{other: true}, openedVolumeRoots(t, watcher, watched))
		require.NoError(t, os.Remove(sub))
		require.NoError(t, os.Symlink(other, sub))
		for _, readOnly := range []bool{true, false} {
			for _, path := range []string{sub, prior} {
				resolved, err := filepath.EvalSymlinks(path)
				require.NoError(t, err)
				require.Equal(t, other, resolved)
				require.ErrorIs(t, check(path, readOnly), errExportStorage, "source %q readOnly=%t", path, readOnly)
			}
		}
		require.Empty(t, openedVolumeRoots(t, watcher, watched))

		// Replacing the former canonical root itself with a symlink also
		// resolves the chained prior link outside both roots.
		require.NoError(t, os.Remove(sub))
		require.NoError(t, os.Remove(old))
		otherSub := filepath.Join(other, "sub")
		require.NoError(t, os.Mkdir(otherSub, 0700))
		subWatch, err := unix.InotifyAddWatch(watcher, otherSub, unix.IN_OPEN)
		require.NoError(t, err)
		watched[subWatch] = otherSub
		require.NoError(t, check(otherSub, false))
		require.True(t, openedVolumeRoots(t, watcher, watched)[otherSub])
		require.NoError(t, os.Symlink(other, old))
		for _, readOnly := range []bool{true, false} {
			for path, target := range map[string]string{old: other, link: other, sub: otherSub, prior: otherSub} {
				resolved, err := filepath.EvalSymlinks(path)
				require.NoError(t, err)
				require.Equal(t, target, resolved)
				require.ErrorIs(t, check(path, readOnly), errExportStorage, "source %q readOnly=%t", path, readOnly)
			}
		}
		require.Empty(t, openedVolumeRoots(t, watcher, watched))
		return nil
	}))
}
