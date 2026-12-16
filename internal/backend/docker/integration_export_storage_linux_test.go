//go:build integration

package docker

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

type exportDiskFixture struct {
	manager *xfsVolumeManager
	backend *Backend
	plan    transferPlan
	scope   migration.Transfer
	names   []managedVolumeName
}

// Exercise ordinary Create and RenameVolume, including their actual
// project marker and inheritance conventions, then reload both indexes.
func makeExportDisk(t *testing.T, mount string) exportDiskFixture {
	t.Helper()
	fit := migrationFitCase(t)
	fit.profiles[0].DiskMB = 4
	f := planWithFitCase(t, fit)
	plan, err := f.layout()
	require.NoError(t, err)
	x, names := createRetainedDisk(t, mount, plan, 32)
	return exportDiskFixture{manager: x, backend: &Backend{volumes: projectVolumeRead(x)}, plan: plan, scope: f.scope(t), names: names}
}

func createRetainedDisk(t *testing.T, mount string, plan transferPlan, diskMB int64) (*xfsVolumeManager, []managedVolumeName) {
	t.Helper()
	parent, err := os.MkdirTemp(mount, "retained-")
	require.NoError(t, err)
	x := importTestManager(t, mount, parent)
	var names []managedVolumeName
	for _, v := range plan.plannedLayout.volumes() {
		name := v.retainedInstanceName
		canonical := canonicalFromRetained(name.value())
		root, created, err := x.Create(t.Context(), canonical, diskMB)
		require.NoError(t, err)
		require.True(t, created)
		for _, target := range v.durableBindings.Targets() {
			require.NoError(t, os.MkdirAll(filepath.Join(root, target), 0o700))
		}
		require.NoError(t, x.RenameVolume(t.Context(), canonical, name.value()))
		names = append(names, name)
	}
	require.Len(t, names, 2)
	return importTestManager(t, mount, parent), names
}

// These checks are below the source journal and daemon inventory.
// The test controls grant loss, with real namespace and physical locks.
func (f exportDiskFixture) inspect(ctx context.Context, check func(context.Context) error, use func(heldExport) error) error {
	return f.backend.volumeAccess.mutateNamespace(ctx, f.names, func(ctx context.Context) error {
		r, err := f.backend.reserveManagedNamespaceRoots(ctx, f.names)
		if err != nil {
			return err
		}
		defer r.reservation.release()
		set := retainedReservation{retainedManager: f.manager, reservedRoots: r, inspectGrant: check}
		return set.measureSource(ctx, f.plan, f.scope, use)
	})
}

func TestIntegration_XFS_ExportSet(t *testing.T) {
	mount := testutil.SetupXFSLoopback(t)
	f := makeExportDisk(t, mount)
	ctx := t.Context()
	var old heldExport
	for ordinal, name := range f.names {
		f.scope.Volume = ordinal + 1
		count := 0
		require.NoError(t, f.inspect(ctx, context.Context.Err, func(h heldExport) error {
			count++
			old = h
			require.Equal(t, f.scope, h.selectedSource.instanceScope)
			require.Equal(t, name, h.selectedSource.instanceVolume.retainedInstanceName)
			require.NoError(t, h.recheckSourceFiles(ctx))
			// Simulate another unlinked inode still charged when measured.
			earlier := h
			earlier.sourceFacts.sourceQuota.inodeCount++
			earlier.sourceFacts.sourceQuota.blockCount++
			require.NoError(t, earlier.recheckSourceFiles(ctx))
			growing := h
			growing.sourceFacts.sourceQuota.inodeCount--
			require.ErrorIs(t, growing.recheckSourceFiles(ctx), errExportStorage)
			id, err := readProjectIDFile(f.manager.HostPath(name.value()))
			require.NoError(t, err)
			require.Equal(t, id, h.sourceFacts.sourceQuota.id)
			require.Equal(t, uint64(32*bytesPerMiB/xfsQuotaBasicBlock), h.sourceFacts.sourceQuota.blockHard)
			for _, file := range []*os.File{h.sourceFiles.stoppedDirectory, h.sourceFiles.stoppedMarker} {
				mode, err := unix.FcntlInt(file.Fd(), unix.F_GETFL, 0)
				require.NoError(t, err)
				require.Equal(t, unix.O_RDONLY, mode&unix.O_ACCMODE)
				flags, err := unix.FcntlInt(file.Fd(), unix.F_GETFD, 0)
				require.NoError(t, err)
				require.NotZero(t, flags&unix.FD_CLOEXEC)
			}
			requireNoOpenNamespaceInode(t, h.sourceReservation.reservedRoots.identities[f.names[1-ordinal]])
			return nil
		}))
		require.Equal(t, 1, count)
		requireNoOpenNamespaceInode(t, old.sourceFacts.retainedIdentity)
		require.ErrorIs(t, old.recheckSourceFiles(ctx), errExportStorage)
	}
	refused := func(heldExport) error { t.Fatal("used a rejected set"); return nil }
	f.scope.Volume = 1
	for _, revoke := range []int{1, 2, 3} {
		at := 0
		err := f.inspect(ctx, func(context.Context) error {
			at++
			if at == revoke {
				return shared.ErrTransferConflict
			}
			return nil
		}, refused)
		require.ErrorIs(t, err, shared.ErrTransferConflict)
		require.Equal(t, revoke, at)
	}
	// Refuse all reads of instance one if instance two would exceed
	// the booked quota. A larger source hard limit is not a fit.
	last := f.manager.HostPath(f.names[1].value())
	writeNonSparse(t, filepath.Join(last, "data", "large"), 5)
	err := f.inspect(ctx, context.Context.Err, refused)
	require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
	require.ErrorContains(t, err, "instance 1")
	require.NotContains(t, err.Error(), last)
	requireNoOpenNamespaceInode(t, old.sourceFacts.retainedIdentity)
}

func TestIntegration_XFS_ExportChanged(t *testing.T) {
	mount := testutil.SetupXFSLoopback(t)
	f := makeExportDisk(t, mount)
	ctx := t.Context()
	x := f.manager
	raw := f.names[0].value()
	root := x.HostPath(raw)
	id, err := readProjectIDFile(root)
	require.NoError(t, err)
	marker := filepath.Join(root, projectIDFile)
	data, err := os.ReadFile(marker)
	require.NoError(t, err)
	for _, damage := range []string{"marker", "hard link", "symlink", "mode", "wrong id", "allocation", "alias", "import collision", "deleting", "quota", "mount root", "mount marker", "mount parent", "replace root"} {
		t.Run(damage, func(t *testing.T) {
			entered := false
			require.NoError(t, f.inspect(ctx, context.Context.Err, func(h heldExport) error {
				entered = true
				require.NoError(t, h.recheckSourceFiles(ctx))
				switch damage {
				case "marker", "symlink":
					other := marker + "-old"
					require.NoError(t, os.Rename(marker, other))
					defer func() { require.NoError(t, os.Rename(other, marker)) }()
					if damage == "marker" {
						require.NoError(t, os.WriteFile(marker, data, 0o600))
					} else {
						require.NoError(t, os.Symlink(other, marker))
					}
				case "hard link":
					require.NoError(t, os.Link(marker, marker+"-link"))
					defer func() { require.NoError(t, os.Remove(marker+"-link")) }()
				case "mode":
					require.NoError(t, os.Chmod(root, 0o500))
					defer func() { require.NoError(t, os.Chmod(root, 0o700)) }()
				case "wrong id":
					require.NoError(t, os.WriteFile(marker, []byte("0"), 0o600))
					defer func() { require.NoError(t, os.WriteFile(marker, data, 0o600)) }()
				case "allocation":
					delete(x.activeIDs, id)
					defer func() { x.activeIDs[id] = raw }()
				case "alias":
					x.volumeToID["foreign"] = id
					defer delete(x.volumeToID, "foreign")
				case "import collision":
					key := [32]byte{1}
					if x.importNames == nil {
						x.importNames = make(map[[32]byte]xfsImportName)
					}
					x.importNames[key] = xfsImportName{importID: id}
					defer delete(x.importNames, key)
				case "deleting":
					if x.durableTombstones == nil {
						x.durableTombstones = make(map[uint32]xfsTombstoneName)
					}
					x.durableTombstones[id] = xfsTombstoneName{}
					defer delete(x.durableTombstones, id)
				case "quota":
					set := func(size string) {
						out, err := exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs(xfsLimitCmd(id, size, inodeHardFloor), mount)...).CombinedOutput()
						require.NoError(t, err, "%s", out)
					}
					set("33m")
					defer set("32m")
				case "mount root", "mount marker", "mount parent":
					path := root
					if damage == "mount marker" {
						path = marker
					} else if damage == "mount parent" {
						path = x.dataPath
					}
					require.NoError(t, unix.Mount(path, path, "", unix.MS_BIND, ""))
					defer func() { require.NoError(t, unix.Unmount(path, 0)) }()
				case "replace root":
					require.NoError(t, os.Rename(root, root+"-old"))
					defer func() { require.NoError(t, os.Rename(root+"-old", root)) }()
					require.NoError(t, os.Mkdir(root, 0o700))
					defer func() { require.NoError(t, os.Remove(root)) }()
				}
				require.ErrorIs(t, h.recheckSourceFiles(ctx), errExportStorage)
				return nil
			}))
			require.True(t, entered)
		})
	}
	require.NoError(t, os.Rename(marker, marker+"-hidden"))
	err = f.inspect(ctx, context.Context.Err, func(heldExport) error { t.Fatal("used a missing marker"); return nil })
	require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
	require.NotContains(t, err.Error(), root)
}

func TestIntegration_XFS_ExportReturn(t *testing.T) {
	f := makeExportDisk(t, testutil.SetupXFSLoopback(t))
	var escaped heldExport
	ctx := t.Context()
	fail := errors.New("sender failed")
	var group sync.WaitGroup
	require.ErrorIs(t, f.inspect(ctx, context.Context.Err, func(h heldExport) error {
		escaped = h
		for range 4 {
			group.Go(func() { _ = h.recheckSourceFiles(ctx) })
		}
		return fail
	}), fail)
	group.Wait()
	require.ErrorIs(t, escaped.recheckSourceFiles(ctx), errExportStorage)
	requireNoOpenNamespaceInode(t, escaped.sourceFacts.retainedIdentity)
	require.PanicsWithValue(t, "sender", func() {
		_ = f.inspect(ctx, context.Context.Err, func(h heldExport) error {
			escaped = h
			panic("sender")
		})
	})
	require.ErrorIs(t, escaped.recheckSourceFiles(ctx), errExportStorage)
	requireNoOpenNamespaceInode(t, escaped.sourceFacts.retainedIdentity)
}
