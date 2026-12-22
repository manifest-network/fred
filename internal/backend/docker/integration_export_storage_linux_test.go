//go:build integration

package docker

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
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
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(parent)) })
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

// Identify both roots and their regular markers independently before
// invoking the reader, including the volume it won't pass to the caller.
type exportInodes struct {
	root, marker fsidentity.Identity
}

func (f exportDiskFixture) recordInodes(t *testing.T) []exportInodes {
	t.Helper()
	var result []exportInodes
	for _, name := range f.names {
		path := f.manager.HostPath(name.value())
		root, err := fsidentity.InspectDirectory(path)
		require.NoError(t, err)
		var marker unix.Stat_t
		require.NoError(t, unix.Lstat(filepath.Join(path, projectIDFile), &marker))
		require.Equal(t, uint32(unix.S_IFREG), marker.Mode&unix.S_IFMT)
		result = append(result, exportInodes{root, fsidentity.Identity{Device: marker.Dev, Inode: marker.Ino}})
	}
	return result
}

func requireExportClosed(t *testing.T, volumes ...exportInodes) {
	t.Helper()
	for _, v := range volumes {
		requireNoOpenNamespaceInode(t, v.root)
		requireNoOpenNamespaceInode(t, v.marker)
	}
}

func TestIntegration_XFS_ExportSet(t *testing.T) {
	mount := testutil.SetupXFSLoopback(t)
	f := makeExportDisk(t, mount)
	ctx := t.Context()
	require.Len(t, f.names, 2)
	// A refusal on the second volume must also close the first
	// volume's selected directory and marker.
	inspected := f.recordInodes(t)
	for ordinal, name := range f.names {
		var old heldExport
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
			// Failure against one copy's original measurement invalidates
			// the shared files even when the next caller is canceled.
			stopped, cancel := context.WithCancel(ctx)
			cancel()
			require.ErrorIs(t, h.recheckSourceFiles(stopped), errExportStorage)
			require.ErrorIs(t, h.recheckSourceFiles(ctx), errExportStorage)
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
			other := 1 - ordinal
			require.Equal(t, inspected[other].root, h.sourceReservation.reservedRoots.identities[f.names[other]])
			requireExportClosed(t, inspected[other])
			return nil
		}))
		require.Equal(t, 1, count)
		require.Equal(t, inspected[ordinal].root, old.sourceFacts.retainedIdentity)
		require.Equal(t, inspected[ordinal].marker.Inode, old.sourceFacts.sourceMarker)
		requireExportClosed(t, inspected...)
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
		requireExportClosed(t, inspected...)
	}
	// Refuse all reads of instance one if instance two would exceed
	// the booked quota. A larger source hard limit is not a fit.
	last := f.manager.HostPath(f.names[1].value())
	writeNonSparse(t, filepath.Join(last, "data", "large"), 5)
	err := f.inspect(ctx, context.Context.Err, refused)
	require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
	require.ErrorContains(t, err, "instance 1")
	require.NotContains(t, err.Error(), last)
	requireExportClosed(t, inspected...)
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

func TestIntegration_XFS_ExportParentMountSwap(t *testing.T) {
	f := makeExportDisk(t, testutil.SetupXFSLoopback(t))
	ctx := t.Context()
	identities := []fsidentity.Identity{f.manager.scannedVolumeRoot}
	for _, name := range f.names {
		d, err := fsidentity.OpenDirectory(f.manager.HostPath(name.value()))
		require.NoError(t, err)
		identities = append(identities, d.Identity())
		require.NoError(t, d.Close())
	}
	// A bind mount present before writer inventory and measurement must be
	// rejected against the allocator's startup scan on every volume selection.
	for _, volume := range []int{1, 2} {
		name := "pre-inventory-volume-" + string(rune('0'+volume))
		t.Run(name, func(t *testing.T) {
			f.scope.Volume = volume
			require.NoError(t, unix.Mount(f.manager.dataPath, f.manager.dataPath, "", unix.MS_BIND, ""))
			defer func() { require.NoError(t, unix.Unmount(f.manager.dataPath, 0)) }()
			checks := 0
			err := f.backend.volumeAccess.mutateNamespace(ctx, f.names, func(ctx context.Context) error {
				roots, err := f.backend.reserveManagedNamespaceRoots(ctx, f.names)
				if err != nil {
					return err
				}
				defer roots.reservation.release()
				set := retainedReservation{
					retainedManager: f.manager,
					reservedRoots:   roots,
					inspectGrant: func(ctx context.Context) error {
						checks++
						return ctx.Err()
					},
				}
				_, invErr := set.writerInventory(f.scope.Source.Intent.SourceLease)
				require.ErrorIs(t, invErr, errExportStorage)
				return set.measureSource(ctx, f.plan, f.scope, func(heldExport) error {
					t.Fatal("used a pre-inventory swapped parent mount")
					return nil
				})
			})
			require.Zero(t, checks)
			require.ErrorIs(t, err, errExportStorage)
			require.NotErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
			require.NotContains(t, err.Error(), f.manager.dataPath)
			for _, id := range identities {
				requireNoOpenNamespaceInode(t, id)
			}
		})
	}
	for _, volume := range []int{1, 2} {
		for _, swapAt := range []int{1, 2, 3} {
			name := "volume-" + string(rune('0'+volume)) + "-at-" + string(rune('0'+swapAt))
			t.Run(name, func(t *testing.T) {
				f.scope.Volume = volume
				checks := 0
				mounted := false
				defer func() {
					if mounted {
						require.NoError(t, unix.Unmount(f.manager.dataPath, 0))
					}
				}()
				err := f.inspect(ctx, func(ctx context.Context) error {
					checks++
					if checks == swapAt {
						require.NoError(t, unix.Mount(f.manager.dataPath, f.manager.dataPath, "", unix.MS_BIND, ""))
						mounted = true
					}
					return ctx.Err()
				}, func(heldExport) error {
					t.Fatal("used a swapped parent mount")
					return nil
				})
				require.True(t, mounted)
				require.Equal(t, swapAt, checks)
				if swapAt == 3 {
					require.ErrorIs(t, err, errExportStorage)
				} else {
					require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
				}
				require.NotContains(t, err.Error(), f.manager.dataPath)
				for _, id := range identities {
					requireNoOpenNamespaceInode(t, id)
				}
			})
		}
	}
	f.scope.Volume = 2
	require.NoError(t, f.inspect(ctx, context.Context.Err, func(h heldExport) error {
		return h.recheckSourceFiles(ctx)
	}))
}

func TestIntegration_XFS_ExportReturn(t *testing.T) {
	f := makeExportDisk(t, testutil.SetupXFSLoopback(t))
	inspected := f.recordInodes(t)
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
	requireExportClosed(t, inspected...)
	require.PanicsWithValue(t, "sender", func() {
		_ = f.inspect(ctx, context.Context.Err, func(h heldExport) error {
			escaped = h
			panic("sender")
		})
	})
	require.ErrorIs(t, escaped.recheckSourceFiles(ctx), errExportStorage)
	requireExportClosed(t, inspected...)
}

// Simulate delayed XFS reclaim after a reader takes a copy. Rebuilding
// the old footprint is still growth, even though the initial charge and
// both limits would admit it. Exercise the counters independently.
func TestIntegration_XFS_ExportQuotaCeiling(t *testing.T) {
	mount := testutil.SetupXFSLoopback(t)
	for _, counter := range []string{"blocks", "inodes"} {
		t.Run(counter, func(t *testing.T) {
			f := makeExportDisk(t, mount)
			ctx := t.Context()
			root := f.manager.HostPath(f.names[0].value())
			file := filepath.Join(root, "data", "reclaim")
			seed := func() {
				if counter == "blocks" {
					writeNonSparse(t, file, 1)
				} else {
					require.NoError(t, os.WriteFile(file, nil, 0600))
				}
			}
			seed()
			require.NoError(t, f.inspect(ctx, context.Context.Err, func(h heldExport) error {
				old := h
				initial := h.sourceFacts.sourceQuota
				directory := h.sourceFiles.stoppedDirectory
				read := func() linuxProjectQuota {
					require.NoError(t, unix.Syncfs(int(directory.Fd())))
					q, err := readImportQuota(ctx, directory, initial.id)
					require.NoError(t, err)
					return q
				}
				reclaim := func() {
					if counter == "blocks" {
						require.NoError(t, os.Truncate(file, 0))
					} else {
						require.NoError(t, os.Remove(file))
						// XFS can defer uncharging an unlinked inode past syncfs.
						// Wait for the kernel observation before testing the reader.
						require.NoError(t, unix.Syncfs(int(directory.Fd())))
						require.Eventually(t, func() bool {
							q, err := readImportQuota(ctx, directory, initial.id)
							return err == nil && q.inodeCount < initial.inodeCount
						}, 10*time.Second, 20*time.Millisecond)
					}
				}
				reclaim()
				smaller := read()
				if counter == "blocks" {
					require.Less(t, smaller.blockCount, initial.blockCount)
					require.Equal(t, initial.inodeCount, smaller.inodeCount)
				} else {
					require.Less(t, smaller.inodeCount, initial.inodeCount)
					require.Equal(t, initial.blockCount, smaller.blockCount)
				}
				require.NoError(t, h.recheckSourceFiles(ctx))
				seed()
				restored := read()
				require.Equal(t, initial.blockCount, restored.blockCount)
				require.Equal(t, initial.inodeCount, restored.inodeCount)
				require.ErrorIs(t, old.recheckSourceFiles(ctx), errExportStorage)
				require.ErrorIs(t, h.recheckSourceFiles(ctx), errExportStorage)
				// Returning to the last accepted counts cannot repair the
				// failed observation. A new reservation starts a fresh read.
				reclaim()
				require.Equal(t, smaller, read())
				require.ErrorIs(t, h.recheckSourceFiles(ctx), errExportStorage)
				require.ErrorIs(t, old.recheckSourceFiles(ctx), errExportStorage)
				return nil
			}))
			require.NoError(t, f.inspect(ctx, context.Context.Err, func(h heldExport) error {
				return h.recheckSourceFiles(ctx)
			}))
		})
	}
}

func TestIntegration_XFS_ExportReservationLoss(t *testing.T) {
	f := makeExportDisk(t, testutil.SetupXFSLoopback(t))
	ctx := t.Context()
	// Lose the held reservation at the first, second or final guard.
	for i, when := range []string{"first", "second", "final"} {
		at := i + 1
		for _, grantErr := range []error{nil, context.Canceled} {
			name := when
			if grantErr != nil {
				name += "-and-canceled-grant"
			}
			t.Run(name, func(t *testing.T) {
				checks := 0
				err := f.backend.volumeAccess.mutateNamespace(ctx, f.names, func(ctx context.Context) error {
					roots, err := f.backend.reserveManagedNamespaceRoots(ctx, f.names)
					if err != nil {
						return err
					}
					defer roots.reservation.release()
					r := retainedReservation{retainedManager: f.manager, reservedRoots: roots, inspectGrant: func(context.Context) error {
						checks++
						if checks == at {
							roots.reservation.release()
							return grantErr
						}
						return nil
					}}
					return r.measureSource(ctx, f.plan, f.scope, func(heldExport) error {
						t.Fatal("used released reservation")
						return nil
					})
				})
				require.Equal(t, at, checks)
				require.ErrorIs(t, err, errExportStorage)
				require.NotErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
				require.NotErrorIs(t, err, context.Canceled)
			})
		}
	}
}

// Arm at the exact context check to exercise custody loss, cancellation
// and both together without relying on scheduling.
type releaseDuringSourceRead struct {
	context.Context
	armed atomic.Int32
	drop  func()
}

func (c *releaseDuringSourceRead) Err() error {
	if c.armed.Add(-1) == 0 {
		c.drop()
	}
	return c.Context.Err()
}

func TestIntegration_XFS_ExportReadLoss(t *testing.T) {
	f := makeExportDisk(t, testutil.SetupXFSLoopback(t))
	ctx := t.Context()
	err := f.backend.volumeAccess.mutateNamespace(ctx, f.names, func(ctx context.Context) error {
		roots, err := f.backend.reserveManagedNamespaceRoots(ctx, f.names)
		if err != nil {
			return err
		}
		defer roots.reservation.release()
		work := &releaseDuringSourceRead{Context: ctx, drop: roots.reservation.release}
		r := retainedReservation{retainedManager: f.manager, reservedRoots: roots, inspectGrant: func(context.Context) error {
			work.armed.Store(1)
			return nil
		}}
		err = r.measureSource(work, f.plan, f.scope, func(heldExport) error { t.Fatal("used a released source"); return nil })
		require.False(t, roots.stillReserved())
		return err
	})
	require.ErrorIs(t, err, errExportStorage)
	require.NotErrorIs(t, err, backend.ErrDemoteDataExceedsTier)

	for _, when := range []string{"before", "during"} {
		t.Run(when, func(t *testing.T) {
			require.NoError(t, f.inspect(ctx, context.Context.Err, func(h heldExport) error {
				roots := h.sourceReservation.reservedRoots
				work := &releaseDuringSourceRead{Context: ctx, drop: roots.reservation.release}
				if when == "before" {
					roots.reservation.release()
				} else {
					work.armed.Store(1)
				}
				require.ErrorIs(t, h.recheckSourceFiles(work), errExportStorage)
				require.False(t, roots.stillReserved())
				require.NoError(t, ctx.Err())
				return nil
			}))
		})
	}
}

func TestIntegration_XFS_ExportReadCancellation(t *testing.T) {
	f := makeExportDisk(t, testutil.SetupXFSLoopback(t))
	ctx := t.Context()
	for i, when := range []string{"start", "before-quota", "after-quota", "final"} {
		for _, release := range []bool{false, true} {
			name := when
			if release {
				name += "-and-release"
			}
			t.Run(name, func(t *testing.T) {
				require.NoError(t, f.inspect(ctx, context.Context.Err, func(h heldExport) error {
					copyOfReader := h
					roots := h.sourceReservation.reservedRoots
					child, cancel := context.WithCancel(ctx)
					defer cancel()
					work := &releaseDuringSourceRead{Context: child, drop: func() {
						if release {
							roots.reservation.release()
						}
						cancel()
					}}
					work.armed.Store(int32(i + 1))
					err := h.recheckSourceFiles(work)
					require.ErrorIs(t, child.Err(), context.Canceled)
					if release {
						require.ErrorIs(t, err, errExportStorage)
					} else {
						require.ErrorIs(t, err, context.Canceled)
					}
					require.ErrorIs(t, copyOfReader.recheckSourceFiles(ctx), errExportStorage)
					return nil
				}))
			})
		}
	}
}

func TestIntegration_XFS_ExportReadPanic(t *testing.T) {
	f := makeExportDisk(t, testutil.SetupXFSLoopback(t))
	ctx := t.Context()
	require.NoError(t, f.inspect(ctx, context.Context.Err, func(h heldExport) error {
		other := h
		work := &releaseDuringSourceRead{Context: ctx, drop: func() { panic("interrupted read") }}
		work.armed.Store(1)
		require.PanicsWithValue(t, "interrupted read", func() { _ = h.recheckSourceFiles(work) })
		require.True(t, h.sourceReservation.reservedRoots.stillReserved())
		require.ErrorIs(t, other.recheckSourceFiles(ctx), errExportStorage)
		return nil
	}))
}
