//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
)

// Stop at the real second physical reservation. The first root is
// already held and the higher-numbered root is held by another user.
type stopOnSealWait struct {
	context.Context
	access  *volumeAccessCoordinator
	blocked fsidentity.Identity
	stop    context.CancelFunc
}

func (c stopOnSealWait) Done() <-chan struct{} {
	c.access.mu.Lock()
	entry := c.access.active[c.blocked]
	waiting := len(c.access.active) == 2 && entry != nil && entry.users == 2
	c.access.mu.Unlock()
	if waiting {
		c.stop()
	}
	return c.Context.Done()
}

// A real, recorded pair spans a destination restart. The only fake
// writer observations are at the Docker API boundary.
func TestIntegration_XFS_PrivateSeal(t *testing.T) {
	rig := newTransferRig(t)
	for _, tc := range []struct {
		name         string
		oldMB, newMB int64
		loss         snapshotLoss
	}{
		{"upgrade", 4, 32, snapshotOK},
		{"downgrade", 32, 4, snapshotCallerLost},
		{"owner-return", 4, 32, snapshotOwnerLost},
		{"shutdown-return", 32, 4, snapshotShutdown},
		{"late-launch", 4, 32, snapshotOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := rig.prepareWithLayout(t, tc.oldMB, tc.newMB, 1<<20)
			require.Positive(t, p.destLayout.EncodedBytes())
			charged := p.destination.pool.Stats()
			p.recordVolume(t)
			p.drainClaimedSender(t)
			firstRoot, firstID := p.stage(t)
			next := p.scope
			next.Volume++
			next.Epoch++
			q := rig.secondMember(t, p, next)
			q.recordVolume(t)
			q.drainClaimedSender(t)
			secondRoot, _ := q.stage(t)
			later := next
			if tc.name == "downgrade" {
				later.Epoch++
				q.retireUnusedMember(t, later)
			}
			q.destination, q.booking = q.reopenDestination(t, tc.oldMB, tc.newMB)
			b := q.destination.backend
			s := b.retentionStore
			x := importTestManager(t, rig.to, q.staging.dataPath)
			b.volumes = projectVolumeRead(x)
			require.Len(t, x.importNames, 2)
			require.Empty(t, x.liveImports)
			group, dev, probe := rig.release.MonitoredWorker(t, next.Source.Intent.Destination, x.scannedVolumeRoot.Device)
			owner, err := newImportPreparer(storageMutationOperations{backend: b, volumes: x})
			require.NoError(t, err)
			fresh := func(n int) plannedReader {
				m, err := s.RecordedRetainedImport(p.ctx, q.booking, n)
				require.NoError(t, err)
				return plannedReader{readerPlan: p.destPlan, assignedReader: m.ReaderOn(group, dev)}
			}
			private := func(t *testing.T) {
				t.Helper()
				probe.RequireIdle(t)
				b.volumeAccess.mu.Lock()
				roots, leases := len(b.volumeAccess.active), len(b.volumeAccess.scopes)
				b.volumeAccess.mu.Unlock()
				require.Zero(t, roots)
				require.Zero(t, leases)
				require.True(t, b.volumeAccess.namespaceGate().TryAcquire(volumeNamespaceExclusive))
				b.volumeAccess.namespaceGate().Release(volumeNamespaceExclusive)
				require.Equal(t, charged, q.destination.pool.Stats())
				visible, err := x.ListForProof(p.ctx)
				require.NoError(t, err)
				require.Empty(t, visible)
				checkRetainedTree(t, firstRoot)
				p.checkRetained(t, true)
			}
			denied := func(t *testing.T, value shared.PrivateImportSeal, err error) {
				t.Helper()
				require.Error(t, err)
				require.Zero(t, value)
				require.NotErrorIs(t, err, shared.ErrImportSealUnknown)
				got, readErr := s.RetainedImportSeal(p.ctx, q.booking)
				require.ErrorIs(t, readErr, shared.ErrImportNotSealed)
				require.Zero(t, got)
				private(t)
			}
			if tc.name == "late-launch" {
				journal, err := shared.NewVolumeLaunchJournal(b.callbackStore)
				require.NoError(t, err)
				operations, err := shared.NewOperationSettlement(b.callbackStore, b.releaseStore)
				require.NoError(t, err)
				launch := volumeDispatchForJournal(t, b.callbackStore, operations)
				id, err := fsidentity.InspectDirectory(secondRoot)
				require.NoError(t, err)
				listed := 0
				b.docker = &mockDockerClient{ListVolumeWritersFn: func(context.Context) ([]ContainerInfo, error) {
					listed++
					launch.execute(t, func(_ context.Context, q *quiescedVolumes) error {
						_, err := journal.Begin(q.mutations.volumeLaunchOrigin(), []fsidentity.Identity{id})
						return err
					})
					return nil, nil
				}}
				owner.interceptMember(func(m memberRead) (shared.RecordedComparison, error) {
					t.Fatal("reader started under unresolved launch debt")
					return shared.RecordedComparison{}, nil
				})
				for range 2 {
					got, err := owner.sealRecordedSet(p.ctx, fresh(1))
					require.ErrorIs(t, err, shared.ErrTransferBusy)
					denied(t, got, err)
					require.Equal(t, 1, listed)
				}
				count, err := journal.PendingCount()
				require.NoError(t, err)
				require.Equal(t, 1, count)
				return
			}
			t.Run("interrupted-reservation", func(t *testing.T) {
				one, err := fsidentity.InspectDirectory(firstRoot)
				require.NoError(t, err)
				two, err := fsidentity.InspectDirectory(secondRoot)
				require.NoError(t, err)
				if one.Inode > two.Inode {
					one, two = two, one
				}
				require.Equal(t, one.Device, two.Device)
				require.Less(t, one.Inode, two.Inode)
				blocker, err := b.volumeAccess.reserve(p.ctx, []fsidentity.Identity{two})
				require.NoError(t, err)
				defer blocker.release()
				shutdown, stop := context.WithCancel(t.Context())
				defer stop()
				attempt := owner
				attempt.importShutdown = shutdown
				attempt.sealPrivate = func(c context.Context, v *recordedStorage, target plannedReader) (shared.PrivateImportSeal, error) {
					return owner.sealPrivate(stopOnSealWait{c, &b.volumeAccess, two, stop}, v, target)
				}
				got, err := attempt.sealRecordedSet(p.ctx, fresh(1))
				require.ErrorIs(t, shutdown.Err(), context.Canceled)
				require.NoError(t, p.ctx.Err())
				require.ErrorIs(t, err, shared.ErrTransferConflict)
				require.NotErrorIs(t, err, context.Canceled)
				require.False(t, blocker.lifetime.released.Load())
				blocker.release()
				denied(t, got, err)
			})
			t.Run("panic-during-inspection", func(t *testing.T) {
				// Exercise the reservation itself without the adapter's
				// outer cleanup. No handle may escape this unwind.
				start := fresh(1)
				fault := errors.New("interrupted writer inventory")
				require.NoError(t, owner.withRecordedReader(p.ctx, func(c context.Context, v *recordedStorage) error {
					held := &privateImportSet{sealInspection: v, sealPlan: start.readerPlan,
						sealAccess: &b.volumeAccess, sealSettlement: b.closeSettlement}
					defer func() { require.NoError(t, held.releasePrivateSet()) }()
					var parent *os.File
					var roots *reservedVolumeSet
					held.sealWriters = func(context.Context) ([]ContainerInfo, error) {
						parent, roots = held.sealParent, held.sealRoots
						panic(fault)
					}
					require.PanicsWithValue(t, fault, func() {
						_, _ = s.SealRecordedSet(c, start.assignedReader, held)
					})
					require.NotNil(t, parent)
					require.NotNil(t, roots)
					require.Len(t, roots.ids, 2)
					require.True(t, roots.lifetime.released.Load())
					_, err := parent.Stat()
					require.ErrorIs(t, err, os.ErrClosed)
					require.Zero(t, *held)
					return nil
				}))
				private(t)
			})
			for _, mode := range []string{"wrong-first", "wrong-plan", "writer", "read-only-parent", "read-only-alias", "list-failure", "list-shutdown", "mount-before", "owner-before", "owner-after", "first-quota", "first-marker", "mount-after", "lost-reply", "late-caller", "late-shutdown"} {
				t.Run(mode, func(t *testing.T) {
					start := fresh(1)
					if mode == "wrong-first" {
						start = fresh(2)
					}
					if mode == "wrong-plan" {
						start.readerPlan = transferPlan{}
					}
					attempt := owner
					ctx, cancel := context.WithCancel(p.ctx)
					defer cancel()
					shutdown, stop := context.WithCancel(t.Context())
					defer stop()
					attempt.importShutdown = shutdown
					calls, lists := 0, 0
					var restore func()
					defer func() {
						if restore != nil {
							restore()
						}
					}()
					bind := func() {
						require.NoError(t, unix.Mount(x.dataPath, x.dataPath, "", unix.MS_BIND, ""))
						restore = func() { require.NoError(t, unix.Unmount(x.dataPath, 0)) }
					}
					if mode == "mount-before" {
						bind()
					}
					var alias string
					if mode == "read-only-alias" {
						// An unrelated spelling that still pins the second
						// root must pass through the physical mount check.
						alias = t.TempDir()
						require.False(t, (retainedWriterRoot{retainedPath: secondRoot, canonicalPath: secondRoot}).writerOverlaps(alias))
						require.NoError(t, unix.Mount(secondRoot, alias, "", unix.MS_BIND, ""))
						restore = func() { require.NoError(t, unix.Unmount(alias, 0)) }
						require.NoError(t, unix.Mount("", alias, "", unix.MS_REMOUNT|unix.MS_BIND|unix.MS_RDONLY, ""))
						var mounted unix.Statfs_t
						require.NoError(t, unix.Statfs(alias, &mounted))
						require.NotZero(t, mounted.Flags&unix.ST_RDONLY)
					}
					b.docker = &mockDockerClient{ListVolumeWritersFn: func(context.Context) ([]ContainerInfo, error) {
						lists++
						b.volumeAccess.mu.Lock()
						count := len(b.volumeAccess.active)
						b.volumeAccess.mu.Unlock()
						require.Equal(t, 2, count)
						require.False(t, b.volumeAccess.namespaceGate().TryAcquire(volumeNamespaceExclusive))
						if lists == 1 {
							switch mode {
							case "writer", "read-only-parent", "read-only-alias":
								m := ContainerMount{Type: "bind", Source: secondRoot}
								if mode == "read-only-parent" {
									m.Source = x.dataPath
									m.ReadOnly = true
								}
								if mode == "read-only-alias" {
									m.Source = alias
									m.ReadOnly = true
								}
								return []ContainerInfo{{ContainerID: "other", Mounts: []ContainerMount{m}}}, nil
							case "owner-before":
								later.Epoch++
								q.retireUnusedMember(t, later)
							case "list-failure", "list-shutdown":
								if mode == "list-shutdown" {
									stop()
								}
								return nil, errors.New("private Docker error")
							}
						} else {
							require.Equal(t, 2, calls)
							switch mode {
							case "owner-after":
								later.Epoch++
								q.retireUnusedMember(t, later)
							case "first-quota":
								require.NoError(t, lowerTransferQuota(p.ctx, firstID, int(tc.newMB)-1, rig.to))
								restore = func() { require.NoError(t, lowerTransferQuota(p.ctx, firstID, int(tc.newMB), rig.to)) }
							case "first-marker":
								path := filepath.Join(firstRoot, projectIDFile)
								require.NoError(t, os.Chmod(path, 0644))
								restore = func() { require.NoError(t, os.Chmod(path, 0600)) }
							case "mount-after":
								bind()
							case "late-caller":
								cancel()
							case "late-shutdown":
								stop()
							}
						}
						return nil, nil
					}}
					attempt.interceptMember(func(m memberRead) (shared.RecordedComparison, error) {
						calls++
						got, err := m.compare()
						require.NoError(t, err)
						if mode == "lost-reply" {
							return shared.RecordedComparison{}, nil
						}
						return got, nil
					})
					got, err := attempt.sealRecordedSet(ctx, start)
					if restore != nil {
						restore()
						restore = nil
					}
					denied(t, got, err)
					if mode == "read-only-alias" {
						require.ErrorIs(t, err, errExportStorage)
					}
					if mode == "owner-before" || mode == "owner-after" || mode == "list-shutdown" {
						require.ErrorIs(t, err, shared.ErrTransferConflict)
					}
					require.NotContains(t, err.Error(), x.dataPath)
					require.NotContains(t, err.Error(), "private Docker error")
					switch mode {
					case "wrong-first", "wrong-plan", "mount-before":
						require.Zero(t, lists)
						require.Zero(t, calls)
					case "owner-before", "writer", "read-only-parent", "read-only-alias", "list-failure", "list-shutdown":
						require.Equal(t, 1, lists)
						require.Zero(t, calls)
					case "lost-reply":
						require.Equal(t, 1, lists)
						require.Equal(t, 1, calls)
					default:
						require.Equal(t, 2, lists)
						require.Equal(t, 2, calls)
					}
				})
			}
			listed := 0
			b.docker = &mockDockerClient{ListVolumeWritersFn: func(context.Context) ([]ContainerInfo, error) { listed++; return nil, nil }}
			start := fresh(1)
			work, cancel := context.WithCancel(p.ctx)
			defer cancel()
			final := owner
			if tc.name == "downgrade" {
				// Lose the response after readback and storage release.
				final.sealPrivate = func(c context.Context, v *recordedStorage, target plannedReader) (shared.PrivateImportSeal, error) {
					got, err := owner.sealPrivate(c, v, target)
					require.NoError(t, err)
					cancel()
					return got, nil
				}
			}
			got, err := final.sealRecordedSet(work, start)
			if tc.name == "downgrade" {
				require.ErrorIs(t, err, shared.ErrImportSealUnknown)
				require.ErrorIs(t, err, context.Canceled)
				require.Zero(t, got)
			} else {
				require.NoError(t, err)
				require.NotZero(t, got)
			}
			read, err := s.RetainedImportSeal(p.ctx, q.booking)
			require.NoError(t, err)
			require.NotZero(t, read)
			// A real durable answer is unusable together with a release
			// error. The next journal read must still recover the seal.
			failed, releaseErr := privateSealReply(read, errImportSetup)
			require.ErrorIs(t, releaseErr, errImportSetup)
			require.ErrorIs(t, releaseErr, shared.ErrImportSealUnknown)
			require.Zero(t, failed)
			if tc.name == "upgrade" {
				require.Equal(t, got, read)
			}
			again, err := owner.sealRecordedSet(p.ctx, start)
			require.ErrorIs(t, err, shared.ErrTransferConflict)
			require.Zero(t, again)
			require.Equal(t, 2, listed)
			private(t)
			want := p.checkSnapshot(t, owner, q, read, later, tc.loss)
			private(t)
			reopened, booking := q.reopenDestination(t, tc.oldMB, tc.newMB)
			recovered := reopened.backend.retentionStore
			_, err = recovered.RetainedImportSeal(p.ctx, q.booking)
			require.ErrorIs(t, err, shared.ErrTransferConflict)
			confirmed, err := recovered.RetainedImportSeal(p.ctx, booking)
			require.NoError(t, err)
			require.NotZero(t, confirmed)
			snapshot, err := recovered.ReadImportSnapshot(p.ctx, confirmed)
			require.NoError(t, err)
			require.Equal(t, want, snapshot.ManifestSHA256(later))
			require.False(t, snapshot.MatchesSealedBooking(read))
			require.True(t, snapshot.MatchesSealedBooking(confirmed))
			require.Empty(t, snapshot.ManifestSHA256(p.scope))
			if later != next {
				require.Empty(t, snapshot.ManifestSHA256(next))
			}
			scanned := importTestManager(t, rig.to, q.staging.dataPath)
			reopened.backend.volumes = projectVolumeRead(scanned)
			current, err := newImportPreparer(storageMutationOperations{backend: reopened.backend, volumes: scanned})
			require.NoError(t, err)
			_, err = current.saveRecordedLayout(p.ctx, read, p.destLayout)
			require.ErrorIs(t, err, shared.ErrTransferConflict)
			require.NotErrorIs(t, err, shared.ErrImportSnapshotUnknown)
			replay, err := current.saveRecordedLayout(p.ctx, confirmed, p.destLayout)
			require.NoError(t, err)
			require.True(t, replay.ReplaysSeal(confirmed))
			require.Equal(t, want, replay.ManifestSHA256(later))
			after, err := recovered.RetainedImportSeal(p.ctx, booking)
			require.NoError(t, err)
			require.Equal(t, confirmed, after)
			require.Equal(t, charged, reopened.pool.Stats())
			_, err = recovered.RecordedRetainedImport(p.ctx, booking, 1)
			require.ErrorIs(t, err, shared.ErrTransferConflict)
			require.NoError(t, recovered.Healthy())
			// Close A independently. A later unused epoch retired at both
			// stores must match both observations after B has reopened.
			a := p.source
			cmd, err := a.verifier.VerifyCloseExports(a.signed(t, migration.CloseExportsPath, later))
			require.NoError(t, err)
			closed, err := a.backend.closeSettlement.CloseExports(p.ctx, p.sourcePin, p.bookedTarget, cmd)
			require.NoError(t, err)
			require.True(t, closed.ClosesTransfer(later))
			require.False(t, closed.ClosesTransfer(p.scope))
			if later != next {
				require.False(t, closed.ClosesTransfer(next))
			}
			p.checkRetained(t, true)
		})
	}
}
