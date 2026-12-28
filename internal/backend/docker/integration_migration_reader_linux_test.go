//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
)

// Use a real private delivery, signed drain, journal transaction and
// allocator restart. A second, local worker reads the same member without
// a peer connection. No test code observes the child through its PID.
func TestIntegration_XFS_RecordedReader(t *testing.T) {
	rig := newTransferRig(t)
	for _, name := range []string{"upgrade", "downgrade", "same", "no-deadline", "device", "changed", "preexisting-bind", "creation", "submit", "quota", "post-wait", "post-join", "cancel", "shutdown", "panic"} {
		t.Run(name, func(t *testing.T) {
			oldMB, newMB := int64(4), int64(32)
			switch name {
			case "downgrade":
				oldMB, newMB = newMB, oldMB
			case "same":
				oldMB = newMB
			}
			p := rig.prepare(t, oldMB, newMB)
			v, record := p.restartImport(t, rig.to)
			x := v.stageManager
			root, project := p.stage(t)
			marker := filepath.Join(root, projectIDFile)
			b := p.destination.backend
			s := b.retentionStore
			device := x.scannedVolumeRoot.Device
			if name == "device" {
				device = p.retained.scannedVolumeRoot.Device
			}
			group, dev, probe := rig.release.MonitoredWorker(t, p.scope.Source.Intent.Destination, device)
			target := plannedReader{readerPlan: p.destPlan, assignedReader: record.ReaderOn(group, dev)}
			ids, names, reverse := maps.Clone(x.activeIDs), maps.Clone(x.importNames), maps.Clone(x.volumeToID)
			saved := make(map[fsidentity.Identity]struct{})
			for _, path := range []string{x.dataPath, root, marker} {
				var st unix.Stat_t
				require.NoError(t, unix.Lstat(path, &st))
				saved[fsidentity.Identity{Device: st.Dev, Inode: st.Ino}] = struct{}{}
			}
			bind := func() {
				require.NoError(t, unix.Mount(x.dataPath, x.dataPath, "", unix.MS_BIND, ""))
				t.Cleanup(func() { require.NoError(t, unix.Unmount(x.dataPath, 0)) })
			}
			if name == "preexisting-bind" {
				bind()
			}
			if name == "changed" {
				require.NoError(t, os.WriteFile(filepath.Join(root, "data", "state"), []byte("altered  bytes"), 0640))
				// The envelope check cannot attest file contents.
				require.NoError(t, v.checkRecordedStage(p.ctx, p.destPlan, record))
			}
			ctx, cancel := context.WithCancel(p.ctx)
			defer cancel()
			shutdown, stop := context.WithCancel(t.Context())
			defer stop()
			var caller context.Context = delayedAdapterStop{ctx}
			if name == "no-deadline" {
				caller = context.WithoutCancel(ctx)
			}
			refresh := v.refreshBackend
			var checks int
			lost := errors.New("storage ownership lost")
			v.refreshBackend = func(c context.Context) error {
				if err := refresh(c); err != nil {
					return err
				}
				checks++
				// Two preflight reads, then creation, submission, the
				// completed child and finally the joined group.
				if checks < 3 {
					return nil
				}
				_, err := s.CheckRecordedImport(c, record)
				require.ErrorIs(t, err, shared.ErrTransferBusy)
				active, err := probe.Populated()
				require.NoError(t, err)
				require.Equal(t, checks == 4, active)
				switch {
				case name == "creation" && checks == 3:
					return lost
				case name == "submit" && checks == 4:
					require.NoError(t, os.Rename(marker, marker+".old"))
					require.NoError(t, os.WriteFile(marker, []byte("0"), 0600))
				case name == "quota" && checks == 4:
					cmd := xfsLimitCmd(project, "31m", inodeHardFloor)
					require.NoError(t, exec.CommandContext(c, "xfs_quota", xfsQuotaArgs(cmd, rig.to)...).Run())
				case name == "post-wait" && checks == 5:
					bind()
				case name == "post-join" && checks == 6:
					delete(x.volumeToID, x.activeIDs[project])
				case name == "cancel" && checks == 4:
					cancel()
				case name == "shutdown" && checks == 4:
					stop()
				case name == "panic" && checks == 4:
					panic("reader interrupted")
				}
				return nil
			}
			preparer := importPreparer{importInspection: v, importShutdown: delayedAdapterStop{shutdown}}
			recheck := func() error { return preparer.recheckRecordedStage(caller, target) }
			var err error
			if name == "panic" {
				require.PanicsWithValue(t, "reader interrupted", func() { _ = recheck() })
			} else {
				err = recheck()
			}
			probe.RequireIdle(t)
			if name == "post-join" {
				x.volumeToID = maps.Clone(reverse)
			}
			want := map[string]int{"upgrade": 6, "downgrade": 6, "same": 6, "no-deadline": 0, "device": 2, "preexisting-bind": 1, "creation": 3, "post-wait": 5, "post-join": 6}
			expected, ok := want[name]
			if !ok {
				expected = 4
			}
			require.Equal(t, expected, checks, "returned %v", err)
			switch name {
			case "upgrade", "downgrade", "same":
				require.NoError(t, err)
				require.ErrorIs(t, recheck(), shared.ErrTransferConflict)
				require.Equal(t, 6, checks)
			case "preexisting-bind", "device", "no-deadline":
				require.Error(t, err)
			default:
				if name != "panic" {
					require.Error(t, err)
				}
				_, err = s.RecordedRetainedImport(p.ctx, p.booking, 1)
				require.ErrorIs(t, err, shared.ErrTransferBusy)
				require.Eventually(t, func() bool { return s.ReconcileRetainedReader(p.ctx, p.booking, group) == nil }, 2*time.Second, 10*time.Millisecond)
			}
			fresh, err := s.RecordedRetainedImport(p.ctx, p.booking, 1)
			require.NoError(t, err)
			if checks < 3 {
				require.Equal(t, record, fresh)
			} else {
				require.NotEqual(t, record, fresh)
			}
			require.Empty(t, x.liveImports)
			require.Equal(t, ids, x.activeIDs)
			require.Equal(t, names, x.importNames)
			require.Equal(t, reverse, x.volumeToID)
			for id := range saved {
				requireNoOpenNamespaceInode(t, id)
			}
			p.checkReceiptProgress(t, true)
			if name != "changed" {
				checkRetainedTree(t, root)
			}
			p.unchanged(t)
		})
	}
}

func (p transferTrial) reopenDestination(t *testing.T, oldMB, newMB int64) (transferHost, shared.DestinationReservation) {
	t.Helper()
	previous := p.destination
	s := previous.backend.retentionStore
	request, quote, err := s.ReservedDestination(p.booking)
	require.NoError(t, err)
	charged := previous.pool.Stats()
	p.senderProbe.RequireIdle(t)
	p.receiverProbe.RequireIdle(t)
	require.NoError(t, s.Close())
	require.NoError(t, previous.backend.releaseStore.Close())
	require.NoError(t, previous.backend.callbackStore.Close())

	f := migrationFitCase(t)
	f.source.ResourceProfiles[0].DiskMB = oldMB
	f.profiles[0].DiskMB = newMB
	b := openTransferHost(t, "destination", previous.journalPath, transferBooking(f))
	require.Equal(t, previous.backend.StorageIdentity(), b.backend.StorageIdentity())
	require.Equal(t, charged, b.pool.Stats())
	s = b.backend.retentionStore
	_, err = s.RecordedRetainedImport(p.ctx, p.booking, 1)
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	cmd, err := b.verifier.VerifyReserve(b.signed(t, migration.ReservePath, request))
	require.NoError(t, err)
	booking, err := s.ReserveDestination(cmd)
	require.NoError(t, err)
	require.Equal(t, p.booking.Fence(), booking.Fence())
	got, now, err := s.ReservedDestination(booking)
	require.NoError(t, err)
	require.Equal(t, request, got)
	require.Equal(t, quote, now)

	return b, booking
}

// Restart both durable owners. The same fence and bytes must survive,
// while neither an old reservation nor a reader from the old store may
// be used with the reopened allocator.
func TestIntegration_XFS_RecordedReaderRestart(t *testing.T) {
	rig := newTransferRig(t)
	for _, tc := range []struct {
		name         string
		oldMB, newMB int64
		interrupted  bool
	}{
		{"ready-upgrade", 4, 32, false},
		{"pending-downgrade", 32, 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := rig.prepare(t, tc.oldMB, tc.newMB)
			v, record := p.restartImport(t, rig.to)
			root, _ := p.stage(t)
			s := p.destination.backend.retentionStore
			charged := p.destination.pool.Stats()
			group, dev, probe := rig.release.MonitoredWorker(t, p.scope.Source.Intent.Destination, v.stageManager.scannedVolumeRoot.Device)
			old := plannedReader{readerPlan: p.destPlan, assignedReader: record.ReaderOn(group, dev)}
			if tc.interrupted {
				// Leave the durable reader claim behind at the creation check.
				lost := errors.New("reader lost before launch")
				refresh := v.refreshBackend
				var checks int
				v.refreshBackend = func(c context.Context) error {
					if err := refresh(c); err != nil {
						return err
					}
					checks++
					if checks == 3 {
						return lost
					}
					return nil
				}
				owner := importPreparer{importInspection: v}
				require.Error(t, owner.recheckRecordedStage(p.ctx, old))
				require.Equal(t, 3, checks)
				_, err := s.RecordedRetainedImport(p.ctx, p.booking, 1)
				require.ErrorIs(t, err, shared.ErrTransferBusy)
			}
			probe.RequireIdle(t)
			b, booking := p.reopenDestination(t, tc.oldMB, tc.newMB)
			s = b.backend.retentionStore
			x := importTestManager(t, rig.to, p.staging.dataPath)
			b.backend.volumes = projectVolumeRead(x)
			owner, err := newImportPreparer(storageMutationOperations{backend: b.backend, volumes: x})
			require.NoError(t, err)
			require.ErrorIs(t, owner.recheckRecordedStage(p.ctx, old), shared.ErrTransferConflict)
			if tc.interrupted {
				_, err = s.RecordedRetainedImport(p.ctx, booking, 1)
				require.ErrorIs(t, err, shared.ErrTransferBusy)
				wrong, _, other := rig.release.MonitoredWorker(t, p.scope.Source.Intent.Destination, x.scannedVolumeRoot.Device)
				require.Error(t, s.ReconcileRetainedReader(p.ctx, booking, wrong))
				other.RequireIdle(t)
				_, err = s.RecordedRetainedImport(p.ctx, booking, 1)
				require.ErrorIs(t, err, shared.ErrTransferBusy)
				require.NoError(t, s.ReconcileRetainedReader(p.ctx, booking, group))
			}
			fresh, err := s.RecordedRetainedImport(p.ctx, booking, 1)
			require.NoError(t, err)
			target := plannedReader{readerPlan: p.destPlan, assignedReader: fresh.ReaderOn(group, dev)}
			require.NoError(t, owner.recheckRecordedStage(p.ctx, target))
			probe.RequireIdle(t)
			require.ErrorIs(t, owner.recheckRecordedStage(p.ctx, target), shared.ErrTransferConflict)
			require.Equal(t, charged, b.pool.Stats())
			require.Empty(t, x.liveImports)
			require.Equal(t, p.staging.importNames, x.importNames)
			visible, err := x.ListForProof(p.ctx)
			require.NoError(t, err)
			require.Empty(t, visible)
			checkRetainedTree(t, root)
			p.destination, p.booking = b, booking
			p.checkReceiptProgress(t, true)
			// The original fixture still observes the old pool. Closing
			// its ledger fences accounting there. The reopened pool
			// above must carry the same charge with no hold.
			p.checkRetained(t, true)
		})
	}
}
