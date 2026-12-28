//go:build integration && amd64

package docker

import (
	"context"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
)

func (p transferTrial) recordVolume(t *testing.T) {
	t.Helper()
	b := p.destination
	target := plannedReceiver{receiverPlan: p.destPlan, assignedReceiver: p.receiver}
	done := make(chan error, 1)
	var send sync.WaitGroup
	send.Go(func() { done <- p.runSender() })
	defer send.Wait()
	defer p.cancelSender()
	err := p.preparer.receiveAndRecord(p.ctx, target, func(ctx context.Context, scope migration.Transfer) (migration.DrainImport, error) {
		if err := ctx.Err(); err != nil {
			return migration.DrainImport{}, err
		}
		require.Equal(t, p.scope, scope)
		return b.verifier.VerifyDrainImport(b.signed(t, migration.DrainImportPath, scope))
	})
	require.NoError(t, <-done, "receive failed with %v", err)
	require.NoError(t, err)
}

// Use the actual transfer, signed drain and journal commit. Reconstruct
// the allocator from disk, with no live opening or setup receipt.
func (p transferTrial) restartImport(t *testing.T, mount string) (storageInspection, shared.RecordedImport) {
	t.Helper()
	b := p.destination
	s := b.backend.retentionStore
	p.recordVolume(t)
	p.checkReceiptProgress(t, true)
	record, err := s.RecordedRetainedImport(p.ctx, p.booking, 1)
	require.NoError(t, err)
	require.NoError(t, p.preparer.importInspection.checkRecordedStage(p.ctx, p.destPlan, record))

	x := importTestManager(t, mount, p.staging.dataPath)
	b.backend.volumes = projectVolumeRead(x)
	reopened, err := newImportPreparer(storageMutationOperations{backend: b.backend, volumes: x})
	require.NoError(t, err)
	v := reopened.importInspection
	require.Empty(t, x.liveImports)
	require.Error(t, (storageInspection{}).checkRecordedStage(p.ctx, p.destPlan, record))
	require.Error(t, v.checkRecordedStage(p.ctx, p.destPlan, shared.RecordedImport{}))
	require.Equal(t, p.staging.importNames, x.importNames)
	require.NoError(t, v.checkRecordedStage(p.ctx, p.destPlan, record))
	p.unchanged(t)
	return v, record
}

func TestIntegration_XFS_RecordedStage(t *testing.T) {
	rig := newTransferRig(t)
	for _, name := range []string{"upgrade", "downgrade", "same", "stale", "cancel", "index", "reverse", "foreign",
		"mount-unknown", "parent-bind", "late-bind", "root-bind", "marker-bind", "root-replacement", "marker-replacement",
		"marker-link", "marker-fifo", "marker-hardlink", "marker-bytes", "mode", "inheritance", "project", "quota"} {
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
			// Capture identities before any rename and check the names
			// again afterward. Partial opens can pin either generation.
			identities := make(map[fsidentity.Identity]struct{})
			capture := func() {
				t.Helper()
				for _, path := range []string{x.dataPath, root, marker} {
					var st unix.Stat_t
					require.NoError(t, unix.Lstat(path, &st))
					identities[fsidentity.Identity{Device: st.Dev, Inode: st.Ino}] = struct{}{}
				}
			}
			capture()
			ctx, cancel := context.WithCancel(p.ctx)
			defer cancel()
			b := p.destination
			store := b.backend.retentionStore
			plan := p.destPlan
			bind := func(path string) {
				t.Helper()
				require.NoError(t, unix.Mount(path, path, "", unix.MS_BIND, ""))
				t.Cleanup(func() { require.NoError(t, unix.Unmount(path, 0)) })
			}
			var waits int
			refresh := v.refreshBackend
			v.refreshBackend = func(ctx context.Context) error {
				if err := refresh(ctx); err != nil {
					return err
				}
				waits++
				if waits == 2 {
					switch name {
					case "cancel":
						cancel()
					case "late-bind":
						bind(x.dataPath)
					case "stale":
						next := p.scope
						next.Epoch++
						cmd, err := b.verifier.VerifyRetireImport(b.signed(t, migration.RetireImportPath, next))
						require.NoError(t, err)
						require.NoError(t, store.RetireRetainedImport(p.booking, cmd))
					case "marker-replacement":
						body, err := os.ReadFile(marker)
						require.NoError(t, err)
						require.NoError(t, os.Rename(marker, marker+".old"))
						require.NoError(t, os.WriteFile(marker, body, 0600))
					}
				}
				return nil
			}
			switch name {
			case "foreign":
				plan = transferPlan{}
			case "index":
				delete(x.activeIDs, project)
			case "reverse":
				delete(x.volumeToID, x.activeIDs[project])
			case "mount-unknown":
				x.scannedVolumeMount = 0
			case "parent-bind":
				bind(x.dataPath)
			case "root-bind":
				bind(root)
			case "marker-bind":
				bind(marker)
			case "root-replacement":
				require.NoError(t, os.Rename(root, root+".old"))
				require.NoError(t, os.Mkdir(root, 0700))
				require.NoError(t, os.Mkdir(filepath.Join(root, "data"), 0700))
				require.NoError(t, os.WriteFile(marker, []byte("1"), 0600))
			case "marker-link", "marker-fifo":
				require.NoError(t, os.Rename(marker, marker+".old"))
				if name == "marker-link" {
					require.NoError(t, os.Symlink(marker+".old", marker))
				} else {
					require.NoError(t, unix.Mkfifo(marker, 0600))
				}
			case "marker-hardlink":
				require.NoError(t, os.Link(marker, marker+".link"))
			case "marker-bytes":
				require.NoError(t, os.WriteFile(marker, []byte("0"), 0600))
			case "mode":
				require.NoError(t, os.Chmod(root, 0755))
			case "inheritance", "project":
				dir, err := os.Open(root)
				require.NoError(t, err)
				attr, err := readXFSProjectAttributes(dir)
				require.NoError(t, err)
				if name == "inheritance" {
					attr.XFlags &^= linuxFSXFlagProjInherit
				} else {
					attr.ProjectID = 0
				}
				require.Zero(t, xfsAttributeIoctl(int(dir.Fd()), linuxFSIOCFSSetXAttr, &attr))
				require.NoError(t, dir.Close())
			case "quota":
				cmd := xfsLimitCmd(project, "31m", inodeHardFloor)
				require.NoError(t, exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs(cmd, rig.to)...).Run())
			}

			ids, reverse, names := maps.Clone(x.activeIDs), maps.Clone(x.volumeToID), maps.Clone(x.importNames)
			err := v.checkRecordedStage(ctx, plan, record)
			// Distinguish refusals during lookup, opening, comparison
			// and the storage recheck after the second authority wait.
			expectedWaits := 1
			switch name {
			case "foreign":
				expectedWaits = 0
			case "upgrade", "downgrade", "same", "stale", "cancel", "late-bind", "marker-replacement",
				"marker-bytes", "inheritance", "project", "quota":
				expectedWaits = 2
			}
			require.Equal(t, expectedWaits, waits)
			switch name {
			case "upgrade", "downgrade", "same":
				require.NoError(t, err)
				checkRetainedTree(t, root)
				visible, err := x.ListForProof(ctx)
				require.NoError(t, err)
				require.Empty(t, visible)
			case "cancel":
				require.ErrorIs(t, err, context.Canceled)
			case "stale":
				require.ErrorIs(t, err, shared.ErrTransferConflict)
				fresh, err := store.RecordedRetainedImport(ctx, p.booking, 1)
				require.NoError(t, err)
				require.NotEqual(t, record, fresh)
				require.NoError(t, v.checkRecordedStage(ctx, plan, fresh))
			case "root-replacement":
				require.ErrorIs(t, err, shared.ErrTransferConflict)
			case "quota":
				require.ErrorIs(t, err, errImportQuota)
			default:
				require.Error(t, err)
			}
			require.Equal(t, ids, x.activeIDs)
			require.Equal(t, reverse, x.volumeToID)
			require.Equal(t, names, x.importNames)
			require.Empty(t, x.liveImports)
			if name != "stale" {
				current, err := store.RecordedRetainedImport(p.ctx, p.booking, 1)
				require.NoError(t, err)
				require.Equal(t, record, current)
			}
			capture()
			for id := range identities {
				requireNoOpenNamespaceInode(t, id)
			}
			p.unchanged(t)
		})
	}
}
