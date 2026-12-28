//go:build integration && amd64

package docker

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
)

func (p transferTrial) drainClaimedSender(t *testing.T) {
	t.Helper()
	p.senderProbe.RequireIdle(t)
	a := p.source
	cmd, err := a.verifier.VerifyDrainExport(a.signed(t, migration.DrainExportPath, p.scope))
	require.NoError(t, err)
	require.ErrorIs(t, a.backend.closeSettlement.DrainExport(p.sourcePin, p.bookedTarget, cmd), shared.ErrTransferBusy)
	require.NoError(t, p.drainSender(cmd))
	// Replay with a separate signed command after a possible lost reply.
	cmd, err = a.verifier.VerifyDrainExport(a.signed(t, migration.DrainExportPath, p.scope))
	require.NoError(t, err)
	require.NoError(t, p.drainSender(cmd))
}

func (p transferTrial) retireUnusedMember(t *testing.T, scope migration.Transfer) {
	t.Helper()
	a, b := p.source, p.destination
	out, err := a.verifier.VerifyRetireExport(a.signed(t, migration.RetireExportPath, scope))
	require.NoError(t, err)
	in, err := b.verifier.VerifyRetireImport(b.signed(t, migration.RetireImportPath, scope))
	require.NoError(t, err)
	require.NoError(t, a.backend.closeSettlement.RetireExport(p.sourcePin, p.bookedTarget, out))
	require.NoError(t, b.backend.retentionStore.RetireRetainedImport(p.booking, in))
}

func (rig transferRig) secondMember(t *testing.T, p transferTrial, scope migration.Transfer) transferTrial {
	t.Helper()
	x := importTestManager(t, rig.to, p.staging.dataPath)
	b := p.destination.backend
	b.volumes = projectVolumeRead(x)
	preparer, err := newImportPreparer(storageMutationOperations{backend: b, volumes: x})
	require.NoError(t, err)
	sender, sourceDev, sourceProbe := rig.release.MonitoredWorker(t, scope.Source.Intent.Source, p.retained.scannedVolumeRoot.Device)
	receiver, destDev, destProbe := rig.release.MonitoredWorker(t, scope.Source.Intent.Destination, x.scannedVolumeRoot.Device)
	left, right, closePeer := pairTransferHosts(t, p.ctx, p.source, p.destination, scope, p.sourcePin, p.bookedTarget, p.booking)
	t.Cleanup(func() { _ = closePeer() })
	sendCtx, cancel := context.WithCancel(p.ctx)
	t.Cleanup(cancel)
	return transferTrial{
		ctx: p.ctx, scope: scope, source: p.source, destination: p.destination, staging: x, retained: p.retained,
		senderProbe: sourceProbe, receiverProbe: destProbe, cancelSender: cancel,
		reader: p.reader, sourcePlan: p.sourcePlan, destPlan: p.destPlan, sourcePin: p.sourcePin, bookedTarget: p.bookedTarget,
		preparer: preparer, receiver: right.ReceiverOn(receiver, destDev), booking: p.booking,
		runExport: func(send shared.SendRetained) error { return left.RunSender(sendCtx, sender, sourceDev, send) },
		drainSender: func(cmd migration.DrainExport) error {
			return p.source.backend.closeSettlement.ReconcileExportWorker(p.ctx, p.sourcePin, p.bookedTarget, cmd, sender, sourceDev)
		},
	}
}

// A private prefix crosses a destination restart. Epoch two can be
// retired without data. Epoch three must still select the second
// durable volume. No successful read may authorize another member.
func TestIntegration_XFS_RecordedVolumeSet(t *testing.T) {
	rig := newTransferRig(t)
	for _, tc := range []struct {
		name         string
		oldMB, newMB int64
		gap          bool
	}{
		{"upgrade", 4, 32, false}, {"downgrade-retired", 32, 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := rig.prepare(t, tc.oldMB, tc.newMB)
			sourceTwo := p.retained.HostPath(p.names[1].value())
			secondFile := func(root string) string { return filepath.Join(root, "config", "second") }
			require.NoError(t, os.WriteFile(secondFile(sourceTwo), []byte("volume two"), 0600))
			charged := p.destination.pool.Stats()
			_, prior := p.restartImport(t, rig.to)
			firstRoot, firstProject := p.stage(t)
			p.drainClaimedSender(t)
			p.destination, p.booking = p.reopenDestination(t, tc.oldMB, tc.newMB)
			s := p.destination.backend.retentionStore
			_, err := s.CheckRecordedImport(p.ctx, prior)
			require.ErrorIs(t, err, shared.ErrTransferConflict)
			first, err := s.RecordedRetainedImport(p.ctx, p.booking, 1)
			require.NoError(t, err)
			firstScope, err := s.CheckRecordedImport(p.ctx, first)
			require.NoError(t, err)
			require.Equal(t, p.scope, firstScope)
			_, err = s.RecordedRetainedImport(p.ctx, p.booking, 2)
			require.ErrorIs(t, err, shared.ErrTransferConflict)
			next := p.scope
			next.Volume++
			next.Epoch++
			if tc.gap {
				p.retireUnusedMember(t, next)
				_, err = s.CheckRecordedImport(p.ctx, first)
				require.ErrorIs(t, err, shared.ErrTransferConflict)
				next.Epoch++
			}
			q := rig.secondMember(t, p, next)
			q.recordVolume(t)
			q.drainClaimedSender(t)
			q.receiverProbe.RequireIdle(t)
			secondRoot, secondProject := q.stage(t)
			require.NotEqual(t, firstProject, secondProject)
			require.NotEqual(t, firstRoot, secondRoot)
			_, err = s.CheckRecordedImport(p.ctx, first)
			require.ErrorIs(t, err, shared.ErrTransferConflict)
			// Restart after the final write as well. Both stages must be
			// reserved, neither visible or obtainable as a live setup.
			b, booking := q.reopenDestination(t, tc.oldMB, tc.newMB)
			s = b.backend.retentionStore
			x := importTestManager(t, rig.to, q.staging.dataPath)
			b.backend.volumes = projectVolumeRead(x)
			require.Len(t, x.importNames, 2)
			require.Empty(t, x.liveImports)
			owner, err := newImportPreparer(storageMutationOperations{backend: b.backend, volumes: x})
			require.NoError(t, err)
			group, dev, probe := rig.release.MonitoredWorker(t, p.scope.Source.Intent.Destination, x.scannedVolumeRoot.Device)
			stale, err := s.RecordedRetainedImport(p.ctx, booking, 2)
			require.NoError(t, err)
			for _, expected := range []migration.Transfer{p.scope, next} {
				if expected.Volume == 2 {
					require.ErrorIs(t, owner.recheckRecordedStage(p.ctx, plannedReader{readerPlan: p.destPlan, assignedReader: stale.ReaderOn(group, dev)}), shared.ErrTransferConflict)
				}
				record, err := s.RecordedRetainedImport(p.ctx, booking, expected.Volume)
				require.NoError(t, err)
				actual, err := s.CheckRecordedImport(p.ctx, record)
				require.NoError(t, err)
				require.Equal(t, expected, actual)
				require.NoError(t, owner.recheckRecordedStage(p.ctx, plannedReader{readerPlan: p.destPlan, assignedReader: record.ReaderOn(group, dev)}))
				probe.RequireIdle(t)
				require.Equal(t, charged, b.pool.Stats())
			}
			// A complete pass always starts at the first member. Each
			// new comparison must have released the previous pair.
			fresh := func(index int) plannedReader {
				member, err := s.RecordedRetainedImport(p.ctx, booking, index)
				require.NoError(t, err)
				return plannedReader{readerPlan: p.destPlan, assignedReader: member.ReaderOn(group, dev)}
			}
			firstRead := fresh(1)
			require.ErrorIs(t, owner.recheckRecordedSet(p.ctx, fresh(2)), shared.ErrTransferConflict)
			missing := owner
			missing.importInspection.readSet = nil
			require.ErrorIs(t, missing.recheckRecordedSet(p.ctx, firstRead), errImportSetup)
			for _, mode := range []string{"interleaved", "lost-reply", "complete"} {
				pass := owner
				calls := 0
				var last []*os.File
				closed := func() {
					for _, file := range last {
						_, statErr := file.Stat()
						require.ErrorIs(t, statErr, os.ErrClosed)
					}
				}
				pass.importInspection.readMember = func(ctx context.Context, request shared.RecordedReader, dir, marker *os.File, layout shared.StageLayout, inspect func(context.Context) error) (shared.RecordedComparison, error) {
					closed()
					last = []*os.File{dir, marker}
					calls++
					got, checkErr := s.CheckRecordedImport(ctx, request.Observation())
					require.NoError(t, checkErr)
					require.Equal(t, calls, got.Volume)
					proof, readErr := owner.importInspection.readMember(ctx, request, dir, marker, layout, inspect)
					require.NoError(t, readErr)
					require.NotZero(t, proof)
					probe.RequireIdle(t)
					if calls == 1 {
						switch mode {
						case "interleaved":
							require.NoError(t, owner.recheckRecordedStage(p.ctx, fresh(1)))
						case "lost-reply":
							return shared.RecordedComparison{}, nil
						}
					}
					return proof, nil
				}
				start := fresh(1)
				readErr := pass.recheckRecordedSet(p.ctx, start)
				closed()
				if mode == "complete" {
					require.NoError(t, readErr)
					require.Equal(t, 2, calls)
				} else {
					require.ErrorIs(t, readErr, shared.ErrTransferConflict)
					require.Equal(t, 1, calls)
				}
				require.ErrorIs(t, owner.recheckRecordedSet(p.ctx, start), shared.ErrTransferConflict)
				probe.RequireIdle(t)
				require.Equal(t, charged, b.pool.Stats())
			}
			for _, index := range []int{1, 2, 3} {
				denied := next
				denied.Volume = index
				denied.Epoch++
				grant, err := b.verifier.VerifyImport(b.signed(t, migration.ImportPath, denied))
				require.NoError(t, err)
				_, err = s.InspectRetainedImport(booking, grant)
				require.ErrorIs(t, err, shared.ErrTransferConflict)
			}
			visible, err := x.ListForProof(p.ctx)
			require.NoError(t, err)
			require.Empty(t, visible)
			checkRetainedTree(t, firstRoot)
			for _, root := range []string{sourceTwo, secondRoot} {
				content, err := os.ReadFile(secondFile(root))
				require.NoError(t, err)
				require.Equal(t, "volume two", string(content))
			}
			p.checkRetained(t, true)
		})
	}
}
