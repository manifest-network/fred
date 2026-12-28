//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/transfertest"
	"github.com/manifest-network/fred/internal/migration"
)

// Intercept only the member comparison, preserving the real journal
// and the original pair of pinned files for every other method.
type memberProbe struct {
	recordedJournal
	read func(memberRead) (shared.RecordedComparison, error)
}

type memberRead struct {
	journal     recordedJournal
	ctx         context.Context
	request     shared.RecordedReader
	dir, marker *os.File
	layout      shared.StageLayout
	inspect     func(context.Context) error
}

func (m memberRead) compare() (shared.RecordedComparison, error) {
	return m.journal.RecheckRecordedImport(m.ctx, m.request, m.dir, m.marker, m.layout, m.inspect)
}

func (p memberProbe) RecheckRecordedImport(ctx context.Context, r shared.RecordedReader, dir, marker *os.File, layout shared.StageLayout, inspect func(context.Context) error) (shared.RecordedComparison, error) {
	return p.read(memberRead{p.recordedJournal, ctx, r, dir, marker, layout, inspect})
}

func (p *importPreparer) interceptMember(read func(memberRead) (shared.RecordedComparison, error)) {
	p.importInspection.stageJournal = memberProbe{p.importInspection.stageJournal, read}
}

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
			p.destination, p.booking = b, booking
			s = p.destination.backend.retentionStore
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
			// A parent overmount would mask the original rejection if the pass
			// opened storage before validating the member, plan or backend.
			t.Run("order-before-pin", func(t *testing.T) {
				require.NoError(t, unix.Mount(x.dataPath, x.dataPath, "", unix.MS_BIND, ""))
				defer func() { require.NoError(t, unix.Unmount(x.dataPath, 0)) }()
				rejected := errors.New("backend lost before pin")
				pass := owner
				refreshes := 0
				pass.importInspection.refreshBackend = func(context.Context) error {
					refreshes++
					return rejected
				}
				wrong := firstRead
				wrong.readerPlan = transferPlan{}
				t.Run("plan", func(t *testing.T) {
					require.ErrorIs(t, pass.recheckRecordedSet(p.ctx, wrong), shared.ErrTransferConflict)
				})
				t.Run("peer", func(t *testing.T) {
					other := pass
					other.importInspection.stagePeer = p.scope.Source.Intent.Source
					require.ErrorIs(t, other.recheckRecordedSet(p.ctx, firstRead), shared.ErrTransferConflict)
				})
				require.Zero(t, refreshes)
				require.ErrorIs(t, pass.recheckRecordedSet(p.ctx, firstRead), rejected)
				require.Equal(t, 1, refreshes)
				require.Equal(t, charged, b.pool.Stats())
				require.Equal(t, firstRead.assignedReader, fresh(1).assignedReader)
				probe.RequireIdle(t)
			})
			require.ErrorIs(t, owner.recheckRecordedSet(p.ctx, fresh(2)), shared.ErrTransferConflict)
			missing := owner
			missing.importInspection.stageJournal = nil
			require.ErrorIs(t, missing.recheckRecordedSet(p.ctx, firstRead), errImportSetup)
			checkSingleReaderReturn(t, p.ctx, owner, fresh, probe)
			for _, mode := range []string{"interleaved", "lost-reply", "parent-drift", "interrupt-second", "complete"} {
				pass := owner
				ctx, cancel := context.WithCancel(p.ctx)
				unmount := func() {}
				interrupted := false
				calls := 0
				var last []*os.File
				closed := func() {
					for _, file := range last {
						_, statErr := file.Stat()
						require.ErrorIs(t, statErr, os.ErrClosed)
					}
				}
				pass.interceptMember(func(m memberRead) (shared.RecordedComparison, error) {
					closed()
					last = []*os.File{m.dir, m.marker}
					calls++
					got, checkErr := s.CheckRecordedImport(m.ctx, m.request.Observation())
					require.NoError(t, checkErr)
					require.Equal(t, calls, got.Volume)
					if calls == 2 && mode == "interrupt-second" {
						check := m.inspect
						m.inspect = func(c context.Context) error {
							if err := check(c); err != nil {
								return err
							}
							active, err := probe.Populated()
							require.NoError(t, err)
							if active {
								interrupted = true
								cancel()
								require.ErrorIs(t, c.Err(), context.Canceled)
							}
							return c.Err()
						}
						return m.compare()
					}
					proof, readErr := m.compare()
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
					if calls == 2 && mode == "parent-drift" {
						require.NoError(t, unix.Mount(x.dataPath, x.dataPath, "", unix.MS_BIND, ""))
						unmount = sync.OnceFunc(func() { require.NoError(t, unix.Unmount(x.dataPath, 0)) })
						t.Cleanup(unmount)
					}
					return proof, nil
				})
				start := fresh(1)
				readErr := pass.recheckRecordedSet(ctx, start)
				cancel()
				unmount()
				closed()
				probe.RequireIdle(t)
				switch mode {
				case "interrupt-second":
					require.True(t, interrupted)
					require.ErrorIs(t, readErr, context.Canceled)
					require.Equal(t, 2, calls)
					for _, ordinal := range []int{1, 2} {
						_, err := s.RecordedRetainedImport(p.ctx, p.booking, ordinal)
						require.ErrorIs(t, err, shared.ErrTransferBusy)
					}
					require.NoError(t, s.ReconcileRetainedReader(p.ctx, p.booking, group))
					require.ErrorIs(t, owner.recheckRecordedSet(p.ctx, start), shared.ErrTransferConflict)
					require.ErrorIs(t, owner.recheckRecordedSet(p.ctx, fresh(2)), shared.ErrTransferConflict)
				case "parent-drift":
					require.ErrorIs(t, readErr, errImportSetup)
					require.Equal(t, 2, calls)
				case "complete":
					require.NoError(t, readErr)
					require.Equal(t, 2, calls)
				default:
					require.ErrorIs(t, readErr, shared.ErrTransferConflict)
					require.Equal(t, 1, calls)
				}
				require.ErrorIs(t, owner.recheckRecordedSet(p.ctx, start), shared.ErrTransferConflict)
				probe.RequireIdle(t)
				require.Equal(t, charged, b.pool.Stats())
			}
			// Validate both durable members and the exhausted prefix through
			// the reopened reservation, including the retired epoch gap.
			for _, want := range []migration.Transfer{p.scope, next} {
				member, err := s.RecordedRetainedImport(p.ctx, p.booking, want.Volume)
				require.NoError(t, err)
				got, err := s.CheckRecordedImport(p.ctx, member)
				require.NoError(t, err)
				require.Equal(t, want, got)
			}
			for _, index := range []int{1, 2, 3} {
				denied := next
				denied.Volume = index
				denied.Epoch++
				grant, err := b.verifier.VerifyImport(b.signed(t, migration.ImportPath, denied))
				require.NoError(t, err)
				_, err = s.InspectRetainedImport(p.booking, grant)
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

func checkSingleReaderReturn(t *testing.T, ctx context.Context, owner importPreparer, fresh func(int) plannedReader, probe transfertest.WorkerProbe) {
	t.Helper()
	// A successful storage return still needs the exact reply. Neither
	// a lost result nor one from a prior reader answers this request.
	var captured shared.RecordedComparison
	firstPass := owner
	firstPass.interceptMember(func(m memberRead) (shared.RecordedComparison, error) {
		prior := captured
		var err error
		captured, err = m.compare()
		require.NoError(t, err)
		require.NotZero(t, captured)
		return prior, nil
	})
	for range 2 {
		require.ErrorIs(t, firstPass.recheckRecordedStage(ctx, fresh(1)), shared.ErrTransferConflict)
		probe.RequireIdle(t)
	}
	// Check the owner while the pair is still pinned, even when
	// the reader and the outer adapter both return normally.
	lost := errors.New("storage changed after join")
	lastPass := owner
	var checked *os.File
	lastPass.interceptMember(func(m memberRead) (shared.RecordedComparison, error) {
		result, err := m.compare()
		require.NoError(t, err)
		checked = m.dir
		return result, nil
	})
	lastPass.importInspection.stillLocal = func(c context.Context) error {
		if checked != nil {
			if _, err := checked.Stat(); err == nil {
				return lost
			}
		}
		return owner.importInspection.stillLocal(c)
	}
	require.ErrorIs(t, lastPass.recheckRecordedStage(ctx, fresh(1)), lost)
	_, err := checked.Stat()
	require.ErrorIs(t, err, os.ErrClosed)
}
