//go:build integration && amd64

package shared

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

type journalWorker struct {
	local        migration.Peer
	group        worker.Domain
	device       worker.Device
	root, marker *os.File
	dev          uint64
	paths        volumetree.Bindings
}

func newJournalWorker(t *testing.T, local migration.Peer, dir, project string, release *os.File, pins worker.ReleasePins) journalWorker {
	t.Helper()
	require.NoError(t, os.Mkdir(dir, 0700))
	path := filepath.Join(dir, volumetree.ProjectMarker)
	require.NoError(t, os.WriteFile(path, []byte(project), 0600))
	root, err := os.Open(dir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close() })
	marker, err := os.Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = marker.Close() })
	var st unix.Stat_t
	require.NoError(t, unix.Fstat(int(root.Fd()), &st))
	device := worker.Device{Major: unix.Major(st.Dev), Minor: unix.Minor(st.Dev)}
	d, err := worker.Open(local, worker.Policy{
		Group: testutil.NewRsyncTestGroup(t, st.Dev), Device: device,
		MilliCPU: testutil.RsyncTestMilliCPU, MemoryBytes: testutil.RsyncTestMemoryBytes, Tasks: testutil.RsyncTestTasks,
		ReadBytesPerSecond: testutil.RsyncTestBytesPerSecond, WriteBytesPerSecond: testutil.RsyncTestBytesPerSecond,
		ReadIOPS: testutil.RsyncTestIOPS, WriteIOPS: testutil.RsyncTestIOPS,
	})
	require.NoError(t, err)
	d, err = d.BindRelease(release, pins)
	require.NoError(t, err)
	paths, err := volumetree.Parse([]string{"/data"})
	require.NoError(t, err)
	return journalWorker{local: local, group: d, device: device, root: root, marker: marker, dev: st.Dev, paths: paths}
}

type orderedStageChecks struct {
	checkedStageFixture
	beforeStart context.CancelFunc
	atReturn    func(context.Context) error
	blockCheck  func(context.Context) error
}

func (o *orderedStageChecks) CheckEmptyImport(ctx context.Context, pin StagePin) error {
	if o.deliveredChecks != 0 || ctx.Err() != nil {
		return ErrTransferConflict
	}
	if o.blockCheck != nil && o.emptyChecks == 1 {
		return o.blockCheck(ctx)
	}
	if o.beforeStart != nil && o.emptyChecks == 1 {
		o.beforeStart()
	}
	return o.checkedStageFixture.CheckEmptyImport(ctx, pin)
}

func (o *orderedStageChecks) CheckDeliveredImport(ctx context.Context, pin StagePin) error {
	if o.emptyChecks != 3 || ctx.Err() != nil {
		return ErrTransferConflict
	}
	if err := o.checkedStageFixture.CheckDeliveredImport(ctx, pin); err != nil {
		return err
	}
	if o.deliveredChecks == 4 && o.atReturn != nil {
		return o.atReturn(ctx)
	}
	return nil
}

func (w journalWorker) borrow(ctx context.Context, f func(workerGuard) error) error {
	return withinWorkerDomain(ctx, w.group, w.local, w.device, f)
}

// Two independent journals, signed TLS grants, separate XFS loop
// devices, private cgroups and the production loader. Only the storage
// owner's project and quota checks are replaced by counting fixtures.
func TestIntegration_WorkerJournalTransfer(t *testing.T) {
	from, to := testutil.SetupXFSLoopback(t), testutil.SetupXFSLoopback(t)
	release, loader := testutil.NewRsyncTestRelease(t)
	image := filepath.Join(release.Name(), "runtime")
	pins := worker.ReleasePins{
		LoaderSHA256:   loader,
		SenderSHA256:   testutil.RsyncRuntimeDigest(t, image, testutil.RsyncTestSender, ""),
		ReceiverSHA256: testutil.RsyncRuntimeDigest(t, image, testutil.RsyncTestReceiver, ""),
		ServiceUID:     64731, ServiceGID: 64731,
	}
	for _, after := range []string{"accepted", "storage-error", "other-opening", "missing", "caller-ended", "session-ended", "step-canceled", "step-blocked", "step-panic", "step-return-blocked"} {
		t.Run(after, func(t *testing.T) {
			checkJournalTransfer(t, release, pins, from, to, after)
		})
	}
}

func checkJournalTransfer(t *testing.T, release *os.File, pins worker.ReleasePins, from, to, after string) {
	t.Helper()
	p := newAdmissionPair(t)
	local := p.scope.Source.Intent
	a := newJournalWorker(t, local.Source, filepath.Join(from, after), "931", release, pins)
	b := newJournalWorker(t, local.Destination, filepath.Join(to, after), "127", release, pins)
	require.NotEqual(t, a.dev, b.dev)
	require.NoError(t, os.Mkdir(filepath.Join(a.root.Name(), "data"), 0750))
	require.NoError(t, os.WriteFile(filepath.Join(a.root.Name(), "data", "file"), []byte("retained bytes"), 0640))
	x, y := p.paired(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	require.NoError(t, a.borrow(ctx, func(left workerGuard) error {
		return b.borrow(ctx, func(right workerGuard) error {
			start, err := left.claimExport(x)
			require.NoError(t, err)
			pull, err := right.claimImport(y)
			require.NoError(t, err)
			check := p.unchanged(t)
			defer check()
			out, in := start.sendPermit(), pull.receivePermit()
			source := &checkedSourceFixture{during: func() error { return nil }}
			stage := &orderedStageChecks{}
			store := p.b.store
			r, err := in.Preparation().WithStage(ctx, store, p.scope, b.dev, func(g StageGuard) error {
				var err error
				stage.want, err = g.PinStage(store, p.scope, b.dev, b.root, b.marker, b.paths)
				return err
			})
			require.NoError(t, err)
			unexpected := func(StageReceiver) (ReceivedStage, error) {
				t.Fatal("unrelated receipt reached storage")
				return ReceivedStage{}, nil
			}
			// The same launch can issue an equal-valued copy, but it does
			// not own this exact setup. A wrong pin is also harmless.
			_, err = pull.receivePermit().WithReceiver(ctx, r, stage.want, stage, unexpected)
			require.ErrorIs(t, err, ErrTransferConflict)
			_, err = in.WithReceiver(ctx, r, StagePin{}, stage, unexpected)
			require.ErrorIs(t, err, ErrTransferConflict)
			require.Zero(t, stage.emptyChecks)

			for _, bad := range []struct {
				ctx     context.Context
				storage stageStorage
				action  func(StageReceiver) (ReceivedStage, error)
			}{
				{(*delayedStepCancellation)(nil), stage, unexpected},
				{ctx, (*orderedStageChecks)(nil), unexpected},
				{ctx, stage, nil},
			} {
				got, err := in.WithReceiver(bad.ctx, r, stage.want, bad.storage, bad.action)
				require.ErrorIs(t, err, ErrTransferConflict)
				require.Zero(t, got)
			}
			require.Zero(t, stage.emptyChecks)
			if after == "step-canceled" || after == "step-blocked" || after == "step-panic" {
				switch after {
				case "step-canceled":
					checkCanceledStep(t, ctx, in, r, stage)
				case "step-blocked":
					checkBlockedStep(t, ctx, in, r, stage)
				case "step-panic":
					refused := errors.New("step failed before launch")
					require.PanicsWithValue(t, refused, func() {
						_, _ = in.WithReceiver(ctx, r, stage.want, stage, func(StageReceiver) (ReceivedStage, error) { panic(refused) })
					})
					require.Equal(t, 1, stage.emptyChecks)
				}
				_, err := in.WithReceiver(ctx, r, stage.want, stage, unexpected)
				require.Error(t, err)
				s := p.a.stores.retentions
				require.NoError(t, start.exportPermit().WithSource(ctx, s, p.scope, a.dev, func(ExportGuard) error { return nil }))
				require.ErrorIs(t, out.WithSender(ctx, s, p.scope, a.dev, func(ExportGuard, SourceSender) (SentSource, error) {
					t.Fatal("inspection left the sending slot available")
					return SentSource{}, nil
				}), ErrTransferBusy)
				return nil
			}
			sendCtx, stopSend := context.WithCancel(ctx)
			defer stopSend()
			recvCtx, stopRecv := context.WithCancel(ctx)
			defer stopRecv()
			postcheck := errors.New("storage completion failed")
			var sentOK, receivedOK bool
			sentReady, receivedReady := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			go func() {
				s := p.a.stores.retentions
				done <- out.WithSender(sendCtx, s, p.scope, a.dev, func(g ExportGuard, v SourceSender) (SentSource, error) {
					pin, err := g.PinSource(s, p.scope, a.dev, a.root, a.marker, a.paths)
					if err != nil {
						return SentSource{}, err
					}
					source.want = pin
					if _, err := v.SendSource(SourcePin{}, source); !errors.Is(err, ErrTransferConflict) {
						return SentSource{}, errors.New("sender accepted a missing pin")
					}
					sent, err := v.SendSource(pin, source)
					if err != nil {
						return SentSource{}, err
					}
					if _, err := v.SendSource(pin, source); err == nil {
						return SentSource{}, errors.New("repeated send")
					}
					if err := errors.Join(a.root.Close(), a.marker.Close()); err != nil {
						return SentSource{}, err
					}
					sentOK = true
					switch after {
					case "storage-error":
						return sent, postcheck
					case "other-opening":
						sent.sentOpening = &sourceOpening{}
					case "missing":
						return SentSource{}, nil
					case "caller-ended":
						stopSend()
					case "session-ended":
						close(sentReady)
						select {
						case <-receivedReady:
						case <-ctx.Done():
							return SentSource{}, ctx.Err()
						}
						_ = x.exportAttemptReceipt.sending.channel.Close()
					}
					return sent, nil
				})
			}()
			var returnWoke bool
			result, recvErr := in.WithReceiver(recvCtx, r, stage.want, stage, func(v StageReceiver) (ReceivedStage, error) {
				bound, releaseStep := context.WithTimeout(recvCtx, 15*time.Second)
				defer releaseStep()
				if after == "step-return-blocked" {
					stage.atReturn = func(work context.Context) error {
						releaseStep()
						select {
						case <-work.Done():
							returnWoke = true
							return work.Err()
						case <-time.After(2 * time.Second):
							return errors.New("step cancellation did not reach return check")
						}
					}
				}
				got, err := v.ReceiveStage(bound)
				if err != nil {
					return ReceivedStage{}, err
				}
				if after == "accepted" {
					// Normal step cleanup must not revoke the receipt. Expiry
					// of its original shorter deadline still must, even when
					// the actual context timers have not fired.
					releaseStep()
					by, ok := bound.Deadline()
					require.True(t, ok)
					_, _, err := got.receivedDomain.CheckReturnedImportDomain()
					require.NoError(t, err)
					synctest.Test(t, func(t *testing.T) {
						time.Sleep(time.Until(by))
						require.NoError(t, recvCtx.Err())
						end, ok := recvCtx.Deadline()
						require.True(t, ok && time.Now().Before(end))
						_, _, err := got.receivedDomain.CheckReturnedImportDomain()
						require.Error(t, err)
					})
				}
				if _, err := v.ReceiveStage(bound); !errors.Is(err, ErrTransferBusy) {
					return ReceivedStage{}, errors.New("repeated receive")
				}
				if err := errors.Join(b.root.Close(), b.marker.Close()); err != nil {
					return ReceivedStage{}, err
				}
				receivedOK = true
				switch after {
				case "storage-error":
					return got, postcheck
				case "other-opening":
					got.receivedOpening = &receiveOpening{}
				case "missing":
					return ReceivedStage{}, nil
				case "caller-ended":
					stopRecv()
				case "session-ended":
					close(receivedReady)
					select {
					case <-sentReady:
					case <-ctx.Done():
						return ReceivedStage{}, ctx.Err()
					}
					_ = y.importAttemptReceipt.pulling.channel.Close()
				}
				return got, nil
			})
			sendErr := <-done
			if after == "step-return-blocked" {
				require.NoError(t, sendErr)
				require.True(t, sentOK && returnWoke && !receivedOK)
				require.Equal(t, 4, stage.deliveredChecks)
				require.Error(t, recvErr)
				require.Zero(t, result)
				require.NoError(t, recvCtx.Err())
				_, err = in.WithReceiver(ctx, r, stage.want, stage, unexpected)
				require.Error(t, err)
				return nil
			}
			require.True(t, sentOK && receivedOK, "send %v, receive %v", sendErr, recvErr)
			require.Error(t, out.WithSender(ctx, p.a.stores.retentions, p.scope, a.dev, func(ExportGuard, SourceSender) (SentSource, error) {
				t.Fatal("retired source opened twice")
				return SentSource{}, nil
			}))
			_, err = in.WithReceiver(ctx, r, stage.want, stage, unexpected)
			require.Error(t, err)
			require.Error(t, start.exportPermit().WithSource(ctx, p.a.stores.retentions, p.scope, a.dev, func(ExportGuard) error {
				t.Fatal("sender left inspection available")
				return nil
			}))
			require.Equal(t, 4, source.calls)
			require.Equal(t, 3, stage.emptyChecks)
			require.Equal(t, 4, stage.deliveredChecks)
			if after != "accepted" {
				require.Error(t, sendErr)
				require.Error(t, recvErr)
				require.Zero(t, result)
				if after == "storage-error" {
					require.ErrorIs(t, sendErr, postcheck)
					require.ErrorIs(t, recvErr, postcheck)
				}
				return nil
			}
			require.NoError(t, sendErr)
			require.NoError(t, recvErr)
			facts, err := result.localComparison.Facts(p.scope)
			require.NoError(t, err)
			require.Equal(t, b.dev, facts.Device)
			require.NotZero(t, facts.TreeSHA256)
			return nil
		})
	}))
	if after == "step-canceled" || after == "step-blocked" || after == "step-panic" {
		entries, err := os.ReadDir(b.root.Name())
		require.NoError(t, err)
		require.Len(t, entries, 1)
		require.Equal(t, volumetree.ProjectMarker, entries[0].Name())
		return
	}
	body, err := os.ReadFile(filepath.Join(b.root.Name(), "data", "file"))
	require.NoError(t, err)
	require.Equal(t, "retained bytes", string(body))
	marker, err := os.ReadFile(b.marker.Name())
	require.NoError(t, err)
	require.Equal(t, "127", string(marker))
}

// Delay the registered cancellation hook until the receiver has
// returned. The synchronous check at the end of the storage wait must
// prevent creation even when the derived context still looks live.
type delayedStepCancellation struct {
	context.Context
	release <-chan struct{}
}

func (*delayedStepCancellation) Value(any) any { return nil }

func (d *delayedStepCancellation) AfterFunc(fn func()) func() bool {
	return context.AfterFunc(d.Context, func() {
		<-d.release
		fn()
	})
}

func checkCanceledStep(t *testing.T, ctx context.Context, in ReceivePermit, r StageReceipt, stage *orderedStageChecks) {
	t.Helper()
	resume := make(chan struct{})
	defer close(resume)
	step, stop := context.WithCancel(ctx)
	defer stop()
	stage.beforeStart = stop
	got, err := in.WithReceiver(ctx, r, stage.want, stage, func(v StageReceiver) (ReceivedStage, error) {
		return v.ReceiveStage(&delayedStepCancellation{Context: step, release: resume})
	})
	require.Error(t, err)
	require.Zero(t, got)
	require.ErrorIs(t, step.Err(), context.Canceled)
	require.NoError(t, ctx.Err())
	require.Equal(t, 2, stage.emptyChecks)
	require.Zero(t, stage.deliveredChecks)
}

// A storage inspection may block on its context. Its worker must use
// the earlier deadline and stop on cancellation without ending the
// original session. No sender is needed to reach the pre-start check.
func checkBlockedStep(t *testing.T, ctx context.Context, in ReceivePermit, r StageReceipt, stage *orderedStageChecks) {
	t.Helper()
	step, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	var observed time.Time
	var woke bool
	stage.blockCheck = func(work context.Context) error {
		observed, _ = work.Deadline()
		stop()
		select {
		case <-work.Done():
			woke = true
			return work.Err()
		case <-time.After(2 * time.Second):
			return errors.New("storage did not receive step cancellation")
		}
	}
	got, err := in.WithReceiver(ctx, r, stage.want, stage, func(v StageReceiver) (ReceivedStage, error) {
		return v.ReceiveStage(step)
	})
	require.Error(t, err)
	require.Zero(t, got)
	require.NoError(t, ctx.Err())
	require.ErrorIs(t, step.Err(), context.Canceled)
	require.True(t, woke, "storage outlived its step")
	by, ok := step.Deadline()
	require.True(t, ok)
	require.Equal(t, by, observed)
	require.Zero(t, stage.deliveredChecks)
}
