//go:build integration && amd64

package shared

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/backend/shared/transfertest"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

type journalWorker struct {
	probe        transfertest.WorkerProbe
	local        migration.Peer
	group        worker.Domain
	device       worker.Device
	root, marker *os.File
	dev          uint64
	paths        volumetree.Bindings
}

func newJournalWorker(t *testing.T, local migration.Peer, dir, project string, release transfertest.Runtime) journalWorker {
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
	d, device, probe := release.MonitoredWorker(t, local, st.Dev)
	paths, err := volumetree.Parse([]string{"/data"})
	require.NoError(t, err)
	return journalWorker{probe: probe, local: local, group: d, device: device, root: root, marker: marker, dev: st.Dev, paths: paths}
}

type orderedStageChecks struct {
	checkedStageFixture
	beforeStart    context.CancelFunc
	stepDeadline   time.Time
	stopAttachment context.CancelFunc
	atReturn       func(context.Context) error
	blockCheck     func(context.Context) error
}

func (o *orderedStageChecks) CheckEmptyImport(ctx context.Context, pin StagePin) error {
	if o.deliveredChecks != 0 || ctx.Err() != nil || (o.emptyChecks > 0 && !o.inStep(ctx)) {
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

func (o *orderedStageChecks) inStep(ctx context.Context) bool {
	by, ok := ctx.Deadline()
	return ok && by.Equal(o.stepDeadline)
}

func (o *orderedStageChecks) CheckDeliveredImport(ctx context.Context, pin StagePin) error {
	if o.emptyChecks != 3 || ctx.Err() != nil || !o.inStep(ctx) {
		return ErrTransferConflict
	}
	if err := o.checkedStageFixture.CheckDeliveredImport(ctx, pin); err != nil {
		return err
	}
	if o.deliveredChecks == 4 && o.stopAttachment != nil {
		o.stopAttachment()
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
	release := transfertest.Release(t)
	for _, after := range []string{
		"accepted", "grant-expired", "attachment-ended", "source-interrupted", "storage-error", "other-opening",
		"missing", "caller-ended", "session-ended", "step-canceled", "step-blocked", "step-panic", "step-skipped",
		"step-prebirth-active", "step-return-blocked", "step-return-active", "sender-return-active",
		"postcheck-expired", "confirmation-expired", "borrow-step-deadline",
		"sync-omitted", "sync-rebuilt", "sync-failed", "sync-canceled", "sync-mismatch", "sync-attachment", "sync-work", "sync-confirmation",
		"sync-closing", "sync-panic", "sync-session", "sync-join", "sync-inflight", "retained-deadline",
		"first-source-wait", "last-source-wait",
	} {
		t.Run(after, func(t *testing.T) {
			if after == "grant-expired" || after == "borrow-step-deadline" {
				synctest.Test(t, func(t *testing.T) {
					checkJournalTransfer(t, release, from, to, after)
				})
				return
			}
			checkJournalTransfer(t, release, from, to, after)
		})
	}
}

func checkJournalTransfer(t *testing.T, release transfertest.Runtime, from, to, after string) {
	t.Helper()
	p := newAdmissionPair(t)
	local := p.scope.Source.Intent
	a := newJournalWorker(t, local.Source, filepath.Join(from, after), "931", release)
	b := newJournalWorker(t, local.Destination, filepath.Join(to, after), "127", release)
	require.NotEqual(t, a.dev, b.dev)
	require.NoError(t, os.Mkdir(filepath.Join(a.root.Name(), "data"), 0750))
	require.NoError(t, os.WriteFile(filepath.Join(a.root.Name(), "data", "file"), []byte("retained bytes"), 0640))
	var x PairedExport
	var y PairedImport
	var grant migration.ExportGrant
	if after == "grant-expired" {
		req, body := p.signer().signed(t, p.scope, migration.ExportPath)
		stamp := time.Now().Add(-4*time.Minute - 50*time.Second)
		req.Header.Set(hmacauth.SignatureHeader, hmacauth.SignWithTime(migrationSecret, req.Method, req.URL.RequestURI(), body, stamp))
		var err error
		grant, err = p.a.verifier.VerifyExport(req, body)
		require.NoError(t, err)
		send, receive := p.peers.Connect(t, t.Context(), grant, p.b.receive(t, p.scope))
		left, right := p.admit(t, send, receive)
		x, y = pairAdmitted(t, left, right)
	} else {
		x, y = p.paired(t)
	}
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
				stage.want, err = g.PinStage(store, p.scope, b.dev, b.root, b.marker, StageLayout{Bindings: b.paths, Durable: 1, ProjectID: 127})
				return err
			})
			require.NoError(t, err)
			unexpected := func(StageReceiver) (SyncedStage, error) {
				t.Fatal("unrelated receipt reached storage")
				return SyncedStage{}, nil
			}
			// The same launch can issue an equal-valued copy, but it does
			// not own this exact setup. A wrong pin is also harmless.
			_, err = pull.receivePermit().WithReceiver(ctx, r, stage.want, stage, unexpected)
			require.ErrorIs(t, err, ErrTransferConflict)
			_, err = in.WithReceiver(ctx, r, StagePin{}, stage, unexpected)
			require.ErrorIs(t, err, ErrTransferConflict)
			require.Zero(t, stage.emptyChecks)

			if after == "first-source-wait" || after == "last-source-wait" {
				checkExportJournalCancellation(t, ctx, out, p.a.stores.retentions, p.scope, a, after == "last-source-wait")
				return nil
			}
			if after == "source-interrupted" {
				s := p.a.stores.retentions
				watch := &interruptedSource{closeSession: x.exportAttemptReceipt.sending.channel.Close}
				pub, err := out.WithSender(ctx, s, p.scope, a.dev, func(g ExportGuard, v SourceSender) (SentSource, error) {
					pin, err := g.PinSource(s, p.scope, a.dev, a.root, a.marker, a.paths)
					if err != nil {
						return SentSource{}, err
					}
					return v.SendSource(pin, watch)
				})
				require.Error(t, err)
				require.NoError(t, ctx.Err())
				require.Zero(t, pub)
				require.Equal(t, 2, watch.visits)
				require.True(t, watch.interrupted)
				return nil
			}
			for _, bad := range []struct {
				ctx     context.Context
				storage stageStorage
				action  func(StageReceiver) (SyncedStage, error)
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
			if after == "step-canceled" || after == "step-blocked" || after == "step-panic" || after == "step-skipped" || after == "step-prebirth-active" {
				switch after {
				case "step-canceled":
					checkCanceledStep(t, ctx, in, r, stage)
				case "step-blocked":
					checkBlockedStep(t, ctx, in, r, stage)
				case "step-prebirth-active":
					checkPrebirthActiveReceive(t, ctx, in, r, stage)
				case "step-panic", "step-skipped":
					var escaped StageReceiver
					refused := errors.New("step failed before launch")
					skip := func(v StageReceiver) (SyncedStage, error) {
						escaped = v
						if after == "step-panic" {
							panic(refused)
						}
						return SyncedStage{}, nil
					}
					if after == "step-panic" {
						require.PanicsWithValue(t, refused, func() {
							_, _ = in.WithReceiver(ctx, r, stage.want, stage, skip)
						})
					} else {
						got, err := in.WithReceiver(ctx, r, stage.want, stage, skip)
						require.ErrorIs(t, err, ErrTransferConflict)
						require.Zero(t, got)
					}
					require.NotNil(t, escaped.receivingOpening)
					require.True(t, escaped.receivingOpening.receiveRetiring, "unused receiver escaped storage")
					stale, err := escaped.ReceiveStage(ctx)
					require.ErrorIs(t, err, ErrTransferBusy)
					require.Zero(t, stale)
					require.Equal(t, 1, stage.emptyChecks)
				}
				_, err := in.WithReceiver(ctx, r, stage.want, stage, unexpected)
				require.Error(t, err)
				s := p.a.stores.retentions
				require.NoError(t, start.exportPermit().WithSource(ctx, s, p.scope, a.dev, func(ExportGuard) error { return nil }))
				again, err := out.WithSender(ctx, s, p.scope, a.dev, func(ExportGuard, SourceSender) (SentSource, error) {
					t.Fatal("inspection left the sending slot available")
					return SentSource{}, nil
				})
				require.ErrorIs(t, err, ErrTransferBusy)
				require.Zero(t, again)
				return nil
			}
			sendCtx, stopSend := context.WithCancel(ctx)
			defer stopSend()
			recvCtx, stopRecv := context.WithCancel(ctx)
			defer stopRecv()
			if after == "step-return-active" {
				checkActiveReturnReceive(t, sendCtx, recvCtx, p.a.stores.retentions, p.scope, a, out, in, r, stage)
				return nil
			}
			if after == "sender-return-active" {
				checkActiveReturnSend(t, sendCtx, recvCtx, p.a.stores.retentions, p.scope, a, out, in, r, stage)
				return nil
			}
			postcheck := errors.New("storage completion failed")
			var sentOK, receivedOK bool
			var published PublishedSource
			var original ExportGuard
			var completed SentSource
			var revoked error
			sentReady, receivedReady := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			go func() {
				s := p.a.stores.retentions
				var err error
				published, err = out.WithSender(sendCtx, s, p.scope, a.dev, func(g ExportGuard, v SourceSender) (SentSource, error) {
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
					original, completed = g, sent
					if after == "grant-expired" {
						// Completion remains valid in the original session after
						// the start grant can no longer authorize new work.
						if _, err := s.migrationAuthority.Export(grant); err != nil {
							return SentSource{}, err
						}
						time.Sleep(11 * time.Second)
						if _, err := s.migrationAuthority.Export(grant); err == nil {
							return SentSource{}, errors.New("start grant did not expire")
						}
					}
					// The command has consumed the unused loan. Only the original
					// receipt and opening can attest its return inside storage.
					if err := g.CheckSentSource(sent); err != nil {
						return SentSource{}, err
					}
					if err := g.CheckSentSource(SentSource{}); !errors.Is(err, ErrTransferConflict) {
						return SentSource{}, errors.New("accepted missing sender receipt")
					}
					if err := (ExportGuard{}).CheckSentSource(sent); !errors.Is(err, ErrTransferConflict) {
						return SentSource{}, errors.New("accepted sender receipt without its guard")
					}
					if err := g.Check(s, p.scope, a.dev); !errors.Is(err, ErrTransferBusy) {
						return SentSource{}, errors.New("spent borrow passed the unused inspection check")
					}
					if _, err := v.SendSource(pin, source); err == nil {
						return SentSource{}, errors.New("repeated send")
					}
					if err := errors.Join(a.root.Close(), a.marker.Close()); err != nil {
						return SentSource{}, err
					}
					sentOK = true
					if after == "sync-session" {
						close(sentReady)
					}
					if after == "storage-error" || after == "retained-deadline" || strings.HasPrefix(after, "sync-") {
						return sent, postcheck
					}
					switch after {
					case "other-opening":
						sent.sentOpening = &sourceOpening{}
					case "missing":
						return SentSource{}, nil
					case "caller-ended":
						stopSend()
						revoked = g.CheckSentSource(sent)
					case "session-ended":
						close(sentReady)
						select {
						case <-receivedReady:
						case <-ctx.Done():
							return SentSource{}, ctx.Err()
						}
						_ = x.exportAttemptReceipt.sending.channel.Close()
						revoked = g.CheckSentSource(sent)
					}
					return sent, nil
				})
				done <- err
			}()
			var returnWoke, expiredDuringRetirement bool
			var escaped ReceivedStage
			var checkJoin func()
			unexpectedSync := func(StageSync) error { t.Fatal("unexpected repeated sync"); return nil }
			result, recvErr := in.WithReceiver(recvCtx, r, stage.want, stage, func(v StageReceiver) (SyncedStage, error) {
				if after == "attachment-ended" {
					// End just the original attachment on the final storage
					// observation. The session and worker remain alive.
					var caller context.Context
					caller, stage.stopAttachment = context.WithCancel(recvCtx)
					defer stage.stopAttachment()
					v.receivingOpening.receiverOwner.attachmentCaller = caller
				}
				end, ok := recvCtx.Deadline()
				require.True(t, ok)
				// Always end strictly before the outer context, including
				// on slow hosts where preparing storage consumed part of it.
				by := end.Add(-time.Until(end) / 3)
				bound, releaseStep := context.WithDeadline(recvCtx, by)
				stage.stepDeadline = by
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
					return SyncedStage{}, err
				}
				limit, limited := got.receivedWork.Deadline()
				require.True(t, limited && limit.Equal(by))
				if _, err := v.ReceiveStage(bound); !errors.Is(err, ErrTransferBusy) {
					return SyncedStage{}, errors.New("repeated receive")
				}
				escaped = got
				var synced SyncedStage
				switch after {
				case "sync-session":
					// The worker borrow uses an independent live context. The
					// original reader window must still observe session closure.
					select {
					case <-sentReady:
					case <-ctx.Done():
						return SyncedStage{}, ctx.Err()
					}
					refusedSync(t, got, stage.want, func(s StageSync) error {
						require.NoError(t, s.CheckStageSync(stage.want))
						_ = y.importAttemptReceipt.pulling.channel.Close()
						require.NoError(t, got.receivedWork.Err())
						require.ErrorIs(t, s.CheckStageSync(stage.want), ErrTransferBusy)
						return nil // Suppress the error. The loan must stay poisoned.
					}, ErrTransferConflict)
					refusedSync(t, got, stage.want, unexpectedSync, ErrTransferBusy)
				case "sync-inflight":
					checkClosingSync(t, got, stage.want)
				case "sync-join":
					checkJoin = startOverlappingSync(t, got, stage.want)
				case "sync-omitted":
				case "sync-closing", "sync-panic":
					checkInterruptedSync(t, got, stage.want, after)
				default:
					other := StagePin{pinnedSetup: &setupBinding{setupOrigin: stage.want.pinnedSetup.setupOrigin}}
					refusedSync(t, got, other, unexpectedSync, ErrTransferConflict)
					var saved StageSync
					// As in the attachment-ended test, make cancellation
					// observable to the owner before derived work sees it.
					var endAttachment context.CancelFunc
					if after == "sync-attachment" {
						var caller context.Context
						caller, endAttachment = context.WithCancel(recvCtx)
						defer endAttachment()
						got.receivedOpening.receiverOwner.attachmentCaller = caller
					}
					if after == "sync-work" {
						got.receivedWork = pastClaimDeadline{got.receivedWork}
					}
					if after == "sync-confirmation" {
						got.receivedWork = &expireOnConfirmation{Context: got.receivedWork}
					}
					var syncErr error
					synced, syncErr = got.WithStageSync(stage.want, func(s StageSync) error {
						saved = s
						require.NoError(t, s.CheckStageSync(stage.want))
						refusedSync(t, escaped, stage.want, unexpectedSync, ErrTransferBusy)
						switch after {
						case "sync-failed":
							return postcheck
						case "sync-attachment":
							endAttachment()
							require.NoError(t, got.receivedWork.Err())
							require.ErrorIs(t, s.CheckStageSync(stage.want), context.Canceled)
						case "sync-canceled":
							releaseStep()
						case "sync-mismatch":
							require.ErrorIs(t, s.CheckStageSync(other), ErrTransferConflict)
							require.ErrorIs(t, s.CheckStageSync(stage.want), ErrTransferConflict)
						}
						return nil
					})
					switch after {
					case "sync-attachment":
						require.ErrorIs(t, syncErr, ErrTransferConflict)
					case "sync-work", "sync-confirmation":
						require.ErrorIs(t, syncErr, context.DeadlineExceeded)
						require.Zero(t, saved)
					case "sync-failed":
						require.ErrorIs(t, syncErr, postcheck)
					case "sync-canceled":
						require.ErrorIs(t, syncErr, context.Canceled)
					case "sync-mismatch":
						require.ErrorIs(t, syncErr, ErrTransferConflict)
					default:
						require.NoError(t, syncErr)
					}
					if syncErr != nil {
						require.Zero(t, synced)
					}
					// Suppressing syncErr must still lose the comparison.
					require.ErrorIs(t, saved.CheckStageSync(stage.want), ErrTransferConflict)
					refusedSync(t, escaped, stage.want, unexpectedSync, ErrTransferBusy)
				}
				if after == "accepted" {
					// Normal step cleanup must not revoke the receipt. Expiry
					// of its original shorter deadline still must, even when
					// the actual context timers have not fired.
					releaseStep()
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
				if err := errors.Join(b.root.Close(), b.marker.Close()); err != nil {
					return SyncedStage{}, err
				}
				receivedOK = true
				switch after {
				case "storage-error":
					return synced, postcheck
				case "borrow-step-deadline":
					// Normal step cleanup runs on callback return. Wait out the
					// retained deadline only after the journal has accepted
					// that receipt, inside retirement of the original borrow.
					opening := got.receivedOpening
					stop := opening.stopReceive
					opening.stopReceive = func() {
						stop()
						require.ErrorIs(t, bound.Err(), context.Canceled)
						require.True(t, time.Now().Before(by))
						// Advance the test clock without shortening the budget
						// for the real worker and XFS operations.
						time.Sleep(time.Until(by))
						require.False(t, time.Now().Before(by))
						require.NoError(t, recvCtx.Err())
						expiredDuringRetirement = true
					}
				case "postcheck-expired":
					synced.syncResult.receivedWork = pastClaimDeadline{synced.syncResult.receivedWork}
				case "confirmation-expired":
					synced.syncResult.receivedWork = &expireOnConfirmation{Context: synced.syncResult.receivedWork}
				case "other-opening":
					synced.syncResult.receivedOpening = &receiveOpening{}
				case "retained-deadline":
					// Isolate the deadline carried by this issuance. The
					// underlying worker and outer caller are still live.
					synced.syncResult.receivedUntil = time.Now().Add(-time.Second)
				case "sync-rebuilt":
					other := *synced.syncResult
					synced.syncResult = &other
				case "sync-omitted":
					// Even a forged token around the real comparison
					// cannot substitute for issuance by the window.
					synced = SyncedStage{syncResult: &got}
				case "missing":
					return SyncedStage{}, nil
				case "caller-ended":
					stopRecv()
				case "session-ended":
					close(receivedReady)
					select {
					case <-sentReady:
					case <-ctx.Done():
						return SyncedStage{}, ctx.Err()
					}
					_ = y.importAttemptReceipt.pulling.channel.Close()
				}
				return synced, nil
			})
			if after == "sync-join" {
				require.NotNil(t, checkJoin)
				checkJoin()
			}
			refusedSync(t, escaped, stage.want, unexpectedSync, ErrTransferConflict)
			sendErr := <-done
			if after == "attachment-ended" {
				require.NoError(t, sendErr)
				require.True(t, sentOK)
				require.False(t, receivedOK)
				require.NoError(t, recvCtx.Err())
				require.Equal(t, 4, stage.deliveredChecks)
				require.ErrorIs(t, recvErr, context.Canceled)
				require.Zero(t, result)
				return nil
			}
			if after == "postcheck-expired" || after == "confirmation-expired" || after == "borrow-step-deadline" {
				require.Equal(t, after == "borrow-step-deadline", expiredDuringRetirement)
				require.NoError(t, sendErr)
				require.True(t, sentOK && receivedOK)
				require.NoError(t, recvCtx.Err())
				require.ErrorIs(t, recvErr, context.DeadlineExceeded)
				require.Zero(t, result)
				_, err = right.checkWorker(local.Destination)
				require.NoError(t, err)
				again, err := in.WithReceiver(ctx, r, stage.want, stage, unexpected)
				require.ErrorIs(t, err, ErrTransferBusy)
				require.Zero(t, again)
				require.Equal(t, 3, stage.emptyChecks)
				require.Equal(t, 4, stage.deliveredChecks)
				return nil
			}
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
			if after == "caller-ended" || after == "session-ended" {
				require.Error(t, revoked, "accepted the publication after revocation")
			}
			// Even a matching guard and receipt must stop working with
			// the borrowed worker. Neither session has been replaced.
			require.Error(t, original.CheckSentSource(completed))
			again, err := out.WithSender(ctx, p.a.stores.retentions, p.scope, a.dev, func(ExportGuard, SourceSender) (SentSource, error) {
				t.Fatal("retired source opened twice")
				return SentSource{}, nil
			})
			require.Error(t, err)
			require.Zero(t, again)
			_, err = in.WithReceiver(ctx, r, stage.want, stage, unexpected)
			require.Error(t, err)
			require.Error(t, start.exportPermit().WithSource(ctx, p.a.stores.retentions, p.scope, a.dev, func(ExportGuard) error {
				t.Fatal("sender left inspection available")
				return nil
			}))
			require.Equal(t, 4, source.calls)
			require.Equal(t, 3, stage.emptyChecks)
			require.Equal(t, 4, stage.deliveredChecks)
			if after != "accepted" && after != "grant-expired" {
				require.Error(t, sendErr)
				require.Zero(t, published)
				require.Error(t, recvErr)
				require.Zero(t, result)
				if strings.HasPrefix(after, "sync-") {
					require.ErrorIs(t, recvErr, ErrTransferConflict)
				}
				if after == "retained-deadline" {
					require.NoError(t, recvCtx.Err())
					require.ErrorIs(t, recvErr, context.DeadlineExceeded)
				}
				if after == "storage-error" {
					require.ErrorIs(t, sendErr, postcheck)
					require.ErrorIs(t, recvErr, postcheck)
				}
				return nil
			}
			require.NoError(t, sendErr)
			require.NoError(t, recvErr)
			require.Same(t, out.sourcePermit.claimedExport, published.publishedFor)
			require.Same(t, in.setupPermit.claimedImport, result.comparedSetup.completedSetup)
			require.Equal(t, stage.stepDeadline, result.comparedUntil)
			facts, err := result.localComparison.Facts(p.scope)
			require.NoError(t, err)
			require.Equal(t, b.dev, facts.Device)
			require.NotZero(t, facts.TreeSHA256)
			return nil
		})
	}))
	switch after {
	case "first-source-wait", "last-source-wait", "source-interrupted",
		"step-canceled", "step-blocked", "step-panic", "step-skipped", "step-prebirth-active":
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

// The first check attaches the source. Close the session during the
// second check, on the process-creating thread while the caller is live.
type interruptedSource struct {
	closeSession func() error
	visits       int
	interrupted  bool
}

func (s *interruptedSource) CheckRetainedExport(ctx context.Context, _ SourcePin) error {
	s.visits++
	if s.visits == 1 {
		return nil
	}
	if err := s.closeSession(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		s.interrupted = true
		return ctx.Err()
	case <-time.After(5 * time.Second):
		return ErrTransferConflict
	}
}

// Keep Err live and expire the deadline only on the second check,
// after the worker and journal have returned.
type expireOnConfirmation struct {
	context.Context
	checked bool
}

func (e *expireOnConfirmation) Deadline() (time.Time, bool) {
	if e.checked {
		return time.Unix(1, 0), true
	}
	e.checked = true
	return e.Context.Deadline()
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
	stage.stepDeadline, _ = step.Deadline()
	got, err := in.WithReceiver(ctx, r, stage.want, stage, func(v StageReceiver) (SyncedStage, error) {
		_, err := v.ReceiveStage(&delayedStepCancellation{Context: step, release: resume})
		require.Error(t, err)
		return SyncedStage{}, err
	})
	require.Error(t, err)
	require.Zero(t, got)
	require.ErrorIs(t, step.Err(), context.Canceled)
	require.NoError(t, ctx.Err())
	require.Equal(t, 2, stage.emptyChecks)
	require.Zero(t, stage.deliveredChecks)
}

// The step is local to a single synchronous comparison. Pause the
// window closer between publishing revocation and notifying the work
// context. Both the journal and the original contexts still match.
type closingSyncStep struct {
	context.Context
	observe func()
}

func (c *closingSyncStep) Deadline() (time.Time, bool) {
	if c.observe != nil {
		c.observe()
	}
	return c.Context.Deadline()
}

func checkClosingSync(t *testing.T, r ReceivedStage, pin StagePin) {
	t.Helper()
	step := &closingSyncStep{Context: r.receivedStep}
	r.receivedStep = step
	w := &r.receivedOpening.syncWindow
	stopping, release := make(chan struct{}), make(chan struct{})
	closed := make(chan *ReceivedStage, 1)
	var saved StageSync
	refusedSync(t, r, pin, func(s StageSync) error {
		saved = s
		defer close(release)
		calls := 0
		step.observe = func() {
			calls++
			if calls != 2 {
				return
			}
			// checkSyncOwner has returned from confirmReader. Hold the
			// stop notification back until the nested check returns.
			go func() {
				closed <- w.closeSyncWindow(func() {
					close(stopping)
					<-release
					r.receivedOpening.stopReceive()
				})
			}()
			select {
			case <-stopping:
			case <-time.After(5 * time.Second):
				t.Fatal("window did not start closing")
			}
		}
		err := s.CheckStageSync(pin)
		require.Equal(t, 2, calls)
		require.True(t, w.windowClosing.Load())
		require.NoError(t, r.receivedWork.Err())
		require.ErrorIs(t, err, ErrTransferConflict)
		return nil
	}, ErrTransferConflict)
	select {
	case issued := <-closed:
		require.Nil(t, issued)
	case <-time.After(5 * time.Second):
		t.Fatal("sync window did not join the check")
	}
	require.ErrorIs(t, saved.CheckStageSync(pin), ErrTransferConflict)
}

// Return from the actual receiver callback with an outstanding action.
// WithReceiver must cancel and join the action itself. The test never
// calls closeSyncWindow and never lends storage to this goroutine.
func startOverlappingSync(t *testing.T, r ReceivedStage, pin StagePin) func() {
	t.Helper()
	entered, left := make(chan struct{}), make(chan struct{})
	returned := make(chan struct{})
	type result struct {
		stage SyncedStage
		err   error
	}
	done := make(chan result, 1)
	go func() {
		var checkErr error
		got, err := r.WithStageSync(pin, func(s StageSync) error {
			defer close(left)
			close(entered)
			select {
			case <-r.receivedOpening.receiveContext.Done():
				checkErr = s.CheckStageSync(pin)
				select {
				case <-returned:
					return errors.New("WithReceiver returned during sync")
				case <-time.After(25 * time.Millisecond):
					return checkErr
				}
			case <-time.After(5 * time.Second):
				return errors.New("receiver did not stop outstanding sync")
			}
		})
		if !errors.Is(checkErr, ErrTransferConflict) {
			err = errors.New("closing window admitted a sync check")
		}
		done <- result{got, err}
	}()
	select {
	case <-entered:
	case got := <-done:
		t.Fatalf("sync refused before action: %v", got.err)
	case <-time.After(5 * time.Second):
		t.Fatal("sync did not start")
	}
	return func() {
		t.Helper()
		close(returned)
		select {
		case <-left:
		default:
			t.Fatal("WithReceiver returned before the sync action finished")
		}
		select {
		case got := <-done:
			require.ErrorIs(t, got.err, ErrTransferConflict)
			require.Zero(t, got.stage)
		case <-time.After(5 * time.Second):
			t.Fatal("sync did not return")
		}
	}
}

// Exercise a real compared reader so the action begins with a live
// journal, domain and mutation deadline. Suppress the interruption at
// the adapter boundary. The receiver must still refuse the comparison.
func checkInterruptedSync(t *testing.T, r ReceivedStage, pin StagePin, after string) {
	t.Helper()
	w := &r.receivedOpening.syncWindow
	var saved StageSync
	retry := func(StageSync) error { t.Fatal("interrupted sync retried"); return nil }
	switch after {
	case "sync-closing":
		closed := make(chan *ReceivedStage, 1)
		refusedSync(t, r, pin, func(s StageSync) error {
			saved = s
			require.NoError(t, s.CheckStageSync(pin))
			go func() { closed <- w.closeSyncWindow(r.receivedOpening.stopReceive) }()
			require.Eventually(t, w.windowClosing.Load, 3*time.Second, time.Millisecond)
			require.Empty(t, closed)
			require.Eventually(t, func() bool { return r.receivedWork.Err() != nil }, 3*time.Second, time.Millisecond)
			require.ErrorIs(t, s.CheckStageSync(pin), ErrTransferConflict)
			return nil
		}, ErrTransferConflict)
		require.Nil(t, <-closed)
		refusedSync(t, r, pin, retry, ErrTransferConflict)
	case "sync-panic":
		require.PanicsWithValue(t, "storage panic", func() {
			_, _ = r.WithStageSync(pin, func(s StageSync) error {
				saved = s
				panic("storage panic")
			})
		})
		require.ErrorIs(t, saved.CheckStageSync(pin), ErrTransferConflict)
		refusedSync(t, r, pin, retry, ErrTransferBusy)
		require.Nil(t, w.closeSyncWindow(r.receivedOpening.stopReceive))
	}
	require.NotZero(t, saved)
	require.ErrorIs(t, saved.CheckStageSync(pin), ErrTransferConflict)
}

// A storage inspection may block on its context. Its worker must use
// the earlier deadline and stop on cancellation without ending the
// original session. No sender is needed to reach the pre-start check.
func checkBlockedStep(t *testing.T, ctx context.Context, in ReceivePermit, r StageReceipt, stage *orderedStageChecks) {
	t.Helper()
	step, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	stage.stepDeadline, _ = step.Deadline()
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
	got, err := in.WithReceiver(ctx, r, stage.want, stage, func(v StageReceiver) (SyncedStage, error) {
		_, err := v.ReceiveStage(step)
		// A zero sync result would independently reject a successful call.
		require.Error(t, err)
		return SyncedStage{}, err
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

// Storage can return after ReceiveStage claims the opening but before
// worker birth begins. WithReceiver must cancel the active receive and
// wait for it to unwind before releasing the worker borrow.
func checkPrebirthActiveReceive(t *testing.T, ctx context.Context, in ReceivePermit, r StageReceipt, stage *orderedStageChecks) {
	t.Helper()
	step, stopStep := context.WithTimeout(ctx, 10*time.Second)
	defer stopStep()
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	blockedStep := &blockingDeadlineContext{Context: step, entered: entered, release: release}
	callbackErr := errors.New("storage returned before birth")
	openingCtxCh := make(chan context.Context, 1)
	recvCallDone := make(chan error, 1)
	type receiverOutcome struct {
		got ComparedStage
		err error
	}
	withDone := make(chan receiverOutcome, 1)
	go func() {
		got, err := in.WithReceiver(ctx, r, stage.want, stage, func(v StageReceiver) (SyncedStage, error) {
			openingCtxCh <- v.receivingOpening.receiveContext
			go func() {
				_, err := v.ReceiveStage(blockedStep)
				recvCallDone <- err
			}()
			select {
			case <-entered:
				return SyncedStage{}, callbackErr
			case <-ctx.Done():
				return SyncedStage{}, ctx.Err()
			}
		})
		withDone <- receiverOutcome{got: got, err: err}
	}()
	var openingCtx context.Context
	select {
	case openingCtx = <-openingCtxCh:
	case <-time.After(5 * time.Second):
		t.Fatal("WithReceiver did not enter callback")
	}
	select {
	case <-openingCtx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("WithReceiver did not cancel active pre-birth receive")
	}
	select {
	case out := <-withDone:
		t.Fatalf("WithReceiver returned while pre-birth ReceiveStage was still active: %v", out.err)
	case <-time.After(25 * time.Millisecond):
	}
	unblock()
	require.Error(t, <-recvCallDone)
	out := <-withDone
	require.ErrorIs(t, out.err, callbackErr)
	require.Zero(t, out.got)
	require.NoError(t, ctx.Err())
	require.NoError(t, step.Err())
	require.Equal(t, 1, stage.emptyChecks)
	require.Zero(t, stage.deliveredChecks)
}

// Storage can also return after the worker birth finishes while
// ReceiveStage is still running its post-birth CheckDeliveredImport.
// WithReceiver must cancel work and join ReceiveStage before returning.
func checkActiveReturnReceive(t *testing.T, sendCtx, recvCtx context.Context, store *RetentionStore, scope migration.Transfer,
	a journalWorker, out SendPermit, in ReceivePermit, r StageReceipt, stage *orderedStageChecks) {
	t.Helper()
	source := &checkedSourceFixture{during: func() error { return nil }}
	sendDone := make(chan error, 1)
	go func() {
		pub, err := out.WithSender(sendCtx, store, scope, a.dev, func(g ExportGuard, v SourceSender) (SentSource, error) {
			pin, err := g.PinSource(store, scope, a.dev, a.root, a.marker, a.paths)
			if err != nil {
				return SentSource{}, err
			}
			source.want = pin
			return v.SendSource(pin, source)
		})
		if err == nil && pub.publishedFor == nil {
			err = errors.New("unexpected sender publication")
		}
		sendDone <- err
	}()
	end, ok := recvCtx.Deadline()
	require.True(t, ok)
	by := end.Add(-time.Until(end) / 3)
	bound, releaseStep := context.WithDeadline(recvCtx, by)
	defer releaseStep()
	stage.stepDeadline = by
	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	stage.atReturn = func(work context.Context) error {
		close(entered)
		select {
		case <-work.Done():
			close(canceled)
		case <-time.After(5 * time.Second):
			return errors.New("WithReceiver return did not cancel active post-birth receive")
		}
		<-release
		return work.Err()
	}
	callbackErr := errors.New("storage returned during receive postcheck")
	recvCallDone := make(chan error, 1)
	type receiverOutcome struct {
		got ComparedStage
		err error
	}
	withDone := make(chan receiverOutcome, 1)
	go func() {
		got, err := in.WithReceiver(recvCtx, r, stage.want, stage, func(v StageReceiver) (SyncedStage, error) {
			go func() {
				_, err := v.ReceiveStage(bound)
				recvCallDone <- err
			}()
			select {
			case <-entered:
				return SyncedStage{}, callbackErr
			case err := <-recvCallDone:
				recvCallDone <- err
				return SyncedStage{}, errors.New("receive exited before post-birth check")
			case <-recvCtx.Done():
				return SyncedStage{}, recvCtx.Err()
			}
		})
		withDone <- receiverOutcome{got: got, err: err}
	}()
	select {
	case <-canceled:
	case out := <-withDone:
		t.Fatalf("WithReceiver returned before canceling post-birth ReceiveStage: %v", out.err)
	case <-time.After(20 * time.Second):
		t.Fatal("timed out waiting for post-birth receive cancellation")
	}
	select {
	case out := <-withDone:
		t.Fatalf("WithReceiver returned while post-birth CheckDeliveredImport was still active: %v", out.err)
	case <-time.After(25 * time.Millisecond):
	}
	unblock()
	require.Error(t, <-recvCallDone)
	res := <-withDone
	require.ErrorIs(t, res.err, callbackErr)
	require.Zero(t, res.got)
	require.NoError(t, <-sendDone)
	require.NoError(t, recvCtx.Err())
	require.NoError(t, bound.Err())
	require.Equal(t, 4, stage.deliveredChecks)
}

type blockingReturnSource struct {
	checkedSourceFixture
	atReturn func(context.Context) error
}

func (b *blockingReturnSource) CheckRetainedExport(ctx context.Context, pin SourcePin) error {
	if err := b.checkedSourceFixture.CheckRetainedExport(ctx, pin); err != nil {
		return err
	}
	if b.calls == 4 && b.atReturn != nil {
		return b.atReturn(ctx)
	}
	return nil
}

// Mirror checkActiveReturnReceive on export: WithSender must cancel
// and join an active post-birth SendSource before returning to storage.
func checkActiveReturnSend(t *testing.T, sendCtx, recvCtx context.Context, store *RetentionStore, scope migration.Transfer,
	a journalWorker, out SendPermit, in ReceivePermit, r StageReceipt, stage *orderedStageChecks) {
	t.Helper()
	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	source := &blockingReturnSource{
		checkedSourceFixture: checkedSourceFixture{during: func() error { return nil }},
		atReturn: func(work context.Context) error {
			close(entered)
			select {
			case <-work.Done():
				close(canceled)
			case <-time.After(5 * time.Second):
				return errors.New("WithSender return did not cancel active post-birth send")
			}
			<-release
			return work.Err()
		},
	}
	callbackErr := errors.New("storage returned during send postcheck")
	sendCallDone := make(chan error, 1)
	withSendDone := make(chan error, 1)
	go func() {
		pub, err := out.WithSender(sendCtx, store, scope, a.dev, func(g ExportGuard, v SourceSender) (SentSource, error) {
			pin, err := g.PinSource(store, scope, a.dev, a.root, a.marker, a.paths)
			if err != nil {
				return SentSource{}, err
			}
			source.want = pin
			go func() {
				_, err := v.SendSource(pin, source)
				sendCallDone <- err
			}()
			select {
			case <-entered:
				return SentSource{}, callbackErr
			case err := <-sendCallDone:
				sendCallDone <- err
				return SentSource{}, errors.New("send exited before post-birth check")
			case <-sendCtx.Done():
				return SentSource{}, sendCtx.Err()
			}
		})
		if pub != (PublishedSource{}) {
			t.Error("unexpected sender publication")
		}
		withSendDone <- err
	}()
	end, ok := recvCtx.Deadline()
	require.True(t, ok)
	by := end.Add(-time.Until(end) / 3)
	bound, releaseStep := context.WithDeadline(recvCtx, by)
	defer releaseStep()
	stage.stepDeadline = by
	recvDone := make(chan error, 1)
	go func() {
		_, err := in.WithReceiver(recvCtx, r, stage.want, stage, func(v StageReceiver) (SyncedStage, error) {
			got, err := v.ReceiveStage(bound)
			if err != nil {
				return SyncedStage{}, err
			}
			return got.WithStageSync(stage.want, func(s StageSync) error {
				return s.CheckStageSync(stage.want)
			})
		})
		recvDone <- err
	}()
	select {
	case <-canceled:
	case err := <-withSendDone:
		t.Fatalf("WithSender returned before canceling post-birth SendSource: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("timed out waiting for post-birth send cancellation")
	}
	select {
	case err := <-withSendDone:
		t.Fatalf("WithSender returned while post-birth CheckRetainedExport was still active: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	unblock()
	require.Error(t, <-sendCallDone)
	require.ErrorIs(t, <-withSendDone, callbackErr)
	require.NoError(t, <-recvDone)
	require.NoError(t, sendCtx.Err())
	require.Equal(t, 4, source.calls)
}
