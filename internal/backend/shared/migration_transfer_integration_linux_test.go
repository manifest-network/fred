//go:build integration && amd64

package shared

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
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
	d, device := release.OpenWorker(t, local, st.Dev)
	paths, err := volumetree.Parse([]string{"/data"})
	require.NoError(t, err)
	return journalWorker{local: local, group: d, device: device, root: root, marker: marker, dev: st.Dev, paths: paths}
}

type orderedStageChecks struct {
	checkedStageFixture
	beforeStart    context.CancelFunc
	stepDeadline   time.Time
	stopAttachment context.CancelFunc
}

func (o *orderedStageChecks) CheckEmptyImport(ctx context.Context, pin StagePin) error {
	if o.deliveredChecks != 0 || ctx.Err() != nil || (o.emptyChecks > 0 && !o.inStep(ctx)) {
		return ErrTransferConflict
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
	err := o.checkedStageFixture.CheckDeliveredImport(ctx, pin)
	if err == nil && o.stopAttachment != nil && o.deliveredChecks == 4 {
		o.stopAttachment()
	}
	return err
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
	for _, after := range []string{"accepted", "grant-expired", "attachment-ended", "sync-failed", "sync-canceled", "sync-mismatch", "sync-omitted", "sync-rebuilt", "sync-closing", "sync-panic", "retained-deadline", "storage-error", "other-opening", "missing", "caller-ended", "session-ended", "step-canceled", "source-interrupted"} {
		t.Run(after, func(t *testing.T) {
			if after == "grant-expired" {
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
			if after == "step-canceled" {
				checkCanceledStep(t, ctx, in, r, stage)
				return nil
			}
			sendCtx, stopSend := context.WithCancel(ctx)
			defer stopSend()
			recvCtx, stopRecv := context.WithCancel(ctx)
			defer stopRecv()
			postcheck := errors.New("storage completion failed")
			var sentOK, receivedOK bool
			var published PublishedSource
			var original ExportGuard
			var completed SentSource
			var revoked error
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
						_ = x.exportAttemptReceipt.sending.channel.Close()
						revoked = g.CheckSentSource(sent)
					}
					return sent, nil
				})
				done <- err
			}()
			var escaped ReceivedStage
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
				bound, releaseStep := context.WithTimeout(recvCtx, 35*time.Second)
				stage.stepDeadline, _ = bound.Deadline()
				defer releaseStep()
				got, err := v.ReceiveStage(bound)
				if err != nil {
					return SyncedStage{}, err
				}
				if _, err := v.ReceiveStage(bound); !errors.Is(err, ErrTransferBusy) {
					return SyncedStage{}, errors.New("repeated receive")
				}
				escaped = got
				var synced SyncedStage
				switch after {
				case "sync-omitted":
				case "sync-closing", "sync-panic":
					checkInterruptedSync(t, got, stage.want, after)
				default:
					other := StagePin{pinnedSetup: &setupBinding{setupOrigin: stage.want.pinnedSetup.setupOrigin}}
					refusedSync(t, got, other, unexpectedSync, ErrTransferConflict)
					var saved StageSync
					var syncErr error
					synced, syncErr = got.WithStageSync(stage.want, func(s StageSync) error {
						saved = s
						require.NoError(t, s.CheckStageSync(stage.want))
						refusedSync(t, escaped, stage.want, unexpectedSync, ErrTransferBusy)
						switch after {
						case "sync-failed":
							return postcheck
						case "sync-canceled":
							releaseStep()
						case "sync-mismatch":
							require.ErrorIs(t, s.CheckStageSync(other), ErrTransferConflict)
							require.ErrorIs(t, s.CheckStageSync(stage.want), ErrTransferConflict)
						}
						return nil
					})
					switch after {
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
				if err := errors.Join(b.root.Close(), b.marker.Close()); err != nil {
					return SyncedStage{}, err
				}
				receivedOK = true
				switch after {
				case "storage-error":
					return synced, postcheck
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
					_ = y.importAttemptReceipt.pulling.channel.Close()
				}
				return synced, nil
			})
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
	if after == "step-canceled" || after == "source-interrupted" {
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
			go func() { closed <- w.closeSyncWindow() }()
			require.Eventually(t, w.windowClosing.Load, 3*time.Second, time.Millisecond)
			require.Empty(t, closed)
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
		require.Nil(t, w.closeSyncWindow())
	}
	require.NotZero(t, saved)
	require.ErrorIs(t, saved.CheckStageSync(pin), ErrTransferConflict)
}
