//go:build integration && amd64

package shared

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/backend/shared/transfertest"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

// These faults happen outside the inner storage postcheck. An adapter
// can fail after successful local work or present a different receipt.
func TestIntegration_WorkerDispatch(t *testing.T) {
	from, to := testutil.SetupXFSLoopback(t), testutil.SetupXFSLoopback(t)
	release := transfertest.Release(t)
	for _, fault := range []string{"success", "detached", "longer", "shorter", "skip", "copy", "missing layout", "missing comparison", "over booking", "late-error", "deadline", "teardown-deadline", "teardown-channel", "borrow-canceled", "borrow-domain", "closed", "canceled", "delayed-caller", "cancel-on-release", "cancel-after-release"} {
		t.Run(fault, func(t *testing.T) {
			p := newAdmissionPair(t)
			local := p.scope.Source.Intent
			a := newJournalWorker(t, local.Source, filepath.Join(from, fault), "931", release)
			b := newJournalWorker(t, local.Destination, filepath.Join(to, fault), "127", release)
			require.NoError(t, os.Mkdir(filepath.Join(a.root.Name(), "data"), 0750))
			require.NoError(t, os.WriteFile(filepath.Join(a.root.Name(), "data", "file"), []byte("old lease"), 0640))
			p.checkDispatch(t, a, b, fault)
		})
	}
}

// Model a storage owner that supplies its own shutdown context.
// The permit must keep the earlier of the two deadlines, even after
// the adapter has finished its storage postcheck.
func dispatchStorageContext(work context.Context, fault string) (context.Context, context.CancelFunc, time.Time) {
	by, _ := work.Deadline()
	independent := context.WithoutCancel(work)
	var ctx context.Context
	var cancel context.CancelFunc
	switch fault {
	case "detached", "borrow-canceled", "borrow-domain":
		ctx, cancel = context.WithCancel(independent)
	case "longer":
		ctx, cancel = context.WithDeadline(independent, by.Add(time.Minute))
	case "shorter":
		by = by.Add(-time.Until(by) / 3)
		ctx, cancel = context.WithDeadline(independent, by)
	default:
		return work, func() {}, by
	}
	return ctx, cancel, by
}

// Intervene only at the original caller check after dispatch canceled its
// work context. The worker and journal checks must already have passed.
// Do not cancel the caller or rely on delivery of a deadline timer.
type teardownCaller struct {
	context.Context
	wait     atomic.Pointer[dispatchWait]
	observed atomic.Bool
}

type dispatchWait struct {
	done  <-chan struct{}
	after func()
}

func (c *teardownCaller) retain(work context.Context) time.Time {
	earlier := time.Now().Add(time.Second)
	c.afterRelease(work, func() { time.Sleep(time.Until(earlier)) })
	return earlier
}

func (c *teardownCaller) afterRelease(work context.Context, after func()) {
	c.wait.Store(&dispatchWait{done: work.Done(), after: after})
}

func (c *teardownCaller) Err() error {
	if w := c.wait.Load(); w != nil {
		select {
		case <-w.done:
			if c.observed.CompareAndSwap(false, true) {
				w.after()
			}
		default:
		}
	}
	return c.Context.Err()
}

// Retire the per-opening work as usual. Cancel just one of its two
// parents while the storage postcheck has passed and the exclusive
// borrower is still unwinding.
func retireDispatch(fault string, stop, caller, domain context.CancelFunc, retired *atomic.Bool) context.CancelFunc {
	return func() {
		stop()
		if fault == "borrow-domain" {
			domain()
		} else {
			caller()
		}
		retired.Store(true)
	}
}

func (p admissionPair) checkDispatch(t *testing.T, a, b journalWorker, fault string) (PrivateImportReceipt, ComparedStage) {
	t.Helper()
	x, y := p.paired(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	sendCtx, stopSend := context.WithCancel(ctx)
	defer stopSend()
	recvCtx, stopRecv := context.WithCancel(ctx)
	defer stopRecv()
	sendReturn, recvReturn := &teardownCaller{Context: sendCtx}, &teardownCaller{Context: recvCtx}
	if fault == "teardown-deadline" || fault == "teardown-channel" {
		sendCtx, recvCtx = sendReturn, recvReturn
	}
	if fault == "delayed-caller" {
		// Parent cancellation is visible immediately. Hold back delivery
		// to both adapter contexts until both dispatches have returned.
		release := make(chan struct{})
		defer close(release)
		sendCtx = &delayedStepCancellation{Context: sendCtx, release: release}
		recvCtx = &delayedStepCancellation{Context: recvCtx, release: release}
	}
	late := errors.New("adapter cleanup failed")
	charge := p.b.pool.destinations.total
	var left, right int
	var sent, received bool
	var observed worker.TreeFacts
	var stageResult ComparedStage
	var stoppedSender, stoppedReceiver atomic.Bool
	borrowLoss := fault == "borrow-canceled" || fault == "borrow-domain"
	checkBorrowLoss := func(adapter, work context.Context, err error) {
		t.Helper()
		assert.ErrorIs(t, err, context.Canceled)
		if fault == "borrow-domain" {
			assert.NoError(t, adapter.Err())
			assert.ErrorIs(t, work.Err(), context.Canceled)
		} else {
			assert.ErrorIs(t, adapter.Err(), context.Canceled)
			assert.NoError(t, work.Err())
		}
	}
	sentReady, receivedReady := make(chan struct{}), make(chan struct{})
	// Closing either session before the other local operation has
	// finished would test a different, earlier failure.
	waitPeer := func(ready, other chan struct{}) error {
		close(ready)
		select {
		case <-other:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	send := func(work context.Context, scope migration.Transfer, out SendPermit) (PublishedSource, error) {
		left++
		if scope != p.scope {
			return PublishedSource{}, errors.New("export scope changed")
		}
		if fault == "skip" {
			return PublishedSource{}, nil
		}
		store := p.a.stores.retentions
		adapter, finish, by := dispatchStorageContext(work, fault)
		defer finish()
		pub, err := out.WithSender(adapter, store, scope, a.dev, func(g ExportGuard, sender SourceSender) (SentSource, error) {
			pin, err := g.PinSource(store, scope, a.dev, a.root, a.marker, a.paths)
			if err != nil {
				return SentSource{}, err
			}
			sent, err := sender.SendSource(pin, &checkedSourceFixture{want: pin, during: func() error { return nil }})
			if err == nil && borrowLoss {
				opening := g.activeSource
				opening.stopSend = retireDispatch(fault, opening.stopSend, finish, stopSend, &stoppedSender)
			}
			return sent, err
		})
		if borrowLoss {
			checkBorrowLoss(adapter, work, err)
			assert.Zero(t, pub)
		}
		if err != nil {
			return PublishedSource{}, err
		}
		sent = true
		assert.Equal(t, by, pub.publishedUntil)
		switch fault {
		case "copy":
			other := *pub.publishedFor
			pub.publishedFor = &other
		case "late-error":
			return pub, late
		case "deadline":
			pub.publishedUntil = time.Now().Add(-time.Second)
		case "teardown-deadline":
			pub.publishedUntil = sendReturn.retain(work)
		case "closed", "teardown-channel":
			if err := waitPeer(sentReady, receivedReady); err != nil {
				return PublishedSource{}, err
			}
			closeSession := func() { _ = x.exportAttemptReceipt.sending.channel.Close() }
			if fault == "teardown-channel" {
				sendReturn.afterRelease(work, closeSession)
			} else {
				closeSession()
			}
		case "canceled", "delayed-caller":
			stopSend()
			if fault == "delayed-caller" && work.Err() != nil {
				t.Error("cancellation reached adapter early")
			}
		}
		return pub, nil
	}
	receive := func(work context.Context, scope migration.Transfer, in ReceivePermit) (ComparedStage, error) {
		right++
		require.Equal(t, p.scope, scope)
		if fault == "skip" {
			return ComparedStage{}, nil
		}
		store := p.b.store
		stage := new(checkedStageFixture)
		adapter, finish, by := dispatchStorageContext(work, fault)
		defer finish()
		r, err := in.Preparation().WithStage(adapter, store, scope, b.dev, func(g StageGuard) error {
			var err error
			stage.want, err = g.PinStage(store, scope, b.dev, b.root, b.marker, StageLayout{Bindings: b.paths, Durable: 1, ProjectID: 127})
			return err
		})
		if err != nil {
			return ComparedStage{}, err
		}
		got, err := in.WithReceiver(adapter, r, stage.want, stage, func(v StageReceiver) (SyncedStage, error) {
			got, err := v.ReceiveStage(adapter)
			if err != nil {
				return SyncedStage{}, err
			}
			synced, err := got.WithStageSync(stage.want, func(s StageSync) error { return s.CheckStageSync(stage.want) })
			if err == nil && borrowLoss {
				opening := got.receivedOpening
				opening.stopReceive = retireDispatch(fault, opening.stopReceive, finish, stopRecv, &stoppedReceiver)
			}
			return synced, err
		})
		if borrowLoss {
			checkBorrowLoss(adapter, work, err)
			assert.Zero(t, got)
		}
		if err != nil {
			return ComparedStage{}, err
		}
		stageResult = got
		observed, err = got.localComparison.Facts(scope)
		require.NoError(t, err)
		received = true
		assert.Equal(t, by, got.comparedUntil)
		switch fault {
		case "missing layout":
			got.comparedLayout = StageLayout{}
		case "missing comparison":
			got.localComparison = worker.Comparison{}
		case "over booking":
			got.comparedLayout.Durable++
		case "copy":
			other := *r.completedSetup
			got.comparedSetup.completedSetup = &other
		case "late-error":
			return got, late
		case "deadline":
			got.comparedUntil = time.Now().Add(-time.Second)
		case "teardown-deadline":
			got.comparedUntil = recvReturn.retain(work)
		case "closed", "teardown-channel":
			if err := waitPeer(receivedReady, sentReady); err != nil {
				return ComparedStage{}, err
			}
			closeSession := func() { _ = y.importAttemptReceipt.pulling.channel.Close() }
			if fault == "teardown-channel" {
				recvReturn.afterRelease(work, closeSession)
			} else {
				closeSession()
			}
		case "canceled", "delayed-caller":
			stopRecv()
			if fault == "delayed-caller" && work.Err() != nil {
				t.Error("cancellation reached adapter early")
			}
		}
		return got, nil
	}

	unchanged := p.unchanged(t)
	require.ErrorIs(t, x.RunSender(ctx, a.group, a.device, nil), ErrTransferConflict)
	none, err := y.RunReceiver(ctx, b.group, b.device, nil)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, none)
	require.ErrorIs(t, x.RunSender(ctx, b.group, b.device, send), worker.ErrDomain)
	none, err = y.RunReceiver(ctx, a.group, a.device, receive)
	require.ErrorIs(t, err, worker.ErrDomain)
	require.Zero(t, none)
	require.Zero(t, left+right)
	unchanged()

	done := make(chan error, 1)
	go func() { done <- x.RunSender(sendCtx, a.group, a.device, send) }()
	if fault == "cancel-on-release" || fault == "cancel-after-release" {
		err = p.checkReceiptReply(t, recvCtx, y.ReceiverOn(b.group, b.device), receive, fault)
		require.NoError(t, <-done)
		require.ErrorIs(t, err, context.Canceled)
		row, err := p.b.store.heldDestination(p.b.store, p.scope.Source.Intent.Key(), p.scope.DestinationFence)
		require.NoError(t, err)
		require.Equal(t, workerReceived, row.importCheckpoint.Phase)
		require.Equal(t, []receivedMember{{
			Epoch: p.scope.Epoch, ProjectID: 127, RootInode: observed.RootInode,
			MarkerInode: observed.MarkerInode, TreeSHA256: hex.EncodeToString(observed.TreeSHA256[:]),
		}}, row.Received.Members)
		require.Equal(t, 1, left)
		require.Equal(t, 1, right)
		require.Equal(t, charge, p.b.pool.destinations.total)
		return PrivateImportReceipt{}, ComparedStage{}
	}
	got, recvErr := y.RunReceiver(recvCtx, b.group, b.device, receive)
	sendErr := <-done
	if fault == "teardown-deadline" || fault == "teardown-channel" {
		require.True(t, sendReturn.observed.Load(), "sender returned before checking its original caller")
		require.True(t, recvReturn.observed.Load(), "receiver returned before checking its original caller")
		require.NoError(t, sendReturn.Context.Err())
		require.NoError(t, recvReturn.Context.Err())
		want := context.DeadlineExceeded
		if fault == "teardown-channel" {
			want = stream.ErrPeer
		}
		assert.ErrorIs(t, sendErr, want)
		assert.ErrorIs(t, recvErr, want)
		assert.Zero(t, got)
	}
	require.NoError(t, ctx.Err())
	if fault == "delayed-caller" {
		require.ErrorIs(t, sendCtx.Err(), context.Canceled)
		require.ErrorIs(t, recvCtx.Err(), context.Canceled)
		assert.ErrorIs(t, sendErr, context.Canceled)
		assert.ErrorIs(t, recvErr, context.Canceled)
		assert.Zero(t, got)
	}
	if borrowLoss {
		require.True(t, stoppedSender.Load())
		require.True(t, stoppedReceiver.Load())
		require.ErrorIs(t, sendErr, context.Canceled)
		require.ErrorIs(t, recvErr, context.Canceled)
	}
	returned := fault != "skip" && !borrowLoss
	require.Equal(t, returned, sent, "send %v, receive %v", sendErr, recvErr)
	require.Equal(t, returned, received, "send %v, receive %v", sendErr, recvErr)
	if fault == "success" || fault == "detached" || fault == "longer" || fault == "shorter" {
		require.NoError(t, sendErr)
		require.NoError(t, recvErr)
		require.Equal(t, b.dev, observed.Device)
		require.NotZero(t, observed.TreeSHA256)
		require.Same(t, p.b.store, got.receiptStore)
		require.Equal(t, p.scope, got.receiptScope)
		require.True(t, validCheckpointDigest(got.receiptDomain.expectedDomain))
		require.Equal(t, 1, got.receiptDurable)
		require.Equal(t, receivedMember{
			Epoch: p.scope.Epoch, ProjectID: 127, RootInode: observed.RootInode,
			MarkerInode: observed.MarkerInode, TreeSHA256: hex.EncodeToString(observed.TreeSHA256[:]),
		}, got.receiptMember)
	} else if fault == "missing layout" || fault == "missing comparison" || fault == "over booking" {
		// The sender succeeded and the receiver completed the inner postcheck.
		// Only the outer adapter failed to supply usable local evidence.
		require.NoError(t, sendErr)
		require.ErrorIs(t, recvErr, ErrTransferConflict)
		require.Zero(t, got)
	} else {
		require.Error(t, sendErr)
		require.Error(t, recvErr)
		require.Zero(t, got)
		switch fault {
		case "canceled", "closed":
			// Closing a session also cancels the domain asynchronously.
			// The idle check can observe the lost domain before the link check.
			for _, err := range []error{sendErr, recvErr} {
				if fault == "canceled" {
					require.True(t, errors.Is(err, context.Canceled) || errors.Is(err, ErrTransferBusy), "unexpected cancellation error %v", err)
				} else {
					require.True(t, errors.Is(err, stream.ErrPeer) || errors.Is(err, ErrTransferBusy), "unexpected close error %v", err)
				}
			}
		case "copy", "skip":
			require.ErrorIs(t, sendErr, ErrTransferConflict)
			require.ErrorIs(t, recvErr, ErrTransferConflict)
		case "late-error":
			require.ErrorIs(t, sendErr, late)
			require.ErrorIs(t, recvErr, late)
		case "deadline":
			require.ErrorIs(t, sendErr, context.DeadlineExceeded)
			require.ErrorIs(t, recvErr, context.DeadlineExceeded)
		}
	}
	require.Equal(t, charge, p.b.pool.destinations.total)
	unchanged = p.unchanged(t)
	require.Error(t, x.RunSender(ctx, a.group, a.device, send))
	none, err = y.RunReceiver(ctx, b.group, b.device, receive)
	require.Error(t, err)
	require.Zero(t, none)
	require.Equal(t, 1, left)
	require.Equal(t, 1, right)
	unchanged()
	return got, stageResult
}
