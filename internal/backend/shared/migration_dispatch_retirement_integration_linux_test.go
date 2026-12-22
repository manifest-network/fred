//go:build integration && amd64

package shared

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

// An adapter can unwind without waiting for the permit it handed to
// another goroutine. Cancellation must reach that borrower while the
// domain is still locked. The adapter's error or panic must survive.
func TestIntegration_WorkerDispatchRetirement(t *testing.T) {
	root := testutil.SetupXFSLoopback(t)
	release, loader := testutil.NewRsyncTestRelease(t)
	image := filepath.Join(release.Name(), "runtime")
	pins := worker.ReleasePins{
		LoaderSHA256:   loader,
		SenderSHA256:   testutil.RsyncRuntimeDigest(t, image, testutil.RsyncTestSender, ""),
		ReceiverSHA256: testutil.RsyncRuntimeDigest(t, image, testutil.RsyncTestReceiver, ""),
		ServiceUID:     64731, ServiceGID: 64731,
	}
	for _, borrow := range []string{"sender", "prepare", "receiver", "detached-sender", "detached-receiver", "detached-attachment"} {
		for _, unwind := range []string{"error", "panic"} {
			name := borrow + "-" + unwind
			t.Run(name, func(t *testing.T) {
				p := newAdmissionPair(t)
				intent := p.scope.Source.Intent
				local, id := intent.Destination, "127"
				if borrow == "sender" || borrow == "detached-sender" {
					local, id = intent.Source, "931"
				}
				w := newJournalWorker(t, local, filepath.Join(root, name), id, release, pins)
				p.checkDispatchRetirement(t, w, borrow, unwind)
			})
		}
	}
}

// Attachment inspects the empty stage before the storage callback
// receives its worker. A detached adapter can stall here too.
type waitingStage struct {
	*checkedStageFixture
	wait func(context.Context) error
}

func (s waitingStage) CheckEmptyImport(ctx context.Context, pin StagePin) error {
	if err := s.checkedStageFixture.CheckEmptyImport(ctx, pin); err != nil {
		return err
	}
	return s.wait(ctx)
}

func (p admissionPair) checkDispatchRetirement(t *testing.T, w journalWorker, borrow, unwind string) {
	t.Helper()
	x, y := p.paired(t)
	charge := p.b.pool.destinations.total
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()

	entered := make(chan struct{})
	finished := make(chan error, 1)
	aborted := errors.New("adapter returned during storage")
	block := func(work context.Context) error {
		close(entered)
		select {
		case <-work.Done():
			if ctx.Err() != nil {
				return errors.New("borrow outlived the adapter until caller timeout")
			}
		case <-time.After(3 * time.Second):
			return errors.New("adapter did not cancel before joining its borrower")
		}
		// Probe with an independent context while the borrower is
		// still running. Cancellation alone cannot unlock the domain.
		err := w.group.WithIdle(ctx, w.local, w.device, func(worker.Idle) error { return nil })
		if !errors.Is(err, worker.ErrOccupied) {
			return errors.New("domain unlocked before borrowed storage returned")
		}
		return work.Err()
	}
	leave := func(use func() error) error {
		go func() { finished <- use() }()
		select {
		case <-entered:
		case err := <-finished:
			t.Fatalf("borrow refused before storage entry: %v", err)
		case <-ctx.Done():
			t.Fatal("borrow did not enter")
		}
		if unwind == "panic" {
			panic(aborted)
		}
		return aborted
	}
	send := func(work context.Context, scope migration.Transfer, out SendPermit) (PublishedSource, error) {
		if borrow == "detached-sender" {
			work = context.WithoutCancel(work)
		}
		return PublishedSource{}, leave(func() error {
			_, err := out.WithSender(work, p.a.stores.retentions, scope, w.dev, func(_ ExportGuard, sender SourceSender) (SentSource, error) {
				if borrow == "detached-sender" {
					return SentSource{}, block(sender.sendingOpening.sourceWork)
				}
				return SentSource{}, block(work)
			})
			return err
		})
	}
	receive := func(work context.Context, scope migration.Transfer, in ReceivePermit) (ComparedStage, error) {
		store := p.b.store
		if borrow == "prepare" {
			return ComparedStage{}, leave(func() error {
				_, err := in.Preparation().WithStage(work, store, scope, w.dev, func(StageGuard) error {
					return block(work)
				})
				return err
			})
		}
		stage := new(checkedStageFixture)
		r, err := in.Preparation().WithStage(work, store, scope, w.dev, func(g StageGuard) error {
			var err error
			stage.want, err = g.PinStage(store, scope, w.dev, w.root, w.marker, w.paths)
			return err
		})
		if err != nil {
			return ComparedStage{}, err
		}
		var owner stageStorage = stage
		if borrow == "detached-attachment" {
			owner = waitingStage{checkedStageFixture: stage, wait: block}
		}
		if borrow == "detached-receiver" || borrow == "detached-attachment" {
			work = context.WithoutCancel(work)
		}
		return ComparedStage{}, leave(func() error {
			_, err := in.WithReceiver(work, r, stage.want, owner, func(receiver StageReceiver) (ReceivedStage, error) {
				if borrow == "detached-receiver" {
					return ReceivedStage{}, block(receiver.receivingOpening.receiveContext)
				}
				return ReceivedStage{}, block(work)
			})
			return err
		})
	}
	run := func() error {
		if borrow == "sender" || borrow == "detached-sender" {
			return x.RunSender(ctx, w.group, w.device, send)
		}
		got, err := y.RunReceiver(ctx, w.group, w.device, receive)
		require.Zero(t, got)
		return err
	}
	if unwind == "panic" {
		require.PanicsWithValue(t, aborted, func() { _ = run() })
	} else {
		require.ErrorIs(t, run(), aborted)
	}
	select {
	case err := <-finished:
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("retired borrower did not finish")
	}
	require.NoError(t, ctx.Err())
	require.NoError(t, w.group.WithIdle(ctx, w.local, w.device, func(worker.Idle) error { return nil }))
	require.Equal(t, charge, p.b.pool.destinations.total)
	if borrow == "sender" || borrow == "detached-sender" {
		_, err := x.Current()
		require.Error(t, err)
	} else {
		_, err := y.Current()
		require.Error(t, err)
	}
}
