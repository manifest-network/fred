//go:build integration

package shared

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
)

// Keep a real cgroup lock and a paired mTLS connection while exercising
// the journal. The storage action is deliberately inert.
func TestIntegration_WorkerPreparationSpend(t *testing.T) {
	p := newAdmissionPair(t)
	_, y := p.paired(t)
	enter := liveWorker(t, p.scope.Source.Intent.Destination)
	require.NoError(t, enter(func(g workerGuard) error {
		launch, err := g.claimImport(y)
		require.NoError(t, err)
		s := p.b.store
		dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
		other := p.scope
		other.Epoch++
		check := p.unchanged(t)
		var count atomic.Int32
		var escaped StageGuard
		permit := launch.stagePermit()
		copied := launch
		second := copied.stagePermit()
		op := func(StageGuard) error { count.Add(1); return nil }
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, permit.WithStage(ctx, s, p.scope, dev, op), context.Canceled)
		require.ErrorIs(t, permit.WithStage(t.Context(), s, other, dev, op), ErrTransferConflict)
		require.ErrorIs(t, permit.WithStage(t.Context(), p.a.stores.retentions, p.scope, dev, op), ErrTransferConflict)
		require.ErrorIs(t, permit.WithStage(t.Context(), s, p.scope, dev+1, op), ErrTransferConflict)
		require.ErrorIs(t, permit.WithStage(t.Context(), s, p.scope, dev, nil), ErrTransferConflict)
		require.NoError(t, g.idleGroup.WithExclusive(p.scope.Source.Intent.Destination, g.volumeDevice, func(worker.Exclusive) error {
			require.ErrorIs(t, permit.WithStage(t.Context(), s, p.scope, dev, op), ErrTransferBusy)
			return nil
		}))
		require.False(t, launch.preparationSpent.Load())
		require.Zero(t, count.Load())
		check()
		drain := func() error { return g.drainRetainedImport(s, p.reservation, p.b.drain(t, p.scope)) }
		stop := errors.New("disk failure")
		err = permit.WithStage(t.Context(), s, p.scope, dev, func(guard StageGuard) error {
			escaped = guard
			count.Add(1)
			require.NoError(t, guard.Check(s, p.scope, dev))
			require.ErrorIs(t, guard.Check(s, other, dev), ErrTransferConflict)
			require.ErrorIs(t, guard.Check(s, p.scope, dev+1), ErrTransferConflict)
			require.ErrorIs(t, guard.Check(p.a.stores.retentions, p.scope, dev), ErrTransferConflict)
			// Both operations take the pool mutex and open a transaction.
			// Neither may block behind synchronous storage work here.
			require.ErrorIs(t, drain(), ErrTransferBusy)
			check()
			done := make(chan error, 1)
			go func() { done <- second.WithStage(t.Context(), s, p.scope, dev, op) }()
			require.ErrorIs(t, <-done, ErrTransferBusy)
			require.NoError(t, guard.Check(s, p.scope, dev))
			return stop
		})
		require.ErrorIs(t, err, stop)
		require.ErrorIs(t, escaped.Check(s, p.scope, dev), ErrTransferBusy)
		require.ErrorIs(t, second.WithStage(t.Context(), s, p.scope, dev, op), ErrTransferBusy)
		require.Equal(t, int32(1), count.Load())
		check()
		return drain()
	}))
}

func TestIntegration_WorkerPreparationRevocation(t *testing.T) {
	for _, fault := range []string{"drained", "closed", "escaped", "canceled", "disconnect", "panic"} {
		t.Run(fault, func(t *testing.T) {
			p := newAdmissionPair(t)
			_, y := p.paired(t)
			enter := liveWorker(t, p.scope.Source.Intent.Destination)
			var permit StagePermit
			var dev uint64
			s := p.b.store
			var entered int
			fn := func(StageGuard) error { entered++; return nil }
			require.NoError(t, enter(func(g workerGuard) error {
				launch, err := g.claimImport(y)
				require.NoError(t, err)
				permit = launch.stagePermit()
				dev = unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
				drain := func() error { return g.drainRetainedImport(s, p.reservation, p.b.drain(t, p.scope)) }
				want := ErrTransferBusy
				switch fault {
				case "escaped":
					return nil
				case "drained":
					want = ErrTransferConflict
					require.NoError(t, drain())
				case "closed":
					want = ErrTransferConflict
					require.NoError(t, y.importAttemptReceipt.pulling.channel.Close())
				case "canceled":
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					err := permit.WithStage(ctx, s, p.scope, dev, func(x StageGuard) error {
						cancel()
						return x.Check(s, p.scope, dev)
					})
					require.ErrorIs(t, err, context.Canceled)
				case "disconnect":
					err := permit.WithStage(t.Context(), s, p.scope, dev, func(x StageGuard) error {
						require.NoError(t, x.Check(s, p.scope, dev))
						require.NoError(t, y.importAttemptReceipt.pulling.channel.Close())
						return x.Check(s, p.scope, dev)
					})
					require.ErrorIs(t, err, ErrTransferConflict)
				case "panic":
					require.PanicsWithValue(t, "setup", func() {
						_ = permit.WithStage(t.Context(), s, p.scope, dev, func(StageGuard) error { panic("setup") })
					})
				}
				check := p.unchanged(t)
				require.ErrorIs(t, permit.WithStage(t.Context(), s, p.scope, dev, fn), want)
				// Refusal after entry must consume the attempt even
				// before the enclosing worker lease is revoked.
				require.ErrorIs(t, permit.WithStage(t.Context(), s, p.scope, dev, fn), ErrTransferBusy)
				check()
				return drain()
			}))
			check := p.unchanged(t)
			require.ErrorIs(t, permit.WithStage(t.Context(), s, p.scope, dev, fn), ErrTransferBusy)
			require.Zero(t, entered)
			check()
		})
	}
}

func TestIntegration_WorkerPreparationConcurrentRevocation(t *testing.T) {
	p := newAdmissionPair(t)
	_, y := p.paired(t)
	enter := liveWorker(t, p.scope.Source.Intent.Destination)
	s := p.b.store
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	inside := make(chan struct{})
	leaving := make(chan struct{})
	outcome := make(chan error, 1)
	var finished atomic.Bool
	require.NoError(t, enter(func(g workerGuard) error {
		launch, err := g.claimImport(y)
		require.NoError(t, err)
		dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
		check := p.unchanged(t)
		stop := p.b.drain(t, p.scope)
		defer close(leaving)
		go func() {
			outcome <- launch.stagePermit().WithStage(ctx, s, p.scope, dev, func(x StageGuard) error {
				defer finished.Store(true)
				close(inside)
				select {
				case <-leaving:
				case <-ctx.Done():
					return ctx.Err()
				}
				// The surrounding callback returns while the storage
				// action still owns the borrow. Its next check must fail.
				for {
					if err := x.Check(s, p.scope, dev); err != nil {
						return err
					}
					time.Sleep(time.Millisecond)
				}
			})
		}()
		select {
		case <-inside:
		case err := <-outcome:
			t.Fatalf("action did not enter: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		drained := make(chan error, 1)
		go func() { drained <- g.drainRetainedImport(s, p.reservation, stop) }()
		select {
		case err := <-drained:
			require.ErrorIs(t, err, ErrTransferBusy)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		check()
		return nil
	}))
	require.True(t, finished.Load(), "kernel lease released during action")
	require.ErrorIs(t, <-outcome, ErrTransferBusy)
	require.NoError(t, enter(func(g workerGuard) error {
		return g.drainRetainedImport(s, p.reservation, p.b.drain(t, p.scope))
	}))
}
