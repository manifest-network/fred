//go:build integration

package shared

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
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
	for _, fault := range []string{"drained", "closed", "escaped", "canceled", "panic"} {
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
				switch fault {
				case "escaped":
					return nil
				case "drained":
					require.NoError(t, drain())
				case "closed":
					require.NoError(t, y.importAttemptReceipt.pulling.channel.Close())
				case "canceled":
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					err := permit.WithStage(ctx, s, p.scope, dev, func(x StageGuard) error {
						cancel()
						return x.Check(s, p.scope, dev)
					})
					require.ErrorIs(t, err, context.Canceled)
				case "panic":
					require.PanicsWithValue(t, "setup", func() {
						_ = permit.WithStage(t.Context(), s, p.scope, dev, func(StageGuard) error { panic("setup") })
					})
				}
				check := p.unchanged(t)
				require.Error(t, permit.WithStage(t.Context(), s, p.scope, dev, fn))
				check()
				return drain()
			}))
			check := p.unchanged(t)
			require.Error(t, permit.WithStage(t.Context(), s, p.scope, dev, fn))
			require.Zero(t, entered)
			check()
		})
	}
}
