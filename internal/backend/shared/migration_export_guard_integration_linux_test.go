//go:build integration

package shared

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
)

// Borrow a real local worker lock with both ends of a paired mTLS
// connection. Refusals must preserve both journals, including the charge.
func TestIntegration_WorkerExportGuard(t *testing.T) {
	p := newAdmissionPair(t)
	x, _ := p.paired(t)
	store := p.a.stores.retentions
	local := p.scope.Source.Intent.Source
	enter := liveWorker(t, local)
	require.NoError(t, enter(func(g workerGuard) error {
		l, err := g.claimExport(x)
		require.NoError(t, err)
		permit, copyOfPermit := l.exportPermit(), l.exportPermit()
		dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
		other := p.scope
		other.Epoch++
		check := p.unchanged(t)
		var count atomic.Int32
		refused := func(ExportGuard) error { count.Add(1); return nil }
		type nilContext struct{ context.Context }
		require.ErrorIs(t, permit.WithSource((*nilContext)(nil), store, p.scope, dev, refused), ErrTransferConflict)
		require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev, nil), ErrTransferConflict)
		require.ErrorIs(t, permit.WithSource(t.Context(), p.b.store, p.scope, dev, refused), ErrTransferConflict)
		require.ErrorIs(t, permit.WithSource(t.Context(), store, other, dev, refused), ErrTransferConflict)
		require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev+1, refused), ErrTransferConflict)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, permit.WithSource(ctx, store, p.scope, dev, refused), context.Canceled)
		require.NoError(t, g.idleGroup.WithExclusive(local, g.volumeDevice, func(worker.Exclusive) error {
			require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev, refused), ErrTransferBusy)
			return nil
		}))
		require.False(t, l.sourceOpenSpent.Load())
		require.Zero(t, count.Load())
		check()
		drain := func() error {
			return g.drainExport(p.a.settlement, p.pin, p.booking.Target, p.signer().drain(t, p.scope))
		}
		var escaped ExportGuard
		err = permit.WithSource(t.Context(), store, p.scope, dev, func(a ExportGuard) error {
			escaped = a
			count.Add(1)
			require.NoError(t, a.Check(store, p.scope, dev))
			require.ErrorIs(t, a.Check(p.b.store, p.scope, dev), ErrTransferConflict)
			require.ErrorIs(t, a.Check(store, other, dev), ErrTransferConflict)
			require.ErrorIs(t, a.Check(store, p.scope, dev+1), ErrTransferConflict)
			// The source owner must not wait for either journal lock
			// while a storage reservation may be held by this callback.
			func() {
				defer p.a.settlement.lockLease(p.scope.Source.Intent.SourceLease)()
				require.ErrorIs(t, a.Check(store, p.scope, dev), ErrTransferBusy)
			}()
			func() {
				store.sourceCommands.Lock()
				defer store.sourceCommands.Unlock()
				require.ErrorIs(t, a.Check(store, p.scope, dev), ErrTransferBusy)
			}()
			// The callback owns no journal lock. A concurrent drain
			// can inspect the worker and must leave the claim intact.
			require.ErrorIs(t, drain(), ErrTransferBusy)
			done := make(chan error, 1)
			go func() { done <- copyOfPermit.WithSource(t.Context(), store, p.scope, dev, refused) }()
			require.ErrorIs(t, <-done, ErrTransferBusy)
			return a.Check(store, p.scope, dev)
		})
		require.NoError(t, err)
		require.ErrorIs(t, escaped.Check(store, p.scope, dev), ErrTransferBusy)
		require.ErrorIs(t, copyOfPermit.WithSource(t.Context(), store, p.scope, dev, refused), ErrTransferBusy)
		require.Equal(t, int32(1), count.Load())
		check()
		return drain()
	}))
}

func TestIntegration_WorkerExportLoss(t *testing.T) {
	for _, fault := range []string{"returned", "drained", "closed", "canceled", "disconnect", "failed", "panic"} {
		t.Run(fault, func(t *testing.T) {
			p := newAdmissionPair(t)
			x, _ := p.paired(t)
			store := p.a.stores.retentions
			enter := liveWorker(t, p.scope.Source.Intent.Source)
			var permit ExportPermit
			var dev uint64
			var calls int
			refused := func(ExportGuard) error { calls++; return nil }
			require.NoError(t, enter(func(g workerGuard) error {
				l, err := g.claimExport(x)
				require.NoError(t, err)
				permit = l.exportPermit()
				dev = unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
				drain := func() error {
					return g.drainExport(p.a.settlement, p.pin, p.booking.Target, p.signer().drain(t, p.scope))
				}
				closeSession := x.exportAttemptReceipt.sending.channel.Close
				var escaped ExportGuard
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				disk := errors.New("inspection failed")
				switch fault {
				case "returned":
					return nil
				case "drained":
					require.NoError(t, drain())
				case "closed":
					require.NoError(t, closeSession())
				case "panic":
					require.PanicsWithValue(t, "inspect", func() {
						_ = permit.WithSource(ctx, store, p.scope, dev, func(a ExportGuard) error { escaped = a; panic("inspect") })
					})
				default:
					err := permit.WithSource(ctx, store, p.scope, dev, func(a ExportGuard) error {
						escaped = a
						switch fault {
						case "canceled":
							cancel()
						case "disconnect":
							require.NoError(t, closeSession())
						case "failed":
							return disk
						}
						return nil
					})
					want := map[string]error{"canceled": context.Canceled, "disconnect": ErrTransferConflict, "failed": disk}
					require.ErrorIs(t, err, want[fault])
				}
				require.Error(t, escaped.Check(store, p.scope, dev))
				check := p.unchanged(t)
				want := ErrTransferBusy
				if fault == "closed" || fault == "drained" {
					want = ErrTransferConflict
				}
				require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev, refused), want)
				require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev, refused), ErrTransferBusy)
				check()
				return drain()
			}))
			check := p.unchanged(t)
			require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev, refused), ErrTransferBusy)
			require.Zero(t, calls)
			check()
		})
	}
}
