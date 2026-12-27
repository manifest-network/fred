//go:build integration

package shared

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// Observe the end of the real exclusive borrow through the original
// idle handle. Only the storage caller uses this context. The domain
// and its own checks retain their independent parent.
type releasedBorrowCaller struct {
	context.Context
	armed  atomic.Bool
	idle   func() bool
	cancel context.CancelFunc
}

func (c *releasedBorrowCaller) Err() error {
	if c.armed.Load() && c.idle() {
		c.cancel()
	}
	return c.Context.Err()
}

func TestIntegration_WorkerBorrowReturn(t *testing.T) {
	for _, role := range []string{"inspection", "preparation"} {
		t.Run(role, func(t *testing.T) {
			p := newAdmissionPair(t)
			x, y := p.paired(t)
			peer := p.scope.Source.Intent.Source
			if role == "preparation" {
				peer = p.scope.Source.Intent.Destination
			}
			run := liveWorker(t, peer)
			require.NoError(t, run(func(g workerGuard) error {
				dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				caller := &releasedBorrowCaller{Context: ctx, cancel: cancel, idle: func() bool {
					_, err := g.checkWorker(peer)
					return err == nil
				}}
				arm := func() error {
					caller.armed.Store(true)
					require.NoError(t, caller.Err(), "the callback must hold the borrow")
					return nil
				}
				if role == "inspection" {
					launch, err := g.claimExport(x)
					require.NoError(t, err)
					unchanged := p.unchanged(t)
					permit, store := launch.exportPermit(), p.a.stores.retentions
					err = permit.WithSource(caller, store, p.scope, dev, func(ExportGuard) error { return arm() })
					require.ErrorIs(t, err, context.Canceled)
					require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev, func(ExportGuard) error {
						t.Fatal("inspection replayed")
						return nil
					}), ErrTransferBusy)
					unchanged()
				} else {
					launch, err := g.claimImport(y)
					require.NoError(t, err)
					unchanged := p.unchanged(t)
					permit, store := launch.stagePermit(), p.b.store
					got, err := permit.WithStage(caller, store, p.scope, dev, func(StageGuard) error { return arm() })
					require.ErrorIs(t, err, context.Canceled)
					require.Zero(t, got)
					again, err := permit.WithStage(t.Context(), store, p.scope, dev, func(StageGuard) error {
						t.Fatal("preparation replayed")
						return nil
					})
					require.ErrorIs(t, err, ErrTransferBusy)
					require.Zero(t, again)
					unchanged()
				}
				require.True(t, caller.armed.Load())
				require.ErrorIs(t, ctx.Err(), context.Canceled)
				require.True(t, caller.idle())
				return nil
			}))
		})
	}
}
