//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
)

// Place a backend stop on either side of WithSender. At registration
// delay delivery to the derived context until the sender returns. At
// cleanup stop the backend just after the callback has been detached.
type sourceShutdown struct {
	context.Context
	cancel context.CancelFunc
	resume <-chan struct{}
}

func (*sourceShutdown) Value(any) any { return nil }

func (s *sourceShutdown) AfterFunc(fn func()) func() bool {
	if s.resume != nil {
		s.cancel()
		return context.AfterFunc(s.Context, func() {
			<-s.resume
			fn()
		})
	}
	stop := context.AfterFunc(s.Context, fn)
	return func() bool {
		detached := stop()
		s.cancel()
		return detached
	}
}

func TestIntegration_XFS_SenderShutdown(t *testing.T) {
	rig := newTransferRig(t)
	t.Run("registration", func(t *testing.T) {
		p := rig.prepare(t, 4, 32)
		b := p.source.backend
		resume := make(chan struct{})
		defer close(resume)
		shutdown, cancel := context.WithCancel(t.Context())
		defer cancel()
		b.stopCtx = &sourceShutdown{Context: shutdown, cancel: cancel, resume: resume}
		send := p.reader.senderFor(p.sourcePlan)
		unspent := errors.New("stopped before the source opening was spent")
		err := p.runExport(func(ctx context.Context, scope migration.Transfer, permit shared.SendPermit) (shared.PublishedSource, error) {
			got, err := send(ctx, scope, permit)
			require.ErrorIs(t, err, shared.ErrTransferConflict)
			require.Zero(t, got)
			require.ErrorIs(t, shutdown.Err(), context.Canceled)
			require.NoError(t, ctx.Err())
			// The permit still admits a storage callback, even though
			// this backend can no longer act on it. Issue no pin.
			return permit.WithSender(ctx, b.retentionStore, scope, p.retained.scannedVolumeRoot.Device,
				func(shared.ExportGuard, shared.SourceSender) (shared.SentSource, error) {
					return shared.SentSource{}, unspent
				})
		})
		require.ErrorIs(t, err, unspent)
		p.unchanged(t)
	})

	t.Run("cleanup", func(t *testing.T) {
		p := rig.prepare(t, 4, 32)
		shutdown, cancel := context.WithCancel(t.Context())
		defer cancel()
		p.source.backend.stopCtx = &sourceShutdown{Context: shutdown, cancel: cancel}
		// The peer can finish comparing a previously delivered tree.
		// The stopped backend must withhold its local publication.
		got, sendErr, recvErr := p.exchange()
		require.ErrorIs(t, sendErr, shared.ErrTransferConflict)
		require.ErrorIs(t, shutdown.Err(), context.Canceled)
		require.NoError(t, p.ctx.Err())
		require.NoError(t, recvErr)
		require.NotZero(t, got)
		dir, _ := p.stage(t)
		checkRetainedTree(t, dir)
		p.unchanged(t)
	})
}
