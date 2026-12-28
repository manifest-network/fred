//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
)

// Place a backend stop on either side of WithSender. At registration
// delay delivery to the derived context until the sender returns. At
// cleanup stop the backend just after the callback has been detached.
type sourceShutdown struct {
	context.Context
	cancel             context.CancelFunc
	resume             <-chan struct{}
	done               chan struct{}
	detached           atomic.Bool
	checkedAfterDetach atomic.Bool
}

func (*sourceShutdown) Value(any) any { return nil }

func (s *sourceShutdown) Err() error {
	err := s.Context.Err()
	if err != nil && s.detached.Load() {
		s.checkedAfterDetach.Store(true)
	}
	return err
}

func (s *sourceShutdown) AfterFunc(fn func()) func() bool {
	if s.resume != nil {
		s.cancel()
		return context.AfterFunc(s.Context, func() {
			defer close(s.done)
			<-s.resume
			fn()
		})
	}
	stop := context.AfterFunc(s.Context, fn)
	return func() bool {
		detached := stop()
		s.cancel()
		s.detached.Store(detached)
		return detached
	}
}

func TestIntegration_XFS_SenderShutdown(t *testing.T) {
	rig := newTransferRig(t)
	t.Run("registration", func(t *testing.T) {
		p := rig.prepare(t, 4, 32)
		b := p.source.backend
		resume := make(chan struct{})
		done := make(chan struct{})
		defer func() {
			close(resume)
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Error("shutdown callback did not return")
			}
		}()
		shutdown, cancel := context.WithCancel(t.Context())
		defer cancel()
		b.stopCtx = &sourceShutdown{Context: shutdown, cancel: cancel, resume: resume, done: done}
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
		observed := &sourceShutdown{Context: shutdown, cancel: cancel}
		p.source.backend.stopCtx = observed
		// The peer can finish comparing a previously delivered tree.
		// The stopped backend must withhold its local publication.
		got, sendErr, recvErr := p.exchange()
		require.True(t, observed.detached.Load())
		require.True(t, observed.checkedAfterDetach.Load())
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
