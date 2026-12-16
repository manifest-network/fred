package shared

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

func TestWorkerDispatchNeedsLivePair(t *testing.T) {
	var a PairedExport
	var b PairedImport
	var d worker.Domain
	var dev worker.Device
	var visits int
	send := func(context.Context, migration.Transfer, SendPermit) (PublishedSource, error) {
		visits++
		return PublishedSource{}, nil
	}
	receive := func(context.Context, migration.Transfer, ReceivePermit) (ComparedStage, error) {
		visits++
		return ComparedStage{}, nil
	}
	type nilContext struct{ context.Context }
	ctx, stop := context.WithCancel(t.Context())
	stop()
	for _, c := range []context.Context{nil, (*nilContext)(nil), ctx, t.Context()} {
		require.Error(t, a.RunSender(c, d, dev, send))
		got, err := b.RunReceiver(c, d, dev, receive)
		require.Error(t, err)
		require.Zero(t, got)
	}
	require.Zero(t, visits)
	require.ErrorIs(t, checkAdapterReturn(ctx, time.Now().Add(time.Hour)), context.Canceled)
	require.ErrorIs(t, checkAdapterReturn(t.Context(), time.Time{}), context.DeadlineExceeded)
	require.ErrorIs(t, checkAdapterReturn(t.Context(), time.Now().Add(-time.Second)), context.DeadlineExceeded)
	require.NoError(t, checkAdapterReturn(t.Context(), time.Now().Add(time.Hour)))
}
