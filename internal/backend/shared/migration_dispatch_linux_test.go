package shared

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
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

func TestWorkerDispatchStorageLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		domain, retire := context.WithTimeout(t.Context(), time.Hour)
		defer retire()
		g := workerGuard{domainContext: &workerLifetime{ctx: domain}}
		// A permit copy cannot escape the session by supplying an
		// unrelated context. An earlier mutation deadline survives.
		outer, end, err := g.storageWork(context.WithoutCancel(domain))
		require.NoError(t, err)
		defer end()
		inner, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		short, done, err := g.storageWork(inner)
		require.NoError(t, err)
		defer done()
		for _, pair := range [][2]context.Context{{outer, domain}, {short, inner}} {
			by, ok := pair[0].Deadline()
			require.True(t, ok)
			want, _ := pair[1].Deadline()
			require.Equal(t, want, by)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		require.ErrorIs(t, short.Err(), context.DeadlineExceeded)
		require.NoError(t, outer.Err())
		retire()
		synctest.Wait()
		require.ErrorIs(t, outer.Err(), context.Canceled)
		for _, test := range []struct {
			guard  workerGuard
			caller context.Context
			want   error
		}{
			{g, t.Context(), context.Canceled},
			{workerGuard{}, t.Context(), ErrTransferConflict},
			{workerGuard{domainContext: &workerLifetime{}}, t.Context(), ErrTransferConflict},
			{workerGuard{domainContext: &workerLifetime{ctx: (*pastClaimDeadline)(nil)}}, t.Context(), ErrTransferConflict},
			{workerGuard{domainContext: &workerLifetime{ctx: t.Context()}}, nil, ErrTransferConflict},
			{workerGuard{domainContext: &workerLifetime{ctx: t.Context()}}, (*pastClaimDeadline)(nil), ErrTransferConflict},
			{workerGuard{domainContext: &workerLifetime{ctx: t.Context()}}, domain, context.Canceled},
			{workerGuard{domainContext: &workerLifetime{ctx: pastClaimDeadline{t.Context()}}}, t.Context(), context.DeadlineExceeded},
			{workerGuard{domainContext: &workerLifetime{ctx: t.Context()}}, pastClaimDeadline{t.Context()}, context.DeadlineExceeded},
		} {
			late, stop, err := test.guard.storageWork(test.caller)
			require.ErrorIs(t, err, test.want)
			require.Nil(t, late)
			require.Nil(t, stop)
		}
	})
}

// No timer or AfterFunc needs to have run for these guards to refuse.
func TestWorkerDispatchDetachedChecks(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		domain context.Context
		want   error
	}{
		{ctx, context.Canceled},
		{pastClaimDeadline{t.Context()}, context.DeadlineExceeded},
	} {
		detached := context.WithoutCancel(tc.domain)
		guard := workerGuard{domainContext: &workerLifetime{ctx: tc.domain}}
		a := sourceOpening{ctx: detached, sourceWork: detached, launch: &exportLaunch{launchGuard: guard}}
		i := attachedImport{attachmentCaller: detached, journalOwner: preparedImport{preparedLaunch: importLaunch{launchGuard: guard}}}
		require.ErrorIs(t, a.checkSourceContext(), tc.want)
		require.ErrorIs(t, i.checkAttachment(detached), tc.want)
	}
	require.ErrorIs(t, (*sourceOpening)(nil).checkSourceContext(), ErrTransferConflict)
	require.ErrorIs(t, new(sourceOpening).checkSourceContext(), ErrTransferConflict)
}

// The worker lifetime is part of setup provenance. Context values
// need not support equality and must never participate in a comparison.
func TestWorkerDispatchComparableLaunch(t *testing.T) {
	type sliceContext struct {
		context.Context
		data []byte
	}
	ctx := sliceContext{Context: t.Context(), data: []byte{1}}
	l := importLaunch{launchGuard: workerGuard{domainContext: &workerLifetime{ctx: ctx}}, preparationSpent: new(atomic.Bool)}
	l.preparationSpent.Store(true)
	receipt := StageReceipt{completedSetup: &l}
	other := l
	_, err := other.afterSetup(receipt)
	require.NoError(t, err)
	other.launchGuard.domainContext = &workerLifetime{ctx: ctx}
	_, err = other.afterSetup(receipt)
	require.ErrorIs(t, err, ErrTransferConflict)
}
