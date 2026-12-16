package stream

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLoaderContextUsesOriginalAdmission(t *testing.T) {
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	p, q := readyLinks(t, f, a, b)
	for _, shorter := range []bool{false, true} {
		timeout := f.limits.Lifetime * 2
		if shorter {
			timeout = f.limits.Lifetime / 2
		}
		ctx, stop := context.WithTimeout(t.Context(), timeout)
		left, doneA, err := p.ExportContext(ctx, a, f.a)
		require.NoError(t, err)
		right, doneB, err := q.ImportContext(ctx, b, f.b)
		require.NoError(t, err)
		for _, c := range []struct{ admission, work context.Context }{
			{a.outbound.lease.ctx, left}, {b.inbound.lease.ctx, right},
		} {
			want, ok := c.admission.Deadline()
			require.True(t, ok)
			if shorter {
				want, ok = ctx.Deadline()
				require.True(t, ok)
			}
			got, ok := c.work.Deadline()
			require.True(t, ok)
			require.Equal(t, want, got)
		}
		if shorter {
			stop()
		} else {
			doneA()
			require.NoError(t, right.Err())
			doneB()
		}
		require.ErrorIs(t, left.Err(), context.Canceled)
		require.ErrorIs(t, right.Err(), context.Canceled)
		doneA()
		doneB()
		stop()
		require.NoError(t, a.outbound.lease.ctx.Err())
		require.NoError(t, b.inbound.lease.ctx.Err())
	}
	left, doneA, err := p.ExportContext(t.Context(), a, f.a)
	require.NoError(t, err)
	defer doneA()
	right, doneB, err := q.ImportContext(t.Context(), b, f.b)
	require.NoError(t, err)
	defer doneB()
	require.NoError(t, a.Close())
	require.NoError(t, b.Close())
	for _, c := range []context.Context{left, right} {
		select {
		case <-c.Done():
			require.ErrorIs(t, c.Err(), context.Canceled)
		case <-time.After(time.Second):
			t.Fatal("loader retained a closed session")
		}
	}
	_, _, err = p.ExportContext(t.Context(), a, f.a)
	require.ErrorIs(t, err, ErrPeer)
	_, _, err = q.ImportContext(t.Context(), b, f.b)
	require.ErrorIs(t, err, ErrPeer)
}

func TestLoaderContextRefusesForeignAndCanceled(t *testing.T) {
	ctx := t.Context()
	f := newPair(t)
	a, b := f.connect(t, ctx)
	p, q := readyLinks(t, f, a, b)
	g := newPair(t)
	c, d := g.connect(t, ctx)
	canceled, stop := context.WithCancel(ctx)
	stop()
	refused := func(work context.Context, cancel context.CancelFunc, err error) {
		t.Helper()
		require.Nil(t, work)
		require.Nil(t, cancel)
		require.ErrorIs(t, err, ErrPeer)
	}
	refused(SenderLink{}.ExportContext(ctx, a, f.a))
	refused(ReceiverLink{}.ImportContext(ctx, b, f.b))
	refused(p.ExportContext(ctx, c, g.a))
	refused(q.ImportContext(ctx, d, g.b))
	refused(p.ExportContext(ctx, a, g.a))
	refused(q.ImportContext(ctx, b, g.b))
	refused(p.ExportContext(canceled, a, f.a))
	refused(q.ImportContext(canceled, b, f.b))
	require.Nil(t, a.outbound.pipesPrepared)
	require.Nil(t, b.inbound.pipesPrepared)
	require.False(t, a.outbound.runBound.Load())
	require.False(t, b.inbound.runBound.Load())
	require.NoError(t, a.outbound.lease.ctx.Err())
	require.NoError(t, b.inbound.lease.ctx.Err())
}

func TestLoaderContextCannotRestartDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		life, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		s := &session{lease: &admission{ctx: life}}
		time.Sleep(59 * time.Second)
		work, done, err := s.loaderContext(t.Context())
		require.NoError(t, err)
		defer done()
		require.NoError(t, work.Err())
		time.Sleep(time.Second)
		synctest.Wait()
		require.Error(t, work.Err())
		_, _, err = s.loaderContext(t.Context())
		require.ErrorIs(t, err, ErrPeer)
		s.lease.ctx = context.Background()
		_, _, err = s.loaderContext(t.Context())
		require.ErrorIs(t, err, ErrPeer)
	})
}
