package docker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
)

func TestSourceInspectionRequiresLiveBinding(t *testing.T) {
	ctx := t.Context()
	var calls int
	fail := func(context.Context) error { calls++; return nil }
	var absent pinnedExport
	require.ErrorIs(t, absent.CheckRetainedExport(ctx, shared.SourcePin{}), errExportStorage)
	unbound := &retainedCheck{sourceObservation: &heldExport{}, sourceLocal: fail, refreshSource: fail}
	view := pinnedExport{exportCheck: unbound}
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	type nilContext struct{ context.Context }
	for _, c := range []context.Context{ctx, stopped, nil, (*nilContext)(nil)} {
		require.ErrorIs(t, view.CheckRetainedExport(c, shared.SourcePin{}), errExportStorage)
		require.False(t, unbound.inspectionClosing.Load())
	}
	require.NoError(t, unbound.finishInspection())
	for _, nilCtx := range []context.Context{nil, (*nilContext)(nil)} {
		rNil := &retainedCheck{sourceObservation: &heldExport{}, sourceLocal: fail, refreshSource: fail}
		require.ErrorIs(t, rNil.inspectRetainedFiles(nilCtx, shared.SourcePin{}), errExportStorage)
		require.ErrorIs(t, rNil.inspectRetainedFiles(ctx, shared.SourcePin{}), errExportStorage)
		require.ErrorIs(t, rNil.finishInspection(), errExportStorage)
	}

	r := &retainedCheck{sourceObservation: &heldExport{}, sourceLocal: fail, refreshSource: fail}
	require.ErrorIs(t, r.inspectRetainedFiles(stopped, shared.SourcePin{}), context.Canceled)
	require.ErrorIs(t, r.inspectRetainedFiles(ctx, shared.SourcePin{}), errExportStorage)
	require.ErrorIs(t, r.finishInspection(), errExportStorage)

	live := &retainedCheck{sourceObservation: &heldExport{}, sourceLocal: fail, refreshSource: fail}
	require.NoError(t, live.finishInspection())
	require.ErrorIs(t, live.finishInspection(), errExportStorage)
	require.ErrorIs(t, live.inspectRetainedFiles(ctx, shared.SourcePin{}), errExportStorage)

	require.ErrorIs(t, (*retainedCheck)(nil).finishInspection(), errExportStorage)
	require.ErrorIs(t, (*retainedCheck)(nil).inspectRetainedFiles(ctx, shared.SourcePin{}), errExportStorage)
	require.ErrorIs(t, (&retainedCheck{sourceLocal: fail}).inspectRetainedFiles(ctx, shared.SourcePin{}), errExportStorage)
	require.ErrorIs(t, (&retainedCheck{refreshSource: fail}).inspectRetainedFiles(ctx, shared.SourcePin{}), errExportStorage)
	deliver := func(shared.SourcePin, pinnedExport) error { calls++; return nil }
	require.ErrorIs(t, (heldExport{}).withSourcePin(ctx, sourceSurvey{}, fail, deliver), errExportStorage)
	require.Zero(t, calls)
}

func TestSourceInspectionRetiresOnFailureAndPanic(t *testing.T) {
	ctx := t.Context()
	lost := errors.New("storage lost")
	for _, tc := range []struct {
		name      string
		failLocal bool
		doPanic   bool
	}{
		{name: "local error", failLocal: true},
		{name: "refresh error", failLocal: false},
		{name: "local panic", failLocal: true, doPanic: true},
		{name: "refresh panic", failLocal: false, doPanic: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var localCalls, refreshCalls int
			local := func(context.Context) error {
				localCalls++
				if tc.failLocal {
					if tc.doPanic {
						panic("local failed")
					}
					return lost
				}
				return nil
			}
			refresh := func(context.Context) error {
				refreshCalls++
				if !tc.failLocal {
					if tc.doPanic {
						panic("refresh failed")
					}
					return lost
				}
				return nil
			}
			r := &retainedCheck{sourceObservation: &heldExport{}, sourceLocal: local, refreshSource: refresh}
			if tc.doPanic {
				require.Panics(t, func() { _ = r.inspectRetainedFiles(ctx, shared.SourcePin{}) })
			} else {
				require.ErrorIs(t, r.inspectRetainedFiles(ctx, shared.SourcePin{}), lost)
			}
			wantLocal, wantRefresh := localCalls, refreshCalls
			// A copied handle must never retry after a failed or panicked check.
			require.ErrorIs(t, r.inspectRetainedFiles(ctx, shared.SourcePin{}), errExportStorage)
			require.Equal(t, wantLocal, localCalls)
			require.Equal(t, wantRefresh, refreshCalls)
			require.ErrorIs(t, r.finishInspection(), errExportStorage)
		})
	}
}

func TestSourceInspectionBlocksNewChecksWhileClosing(t *testing.T) {
	limited, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	pending, ended := make(chan error, 1), make(chan error, 1)
	var localCalls, refreshCalls atomic.Int32
	r := &retainedCheck{
		sourceObservation: &heldExport{},
		sourceLocal: func(ctx context.Context) error {
			localCalls.Add(1)
			return ctx.Err()
		},
		refreshSource: func(ctx context.Context) error {
			refreshCalls.Add(1)
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	go func() { pending <- r.inspectRetainedFiles(limited, shared.SourcePin{}) }()
	select {
	case <-entered:
	case <-limited.Done():
		t.Fatal("check did not enter")
	}
	require.False(t, r.inspectionLock.TryLock())
	go func() { ended <- r.finishInspection() }()
	require.Eventually(t, r.inspectionClosing.Load, 3*time.Second, time.Millisecond)
	require.Empty(t, ended)
	// New checks must fail immediately without waiting on inspectionLock.
	require.ErrorIs(t, r.inspectRetainedFiles(limited, shared.SourcePin{}), errExportStorage)
	require.Equal(t, int32(1), localCalls.Load())
	require.Equal(t, int32(1), refreshCalls.Load())
	close(release)
	require.ErrorIs(t, <-pending, errExportStorage)
	select {
	case err := <-ended:
		require.ErrorIs(t, err, errExportStorage)
	case <-limited.Done():
		t.Fatal("check failed to drain")
	}
	require.ErrorIs(t, r.inspectRetainedFiles(limited, shared.SourcePin{}), errExportStorage)
	require.Equal(t, int32(1), localCalls.Load())
	require.Equal(t, int32(1), refreshCalls.Load())
}
