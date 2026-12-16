package docker

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
)

func TestSourceInspectionRequiresLiveBinding(t *testing.T) {
	ctx := t.Context()
	var calls int
	fail := func(context.Context) error { calls++; return nil }
	r := &retainedCheck{sourceObservation: &heldExport{}, sourceLocal: fail, refreshSource: fail}
	for _, v := range []pinnedExport{{}, {exportCheck: r}} {
		require.ErrorIs(t, v.CheckRetainedExport(ctx, shared.SourcePin{}), errExportStorage)
	}
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, r.inspectRetainedFiles(stopped), context.Canceled)
	r.finishInspection()
	r.finishInspection()
	require.ErrorIs(t, r.inspectRetainedFiles(ctx), errExportStorage)
	require.ErrorIs(t, (*retainedCheck)(nil).inspectRetainedFiles(ctx), errExportStorage)
	require.ErrorIs(t, (&retainedCheck{sourceLocal: fail}).inspectRetainedFiles(ctx), errExportStorage)
	require.ErrorIs(t, (&retainedCheck{refreshSource: fail}).inspectRetainedFiles(ctx), errExportStorage)
	deliver := func(pinnedExport) error { calls++; return nil }
	require.ErrorIs(t, (heldExport{}).withSourcePin(ctx, sourceSurvey{}, fail, deliver), errExportStorage)
	require.Zero(t, calls)
}
