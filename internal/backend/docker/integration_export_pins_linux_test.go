//go:build integration

package docker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/testutil"
)

// Exercise the XFS callback below the opaque shared pin. Authority
// checks on the pin itself run with the paired sessions in shared.
func TestIntegration_XFS_ExportInspection(t *testing.T) {
	f := makeExportDisk(t, testutil.SetupXFSLoopback(t))
	ctx := t.Context()
	require.NoError(t, f.inspect(ctx, context.Context.Err, func(h heldExport) error {
		refused := func(context.Context) error { t.Fatal("unbound owner reached backend"); return nil }
		fail := func(shared.SourcePin, pinnedExport) error { t.Fatal("unbound owner reached caller"); return nil }
		q := sourceSurvey{surveyBackend: context.Context.Err, surveyTransfer: f.scope}
		require.ErrorIs(t, h.withSourcePin(ctx, q, refused, fail), shared.ErrTransferConflict)
		q.surveyTransfer.Volume++
		q.surveyBackend = refused
		require.ErrorIs(t, h.withSourcePin(ctx, q, refused, fail), errExportStorage)

		lost := errors.New("storage lost")
		for _, at := range []int{1, 2, 3, 0} {
			calls := 0
			live := func(context.Context) error {
				calls++
				if calls == at {
					return lost
				}
				return nil
			}
			r := &retainedCheck{sourceObservation: &h, sourceLocal: live, refreshSource: live}
			err := r.inspectRetainedFiles(ctx, shared.SourcePin{}, false)
			if at > 0 {
				require.ErrorIs(t, err, lost)
				require.Equal(t, at, calls)
				require.ErrorIs(t, r.inspectRetainedFiles(ctx, shared.SourcePin{}, false), errExportStorage)
				require.Equal(t, at, calls)
				require.ErrorIs(t, r.finishInspection(), errExportStorage)
			} else {
				require.NoError(t, err)
				require.Equal(t, 3, calls)
				require.NoError(t, r.inspectRetainedFiles(ctx, shared.SourcePin{}, false))
				require.Equal(t, 6, calls)
				require.NoError(t, r.finishInspection())
			}
			wantCalls := calls
			require.ErrorIs(t, r.inspectRetainedFiles(ctx, shared.SourcePin{}, false), errExportStorage)
			require.Equal(t, wantCalls, calls)
		}

		// Closing a copied inspection must block new checks before waiting
		// for a check that already entered, fail the overlapping check, and
		// forbid all subsequent checks before refreshing.
		limited, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		entered, release := make(chan struct{}), make(chan struct{})
		pending, ended := make(chan error, 1), make(chan error, 1)
		r := &retainedCheck{sourceObservation: &h, sourceLocal: context.Context.Err, refreshSource: func(ctx context.Context) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}}
		go func() { pending <- r.inspectRetainedFiles(limited, shared.SourcePin{}, false) }()
		select {
		case <-entered:
		case <-limited.Done():
			t.Fatal("check did not enter")
		}
		require.False(t, r.inspectionLock.TryLock())
		go func() { ended <- r.finishInspection() }()
		require.Eventually(t, r.inspectionClosing.Load, 3*time.Second, time.Millisecond)
		require.Empty(t, ended)
		require.ErrorIs(t, r.inspectRetainedFiles(limited, shared.SourcePin{}, false), errExportStorage)
		close(release)
		require.ErrorIs(t, <-pending, errExportStorage)
		select {
		case err := <-ended:
			require.ErrorIs(t, err, errExportStorage)
		case <-limited.Done():
			t.Fatal("check failed to drain")
		}
		require.ErrorIs(t, r.inspectRetainedFiles(ctx, shared.SourcePin{}, false), errExportStorage)

		// Keeping the same directory and original marker descriptors open is
		// insufficient after a replacement at the project marker's name.
		r2 := &retainedCheck{sourceObservation: &h, sourceLocal: context.Context.Err, refreshSource: context.Context.Err}
		defer func() { _ = r2.finishInspection() }()
		marker := filepath.Join(f.manager.HostPath(f.names[0].value()), volumetree.ProjectMarker)
		contents, err := os.ReadFile(marker)
		require.NoError(t, err)
		require.NoError(t, os.Rename(marker, marker+".previous"))
		require.NoError(t, os.WriteFile(marker, contents, 0600))
		require.Error(t, r2.inspectRetainedFiles(ctx, shared.SourcePin{}, false))
		require.ErrorIs(t, r2.inspectRetainedFiles(ctx, shared.SourcePin{}, false), errExportStorage)
		require.ErrorIs(t, r2.finishInspection(), errExportStorage)
		return nil
	}))
}
