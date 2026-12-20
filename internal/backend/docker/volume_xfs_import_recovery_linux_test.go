package docker

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
)

func TestRecordedStageRejectsBeforeOpeningFiles(t *testing.T) {
	fixture := planCase(t)
	plan, err := fixture.layout()
	require.NoError(t, err)
	scope := fixture.scope(t)
	rejected := errors.New("backend no longer current")
	var calls []string
	v := storageInspection{
		stageManager: new(xfsVolumeManager),
		stillLocal: func(ctx context.Context) error {
			calls = append(calls, "local")
			return ctx.Err()
		},
		currentMember: func(context.Context, shared.RecordedImport) (migration.Transfer, error) {
			calls = append(calls, "journal")
			return scope, nil
		},
		refreshBackend: func(context.Context) error {
			calls = append(calls, "refresh")
			return rejected
		},
		compareMember: func(context.Context, shared.RecordedImport, shared.RecordedStageFacts) error {
			t.Fatal("inspected files without custody")
			return nil
		},
	}
	// An ignored booking error must not let even a valid plan get
	// as far as a backend refresh or storage lookup.
	store := new(shared.RetentionStore)
	record, err := store.RecordedRetainedImport(t.Context(), shared.DestinationReservation{}, 1)
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	require.Zero(t, record)
	denied := v
	denied.currentMember = store.CheckRecordedImport
	require.ErrorIs(t, denied.checkRecordedStage(t.Context(), plan, record), shared.ErrTransferConflict)
	require.Equal(t, []string{"local"}, calls)
	calls = nil
	type nilContext struct{ context.Context }
	for _, invalid := range []context.Context{nil, (*nilContext)(nil)} {
		require.ErrorIs(t, v.checkRecordedStage(invalid, plan, record), errImportSetup)
	}
	for _, remove := range []func(*storageInspection){
		func(w *storageInspection) { w.stageManager = nil },
		func(w *storageInspection) { w.stillLocal = nil },
		func(w *storageInspection) { w.currentMember = nil },
		func(w *storageInspection) { w.refreshBackend = nil },
		func(w *storageInspection) { w.compareMember = nil },
	} {
		incomplete := v
		remove(&incomplete)
		require.ErrorIs(t, incomplete.checkRecordedStage(t.Context(), plan, record), errImportSetup)
	}
	require.Empty(t, calls)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, v.checkRecordedStage(ctx, plan, record), context.Canceled)
	require.Equal(t, []string{"local"}, calls)
	calls = nil
	require.ErrorIs(t, v.checkRecordedStage(t.Context(), transferPlan{}, record), shared.ErrTransferConflict)
	require.Equal(t, []string{"local", "journal"}, calls)
	calls = nil
	require.ErrorIs(t, v.checkRecordedStage(t.Context(), plan, record), rejected)
	require.Equal(t, []string{"local", "journal", "refresh"}, calls)
}
