package docker

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
)

func TestPrivateSealRequiresBoundOwner(t *testing.T) {
	b, original := newBackendWithRetention(t)
	x := newXFSVolumeManager(t.TempDir(), "", 0, slog.Default())
	p, err := newImportPreparer(storageMutationOperations{backend: b, volumes: x})
	require.NoError(t, err)
	require.NotNil(t, p.sealPrivate)
	plan, err := planCase(t).layout()
	require.NoError(t, err)
	target := plannedReader{readerPlan: plan}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	p.importInspection.refreshBackend = func(context.Context) error {
		t.Fatal("unbound seal reached storage")
		return nil
	}
	type nilContext struct{ context.Context }
	refused := func(permit importPreparer, caller context.Context, want error) {
		t.Helper()
		got, err := permit.sealRecordedSet(caller, target)
		require.Zero(t, got)
		require.ErrorIs(t, err, want)
	}
	refused(p, nil, errImportSetup)
	refused(p, (*nilContext)(nil), errImportSetup)
	refused(p, context.WithoutCancel(ctx), shared.ErrTransferConflict)
	refused(p, passedAdapterDeadline{ctx}, context.DeadlineExceeded)
	invalid := p
	invalid.sealPrivate = nil
	refused(invalid, ctx, errImportSetup)
	invalid = p
	invalid.importInspection.stageJournal = nil
	refused(invalid, ctx, errImportSetup)
	invalid = p
	invalid.importShutdown = (*nilContext)(nil)
	refused(invalid, ctx, shared.ErrTransferConflict)
	// A different manager cannot inherit the storage owner's closure.
	invalid = p
	invalid.importInspection.stageManager = nil
	refused(invalid, ctx, errImportSetup)

	calls := 0
	p.sealPrivate = func(work context.Context, v *recordedStorage, _ plannedReader) (shared.PrivateImportSeal, error) {
		calls++
		require.NoError(t, v.stillLocal(work))
		return shared.PrivateImportSeal{}, nil
	}
	// A missing proof after a nil response is ambiguous, even when the
	// storage owner remains healthy.
	refused(p, ctx, shared.ErrImportSealUnknown)
	require.Equal(t, 1, calls)
	b.retentionStore = nil
	refused(p, ctx, shared.ErrTransferConflict)
	require.Equal(t, 1, calls)
	b.retentionStore = original
	cancel()
	refused(p, ctx, context.Canceled)
	require.Equal(t, 1, calls)
}

func TestPrivateSealEmptyReservations(t *testing.T) {
	for _, p := range []*privateImportSet{nil, {}} {
		checked, err := p.ReservePrivateSet(t.Context(), shared.PrivateInventory{})
		require.ErrorIs(t, err, errImportSetup)
		require.Zero(t, checked)
		checked, err = p.CheckPrivateSet(t.Context(), shared.PrivateInventory{})
		require.ErrorIs(t, err, errImportSetup)
		require.Zero(t, checked)
		result, err := p.ComparePrivateMember(t.Context(), shared.RecordedReader{})
		require.ErrorIs(t, err, errImportSetup)
		require.Zero(t, result)
	}
}
