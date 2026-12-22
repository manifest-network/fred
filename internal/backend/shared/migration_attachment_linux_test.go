package shared

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

type checkedStageFixture struct {
	want                         StagePin
	emptyChecks, deliveredChecks int
	stop                         error
}

func (f *checkedStageFixture) CheckEmptyImport(_ context.Context, pin StagePin) error {
	f.emptyChecks++
	if pin != f.want {
		return ErrTransferConflict
	}
	return f.stop
}

func (f *checkedStageFixture) CheckDeliveredImport(_ context.Context, pin StagePin) error {
	f.deliveredChecks++
	if pin != f.want {
		return ErrTransferConflict
	}
	return f.stop
}

func TestZeroStageCannotReachStorage(t *testing.T) {
	var guard StageGuard
	zero, err := guard.PinStage(nil, migration.Transfer{}, 0, nil, nil, volumetree.Bindings{})
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, zero)
	var launch importLaunch
	watch := &checkedStageFixture{}
	for _, fixture := range []struct {
		pin     StagePin
		receipt StageReceipt
	}{
		{}, {pin: StagePin{pinnedSetup: &setupBinding{}}},
		{pin: StagePin{pinnedSetup: &setupBinding{setupOrigin: &launch}}, receipt: StageReceipt{completedSetup: &launch}},
	} {
		for _, ctx := range []context.Context{nil, t.Context()} {
			attached, err := launch.attachStorage(ctx, ctx, fixture.receipt, fixture.pin, watch)
			require.ErrorIs(t, err, ErrTransferConflict)
			require.Zero(t, attached)
		}
	}
	require.Zero(t, watch.emptyChecks)
	require.Zero(t, watch.deliveredChecks)
}

func TestImportReturnNeedsOriginalReaderBeforeStorage(t *testing.T) {
	var x worker.Exclusive
	var proof worker.ImportReturn
	var stage attachedImport
	observed, err := stage.checkImportReturn(t.Context(), x, proof)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, observed)
	stage.checkStorage = func(context.Context, worker.StagePhase) error {
		t.Fatal("an empty worker receipt reached storage")
		return nil
	}
	observed, err = stage.checkImportReturn(t.Context(), x, proof)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, observed)
	stage.attachmentCaller = t.Context()
	observed, err = stage.checkImportReturn(t.Context(), x, proof)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, observed)
	stage.journalOwner.preparedLaunch.launchGuard.domainContext = &workerLifetime{ctx: t.Context()}
	observed, err = stage.checkImportReturn(t.Context(), x, proof)
	require.ErrorIs(t, err, ErrTransferBusy)
	require.Zero(t, observed)
}
