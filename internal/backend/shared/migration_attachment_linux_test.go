package shared

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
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

func (f *checkedStageFixture) HoldDeliveredImport(ctx context.Context, pin StagePin) (func(), error) {
	if err := f.CheckDeliveredImport(ctx, pin); err != nil {
		return nil, err
	}
	return func() {}, nil
}

func TestZeroStageCannotReachStorage(t *testing.T) {
	var guard StageGuard
	zero, err := guard.PinStage(nil, migration.Transfer{}, 0, nil, nil, StageLayout{})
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

func TestStageLayoutUsesOriginalBookingAndPrefix(t *testing.T) {
	for _, tc := range []struct {
		volume, durable, limit int
		project                uint32
		fits                   bool
	}{
		{1, 1, 3, 17, true}, // two services are ephemeral
		{1, 3, 3, 17, true},
		{2, 3, 3, 17, true},
		{3, 3, 3, 17, true},
		{2, 2, 3, 17, false}, // first receipt fixed the count at three
		{2, 3, 2, 17, false},
		{3, 2, 2, 17, false},
		{1, 4, 3, 17, false},
		{1, 0, 1, 17, false},
		{0, 1, 1, 17, false},
		{1, 1, 1, 0, false},
		{1, 1, 1, math.MaxUint32, false},
		{1, 1, backend.MaxOperationQuantity + 1, 17, false},
	} {
		layout := StageLayout{Durable: tc.durable, ProjectID: tc.project}
		require.Equal(t, tc.fits, layout.coversInstance(migration.Transfer{Volume: tc.volume}, tc.limit), "%+v", tc)
	}
}
