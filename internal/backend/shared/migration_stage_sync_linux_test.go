package shared

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStageSyncReceipt(t *testing.T) {
	for _, other := range []any{ReceivedStage{}, StageSync{}, ComparedStage{}, StageReceipt{}} {
		require.False(t, reflect.TypeOf(other).ConvertibleTo(reflect.TypeOf(SyncedStage{})))
	}
	var omitted stageSyncWindow
	require.Nil(t, omitted.closeSyncWindow(nil))
	issued := new(ReceivedStage)
	w := stageSyncWindow{issuedSync: issued, syncAttempted: true}
	require.Same(t, issued, w.closeSyncWindow(nil))
	require.Nil(t, w.closeSyncWindow(nil))

	// A result left by an overlapping callback is never usable.
	busy := stageSyncWindow{syncAttempted: true}
	busy.windowLock.Lock()
	done := make(chan *ReceivedStage, 1)
	go func() { done <- busy.closeSyncWindow(nil) }()
	require.Eventually(t, busy.windowClosing.Load, 3*time.Second, time.Millisecond)
	require.Empty(t, done)
	busy.issuedSync = issued
	busy.windowLock.Unlock()
	require.Nil(t, <-done)
}

func refusedSync(t *testing.T, stage ReceivedStage, pin StagePin, action func(StageSync) error, want error) {
	t.Helper()
	got, err := stage.WithStageSync(pin, action)
	require.ErrorIs(t, err, want)
	require.Zero(t, got)
}

func TestStageSyncRejectsDetachedChecks(t *testing.T) {
	pin := StagePin{pinnedSetup: new(setupBinding)}
	unexpected := func(StageSync) error { t.Fatal("unexpected storage action"); return nil }
	require.ErrorIs(t, (StageSync{}).CheckStageSync(pin), ErrTransferConflict)
	refusedSync(t, (ReceivedStage{}), pin, unexpected, ErrTransferConflict)
	bound, cancel := context.WithCancel(t.Context())
	cancel()
	a := new(receiveOpening)
	a.syncWindow.windowPin = pin
	type nilStep struct{ context.Context }
	var missing *nilStep
	r := ReceivedStage{receivedOpening: a, receivedStep: missing}
	refusedSync(t, r, pin, unexpected, ErrTransferConflict)
	r.receivedStep = bound
	refusedSync(t, r, pin, nil, ErrTransferConflict)
	refusedSync(t, r, StagePin{}, unexpected, ErrTransferConflict)
	refusedSync(t, r, StagePin{pinnedSetup: new(setupBinding)}, unexpected, ErrTransferConflict)
	refusedSync(t, r, pin, unexpected, context.Canceled)
	refusedSync(t, r, pin, unexpected, ErrTransferBusy)
	require.Nil(t, a.syncWindow.closeSyncWindow(nil))
	refusedSync(t, r, pin, unexpected, ErrTransferConflict)
}

func TestStageSyncRetirement(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	permit := StageSync{syncLoan: &stageSyncLoan{checkCompared: func(StagePin) error {
		close(entered)
		<-release
		return nil
	}}}
	checked, retired := make(chan error, 1), make(chan error, 1)
	go func() { checked <- permit.CheckStageSync(StagePin{}) }()
	<-entered
	go func() { retired <- permit.syncLoan.retireSyncLoan() }()
	require.Eventually(t, permit.syncLoan.loanClosing.Load, 3*time.Second, time.Millisecond)
	require.Empty(t, retired)
	close(release)
	require.ErrorIs(t, <-checked, ErrTransferConflict)
	require.ErrorIs(t, <-retired, ErrTransferConflict)
	require.ErrorIs(t, permit.CheckStageSync(StagePin{}), ErrTransferConflict)
}

func TestStageSyncPanicEndsCheck(t *testing.T) {
	permit := StageSync{syncLoan: &stageSyncLoan{checkCompared: func(StagePin) error { panic("failed check") }}}
	require.Panics(t, func() { _ = permit.CheckStageSync(StagePin{}) })
	require.ErrorIs(t, permit.CheckStageSync(StagePin{}), ErrTransferConflict)
	require.ErrorIs(t, permit.syncLoan.retireSyncLoan(), ErrTransferConflict)
}

func TestStageSyncCloseCancelsBeforeJoin(t *testing.T) {
	work, stop := context.WithCancel(t.Context())
	defer stop()
	var clean stageSyncWindow
	require.Nil(t, clean.closeSyncWindow(stop))
	require.NoError(t, work.Err())

	pin := StagePin{pinnedSetup: new(setupBinding)}
	active := stageSyncWindow{windowPin: pin}
	active.windowLock.Lock()
	done := make(chan *ReceivedStage, 1)
	go func() { done <- active.closeSyncWindow(stop) }()
	select {
	case <-work.Done():
	case <-time.After(3 * time.Second):
		active.windowLock.Unlock()
		<-done
		t.Fatal("sync window waited for an active borrow without canceling work")
	}
	closing := active.windowClosing.Load()
	stillHeld := active.windowPin == pin
	active.windowLock.Unlock()
	require.Nil(t, <-done)
	require.True(t, closing)
	require.True(t, stillHeld)
	require.Zero(t, active.windowPin)
	require.ErrorIs(t, work.Err(), context.Canceled)
}
