package shared

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStageSyncRejectsDetachedChecks(t *testing.T) {
	pin := StagePin{pinnedSetup: new(setupBinding)}
	unexpected := func(StageSync) error { t.Fatal("unexpected storage action"); return nil }
	require.ErrorIs(t, (StageSync{}).CheckStageSync(pin), ErrTransferConflict)
	require.ErrorIs(t, (ReceivedStage{}).WithStageSync(pin, unexpected), ErrTransferConflict)
	bound, cancel := context.WithCancel(t.Context())
	cancel()
	a := new(receiveOpening)
	a.syncWindow.windowPin = pin
	r := ReceivedStage{receivedOpening: a, receivedStep: bound}
	require.ErrorIs(t, r.WithStageSync(pin, nil), ErrTransferConflict)
	require.ErrorIs(t, r.WithStageSync(StagePin{}, unexpected), ErrTransferConflict)
	require.ErrorIs(t, r.WithStageSync(StagePin{pinnedSetup: new(setupBinding)}, unexpected), ErrTransferConflict)
	require.ErrorIs(t, r.WithStageSync(pin, unexpected), context.Canceled)
	require.ErrorIs(t, r.WithStageSync(pin, unexpected), ErrTransferBusy)
	require.ErrorIs(t, a.syncWindow.closeSyncWindow(a.stopReceive), ErrTransferConflict)
	require.ErrorIs(t, r.WithStageSync(pin, unexpected), ErrTransferConflict)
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
	require.NoError(t, clean.closeSyncWindow(stop))
	require.NoError(t, work.Err())

	pin := StagePin{pinnedSetup: new(setupBinding)}
	active := stageSyncWindow{windowPin: pin}
	active.windowLock.Lock()
	done := make(chan error, 1)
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
	require.ErrorIs(t, <-done, ErrTransferConflict)
	require.True(t, closing)
	require.True(t, stillHeld)
	require.Zero(t, active.windowPin)
	require.ErrorIs(t, work.Err(), context.Canceled)
}
