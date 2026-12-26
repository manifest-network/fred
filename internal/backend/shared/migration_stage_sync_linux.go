package shared

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/manifest-network/fred/internal/util"
)

// StageSync lets the storage owner check the compared reader between
// barriers. It has no handles and cannot produce a durability receipt.
type StageSync struct{ syncLoan *stageSyncLoan }

type stageSyncLoan struct {
	loanLock      sync.Mutex
	loanClosing   atomic.Bool
	checkCompared func(StagePin) error
}

// CheckStageSync always uses the comparison's original mutation context.
// The owner checks storage independently under its own file lock.
func (s StageSync) CheckStageSync(pin StagePin) error {
	l := s.syncLoan
	if l == nil {
		return ErrTransferConflict
	}
	l.loanLock.Lock()
	defer l.loanLock.Unlock()
	check := l.checkCompared
	l.checkCompared = nil
	if check == nil || l.loanClosing.Load() {
		return ErrTransferConflict
	}
	if err := check(pin); err != nil {
		return err
	}
	if l.loanClosing.Load() {
		return ErrTransferConflict
	}
	l.checkCompared = check
	return nil
}

func (l *stageSyncLoan) retireSyncLoan() error {
	l.loanClosing.Store(true)
	l.loanLock.Lock()
	defer l.loanLock.Unlock()
	if l.checkCompared == nil {
		return ErrTransferConflict
	}
	l.checkCompared = nil
	return nil
}

// Copies of the comparison share one opportunity. Join any in-flight
// borrow before leaving the receiver, even when the action panics.
type stageSyncWindow struct {
	windowLock    sync.Mutex
	windowClosing atomic.Bool
	windowPin     StagePin
	syncAttempted bool
	syncFailure   error
}

func (w *stageSyncWindow) closeSyncWindow(stop context.CancelFunc) error {
	// A racing action invalidates the result. Revoke its work before
	// joining, while the receiver still owns the exclusive borrow.
	uncontended := w.windowLock.TryLock()
	w.windowClosing.Store(true)
	if !uncontended {
		if stop != nil {
			stop()
		}
		w.windowLock.Lock()
		w.syncFailure = ErrTransferConflict
	}
	defer w.windowLock.Unlock()
	var zero StagePin
	w.windowPin = zero
	return w.syncFailure
}

// WithStageSync spends the matched opportunity even on failure. A
// successful action supplies no evidence of the filesystem operations.
// The storage owner still owes those operations and its own postcheck.
func (r ReceivedStage) WithStageSync(pin StagePin, action func(StageSync) error) error {
	a := r.receivedOpening
	var zero StagePin
	if a == nil || action == nil || pin == zero || util.IsNilInterface(r.receivedStep) {
		return ErrTransferConflict
	}
	w := &a.syncWindow
	if !w.windowLock.TryLock() {
		return ErrTransferBusy
	}
	defer w.windowLock.Unlock()
	if w.windowClosing.Load() || w.windowPin != pin {
		return ErrTransferConflict
	}
	if w.syncAttempted {
		return ErrTransferBusy
	}
	w.syncAttempted = true
	w.syncFailure = ErrTransferConflict
	loan := &stageSyncLoan{checkCompared: func(want StagePin) error {
		if pin != want || w.windowClosing.Load() {
			return ErrTransferConflict
		}
		return r.checkSyncOwner()
	}}
	var retired error
	err := func() error {
		defer func() { retired = loan.retireSyncLoan() }()
		permit := StageSync{syncLoan: loan}
		if err := permit.CheckStageSync(pin); err != nil {
			return err
		}
		return action(permit)
	}()
	if err != nil {
		return err
	}
	if retired != nil || w.windowClosing.Load() {
		return ErrTransferConflict
	}
	if err := r.checkSyncOwner(); err != nil {
		return err
	}
	if w.windowClosing.Load() {
		return ErrTransferConflict
	}
	w.syncFailure = nil
	return nil
}

// The journal lock and the domain checks may block. Never call the
// storage owner under either lock.
func (r ReceivedStage) checkSyncOwner() error {
	a := r.receivedOpening
	// A detached adapter can outlive either original owner. Checking
	// the derived work alone would also miss delayed cancellation.
	live := func() error {
		if err := checkClaimContext(r.receivedStep); err != nil {
			return err
		}
		if err := a.receiverOwner.checkAttachment(r.receivedWork); err != nil {
			return err
		}
		return checkAdapterReturn(a.receiveContext, r.receivedUntil)
	}
	if err := live(); err != nil {
		return err
	}
	_, err := a.receiverOwner.journalOwner.confirmReader(r.receivedDomain)
	if stopped := live(); stopped != nil {
		return stopped
	}
	return err
}
