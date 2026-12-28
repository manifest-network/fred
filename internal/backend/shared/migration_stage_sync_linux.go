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

// SyncedStage identifies the one successful storage callback in this
// opening. It still needs the storage postcheck and receiver return.
// It carries no permission to record progress or activate a volume.
type SyncedStage struct{ syncResult *ReceivedStage }

// Copies of the comparison share one opportunity. Join any in-flight
// borrow before leaving the receiver, even when the action panics.
type stageSyncWindow struct {
	windowLock    sync.Mutex
	windowClosing atomic.Bool
	windowPin     StagePin
	syncAttempted bool
	issuedSync    *ReceivedStage
}

// The adapter must return the very receipt issued by this window.
// Join a racing callback but never accept its result. A failure, panic
// or omitted sync leaves the window without an issued receipt.
func (w *stageSyncWindow) closeSyncWindow(stop context.CancelFunc) *ReceivedStage {
	uncontended := w.windowLock.TryLock()
	w.windowClosing.Store(true)
	if !uncontended {
		// Revoke work before joining while the receiver still owns the borrow.
		if stop != nil {
			stop()
		}
		w.windowLock.Lock()
	}
	defer w.windowLock.Unlock()
	issued := w.issuedSync
	w.issuedSync = nil
	var zero StagePin
	w.windowPin = zero
	if !uncontended {
		return nil
	}
	return issued
}

// WithStageSync spends the matched opportunity even on failure. A
// successful action supplies no evidence of the filesystem operations.
// The storage owner still owes those operations and its own postcheck.
func (r ReceivedStage) WithStageSync(pin StagePin, action func(StageSync) error) (SyncedStage, error) {
	var none SyncedStage
	a := r.receivedOpening
	var zero StagePin
	if a == nil || action == nil || pin == zero || util.IsNilInterface(r.receivedStep) {
		return none, ErrTransferConflict
	}
	w := &a.syncWindow
	if !w.windowLock.TryLock() {
		return none, ErrTransferBusy
	}
	defer w.windowLock.Unlock()
	if w.windowClosing.Load() || w.windowPin != pin {
		return none, ErrTransferConflict
	}
	if w.syncAttempted {
		return none, ErrTransferBusy
	}
	w.syncAttempted = true
	loan := &stageSyncLoan{checkCompared: func(want StagePin) error {
		if pin != want || w.windowClosing.Load() {
			return ErrTransferConflict
		}
		if err := r.checkSyncOwner(); err != nil {
			return err
		}
		// The window can close during the journal check, before
		// cancellation reaches the storage callback.
		if w.windowClosing.Load() {
			return ErrTransferConflict
		}
		return nil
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
		return none, err
	}
	if retired != nil || w.windowClosing.Load() {
		return none, ErrTransferConflict
	}
	if err := r.checkSyncOwner(); err != nil {
		return none, err
	}
	if w.windowClosing.Load() {
		return none, ErrTransferConflict
	}
	w.issuedSync = &r
	return SyncedStage{syncResult: w.issuedSync}, nil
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
