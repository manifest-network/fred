package docker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/util"
)

// Keep shutdown cancellation attached beyond the individual mutation
// steps. A successful adapter must have completed journal confirmation
// and storage cleanup before the last local authority check. Never return
// a partially constructed result alongside an error.
func withAdapterLifetime[R shared.PublishedSource | shared.ComparedStage](
	caller, shutdown context.Context, local func(context.Context) error, use func(context.Context) (R, error),
) (R, error) {
	var none R
	if use == nil {
		return none, shared.ErrTransferConflict
	}
	var result R
	err := withAdapterScope(caller, shutdown, local, func(work context.Context) error {
		var err error
		result, err = use(work)
		return err
	})
	if err != nil {
		return none, err
	}
	return result, nil
}

// adapterWork keeps the worker wake-up and its original owners together.
// AfterFunc delivery may lag behind either owner. A journal check after
// a storage wait must see a cancellation even during that interval.
type adapterWork struct {
	context.Context
	caller, shutdown context.Context
	cancel           context.CancelCauseFunc
	timeout          error
}

func (w *adapterWork) Err() error {
	err := w.Context.Err()
	if err == nil {
		// Close Done before exposing an error. WithCancelCause records
		// the winner exactly once, including for concurrent Err calls.
		switch status := checkAdapterLifetime(w.caller, w.shutdown); {
		case status == nil:
			return nil
		case errors.Is(status, context.DeadlineExceeded):
			w.cancel(w.timeout)
		default:
			w.cancel(context.Canceled)
		}
		err = w.Context.Err()
	}
	// Only our own elapsed deadline is a timeout. An explicit caller
	// cancellation can itself have DeadlineExceeded as its cause.
	if err == context.Canceled && context.Cause(w.Context) == w.timeout {
		return context.DeadlineExceeded
	}
	return err
}

// The storage owner closes its pins before the final authority check.
func withAdapterScope(caller, shutdown context.Context, local, use func(context.Context) error) error {
	if util.IsNilInterface(caller) || (shutdown != nil && util.IsNilInterface(shutdown)) || local == nil || use == nil {
		return shared.ErrTransferConflict
	}
	linked, cancel := context.WithCancelCause(caller)
	stop := func() { cancel(context.Canceled) }
	defer stop()
	work := &adapterWork{Context: linked, caller: caller, shutdown: shutdown, cancel: cancel,
		timeout: fmt.Errorf("adapter caller: %w", context.DeadlineExceeded)}
	check := func() error {
		if err := checkAdapterLifetime(caller, shutdown); err != nil {
			return err
		}
		if err := local(work); err != nil {
			return err
		}
		// The storage owner can block. A parent notification may still be
		// queued when it returns, including after detaching from shutdown.
		if err := checkAdapterLifetime(caller, shutdown); err != nil {
			return err
		}
		return work.Err()
	}
	err := func() error {
		if shutdown != nil {
			detach := context.AfterFunc(shutdown, stop)
			defer detach()
		}
		if err := check(); err != nil {
			return err
		}
		return use(work)
	}()
	if err != nil {
		return err
	}
	return check()
}

// The caller and backend are independent cancellation sources. A passed
// deadline also closes the window before its timer goroutine runs.
func checkAdapterLifetime(caller, shutdown context.Context) error {
	if err := caller.Err(); err != nil {
		return err
	}
	if by, ok := caller.Deadline(); ok && !time.Now().Before(by) {
		return context.DeadlineExceeded
	}
	if shutdown != nil {
		if shutdown.Err() != nil {
			return shared.ErrTransferConflict
		}
		if by, ok := shutdown.Deadline(); ok && !time.Now().Before(by) {
			return shared.ErrTransferConflict
		}
	}
	return nil
}
