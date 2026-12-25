package docker

import (
	"context"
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
	if util.IsNilInterface(caller) || (shutdown != nil && util.IsNilInterface(shutdown)) || local == nil || use == nil {
		return none, shared.ErrTransferConflict
	}
	work, cancel := context.WithCancel(caller)
	defer cancel()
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
	result, err := func() (R, error) {
		if shutdown != nil {
			detach := context.AfterFunc(shutdown, cancel)
			defer detach()
		}
		if err := check(); err != nil {
			return none, err
		}
		return use(work)
	}()
	if err != nil {
		return none, err
	}
	if err := check(); err != nil {
		return none, err
	}
	return result, nil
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
