package docker

import (
	"context"
	"errors"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/util"
)

// Only the journal changes. The already sealed private set stays
// excluded. Keep both caller lifetimes and the backend identity in
// force across admission, readback and return from the storage owner.
func (p importPreparer) saveRecordedLayout(ctx context.Context, seal shared.PrivateImportSeal, layout shared.TransferLayout) (shared.ImportSnapshot, error) {
	var none, result shared.ImportSnapshot
	v := p.importInspection
	if util.IsNilInterface(ctx) || p.persistLayout == nil || v.refreshBackend == nil || v.stillLocal == nil {
		return none, errImportSetup
	}
	if _, ok := ctx.Deadline(); !ok {
		return none, shared.ErrTransferConflict
	}
	// Only the in-memory ownership check belongs after detachment.
	// Both daemon refreshes may wait on work.Done(). Keep the shutdown
	// link live through those waits and sample the original owners even
	// when their cancellation callbacks have not run yet.
	err := withAdapterScope(ctx, p.importShutdown, v.stillLocal, func(work context.Context) error {
		check := func(guard func(context.Context) error) error {
			if err := checkAdapterLifetime(ctx, p.importShutdown); err != nil {
				return err
			}
			err := guard(work)
			if ended := checkAdapterLifetime(ctx, p.importShutdown); ended != nil {
				return errors.Join(ended, err)
			}
			return err
		}
		if err := check(v.refreshBackend); err != nil {
			return err
		}
		if err := check(v.stillLocal); err != nil {
			return err
		}
		saved, err := p.persistLayout(work, seal, layout)
		if err != nil {
			return err
		}
		if !saved.MatchesSealedBooking(seal) {
			return shared.ErrImportSnapshotUnknown
		}
		result = saved
		if err := check(v.stillLocal); err != nil {
			return err
		}
		return check(v.refreshBackend)
	})
	if err != nil {
		// A successful write changes the checkpoint. If the last owner
		// check then failed, only that write needs reconciliation. Keep
		// errors from the journal itself, including its own lost replies.
		if result != none && !result.ReplaysSeal(seal) {
			return none, errors.Join(shared.ErrImportSnapshotUnknown, err)
		}
		return none, err
	}
	return result, nil
}
