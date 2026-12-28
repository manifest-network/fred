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
	check := func(work context.Context) error {
		if err := v.stillLocal(work); err != nil {
			return err
		}
		if err := v.refreshBackend(work); err != nil {
			return err
		}
		return v.stillLocal(work)
	}
	err := withAdapterScope(ctx, p.importShutdown, check, func(work context.Context) error {
		var err error
		result, err = p.persistLayout(work, seal, layout)
		return err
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
	if result == none {
		return none, shared.ErrImportSnapshotUnknown
	}
	return result, nil
}
