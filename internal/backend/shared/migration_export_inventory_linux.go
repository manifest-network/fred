package shared

import (
	"errors"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
)

// CheckReservations joins the entire locally reserved set to the pinned
// row. An unsettled Docker launch can still attach after a clean listing.
// Reject its namespace even with new inodes, and its physical identities
// even under different names. This read cannot retire a request.
func (g ExportGuard) CheckReservations(s *RetentionStore, t migration.Transfer, device uint64, roots map[string]fsidentity.Identity) error {
	if err := g.Check(s, t, device); err != nil {
		return err
	}
	a := g.activeSource
	v := a.launch.sendingPair.exportAttemptReceipt.sending
	row, err := s.PinnedSource(v.pin)
	if err != nil {
		return err
	}
	ids, err := reservedSourceIDs(row.RetainedVolumeNames, roots, device)
	if err != nil {
		return err
	}

	i := t.Source.Intent
	err = v.settlement.callbacks.view(func(tx *bolt.Tx) error {
		return visitVolumeLaunchDebtsContextTx(a.ctx, tx, func(current volumeLaunchDebtRecord) error {
			if current.Backend != i.Source.Backend || current.StorageID != i.Source.StorageID {
				return ErrTransferConflict
			}
			if current.LeaseUUID == i.SourceLease {
				return ErrVolumeLaunchUnsettled
			}
			for _, id := range current.Volumes {
				if _, overlaps := ids[id]; overlaps {
					return ErrVolumeLaunchUnsettled
				}
			}
			return nil
		})
	})
	if err != nil {
		return reservationReadFailure(err, a.ctx.Err())
	}
	return g.Check(s, t, device)
}

// A cancellation racing the end of a scan cannot explain a mismatched
// storage identity or an unreadable journal row. Preserve those refusals.
func reservationReadFailure(readErr, ctxErr error) error {
	if errors.Is(readErr, ErrVolumeLaunchUnsettled) {
		return ErrTransferBusy
	}
	if ctxErr != nil && errors.Is(readErr, ctxErr) {
		return ctxErr
	}
	return ErrTransferConflict
}

func reservedSourceIDs(names []string, roots map[string]fsidentity.Identity, device uint64) (map[fsidentity.Identity]struct{}, error) {
	if len(names) == 0 || len(names) != len(roots) || device == 0 {
		return nil, ErrTransferConflict
	}
	ids := make(map[fsidentity.Identity]struct{}, len(names))
	for _, name := range names {
		id := roots[name]
		if !id.Valid() || id.Device != device {
			return nil, ErrTransferConflict
		}
		if _, alias := ids[id]; alias {
			return nil, ErrTransferConflict
		}
		ids[id] = struct{}{}
	}
	return ids, nil
}
