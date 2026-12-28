package shared

import (
	"context"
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
	if err := v.settlement.checkReservedRoots(a.ctx, i.Source, ids, i.SourceLease); err != nil {
		return err
	}
	return g.Check(s, t, device)
}

// An unsettled launch may still attach a directory after a clean Docker
// listing. A retained source also owns a lease namespace, even when its
// directory was replaced. Private imports have no launchable lease.
func (j *CloseSettlement) checkReservedRoots(ctx context.Context, local migration.Peer, roots map[fsidentity.Identity]struct{}, retainedLease string) error {
	err := j.callbacks.view(func(tx *bolt.Tx) error {
		return visitVolumeLaunchDebtsContextTx(ctx, tx, func(current volumeLaunchDebtRecord) error {
			if current.Backend != local.Backend || current.StorageID != local.StorageID {
				return ErrTransferConflict
			}
			if retainedLease != "" && current.LeaseUUID == retainedLease {
				return ErrVolumeLaunchUnsettled
			}
			for _, id := range current.Volumes {
				if _, overlaps := roots[id]; overlaps {
					return ErrVolumeLaunchUnsettled
				}
			}
			return nil
		})
	})
	if err != nil {
		return reservationReadFailure(err, ctx.Err())
	}
	return nil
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
