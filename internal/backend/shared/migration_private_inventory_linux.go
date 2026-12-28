package shared

import (
	"context"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
)

// PrivateInventory describes one complete, validated journal snapshot.
// It exposes only the facts needed to reserve the original roots. Every
// reader still needs a current journal claim and fresh XFS observations.
type PrivateInventory struct {
	inventoryMembers    []RecordedImport
	inventoryCheckpoint string
}

// PrivateCount is the number of durable volumes in the booking.
func (v PrivateInventory) PrivateCount() int { return len(v.inventoryMembers) }

// PrivateMember uses the transfer's one-based volume ordinal. Return
// value copies so storage cannot reorder the original inventory.
func (v PrivateInventory) PrivateMember(ordinal int) (migration.Transfer, RecordedStageFacts, error) {
	if ordinal < 1 || ordinal > len(v.inventoryMembers) {
		return migration.Transfer{}, RecordedStageFacts{}, ErrTransferConflict
	}
	item := v.inventoryMembers[ordinal-1]
	m := item.recordedMember
	return item.recordedScope, RecordedStageFacts{
		Durable: item.recordedDurable, ProjectID: m.ProjectID,
		RootInode: m.RootInode, MarkerInode: m.MarkerInode,
	}, nil
}

// CheckPrivateReservations checks outstanding Docker requests, including
// those accepted before the physical reservations. A private import has
// no launchable name or target lease. Match the whole set by inode on
// the destination device. Confirm the exact journal revision again after
// the debt lookup. Neither check grants admission or retires a launch.
func (j *CloseSettlement) CheckPrivateReservations(ctx context.Context, inventory PrivateInventory, roots []fsidentity.Identity) error {
	if err := checkClaimContext(ctx); err != nil {
		return err
	}
	members := inventory.inventoryMembers
	if !j.valid() || len(members) == 0 || len(members) != len(roots) {
		return ErrTransferConflict
	}
	first := members[0]
	local := first.recordedScope.Source.Intent.Destination
	backend, storage := j.callbacks.journalBackendIdentity("")
	if local.Backend != backend || local.StorageID != storage.String() {
		return ErrTransferConflict
	}
	ids := make(map[fsidentity.Identity]struct{}, len(roots))
	for i, m := range members {
		id := roots[i]
		if m.recordedStore != j.retentions || m.recordedChecksum != first.recordedChecksum ||
			m.recordedDurable != len(roots) || m.recordedScope.Volume != i+1 ||
			!id.Valid() || id.Device == 0 || id.Device != roots[0].Device || id.Inode != m.recordedMember.RootInode {
			return ErrTransferConflict
		}
		if _, exists := ids[id]; exists {
			return ErrTransferConflict
		}
		ids[id] = struct{}{}
	}
	err := j.callbacks.view(func(tx *bolt.Tx) error {
		return visitVolumeLaunchDebtsContextTx(ctx, tx, func(current volumeLaunchDebtRecord) error {
			if current.Backend != local.Backend || current.StorageID != local.StorageID {
				return ErrTransferConflict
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
		return reservationReadFailure(err, ctx.Err())
	}
	owner, err := j.retentions.recordedOwner(ctx, first.recordedStore, first.recordedScope.Source.Intent.Key(), first.recordedScope.DestinationFence)
	if err != nil {
		return err
	}
	if !owner.importCheckpoint.epochSettled() {
		return ErrTransferBusy
	}
	if inventory.inventoryCheckpoint == "" || owner.importCheckpoint.Checksum != inventory.inventoryCheckpoint {
		return ErrTransferConflict
	}
	return checkClaimContext(ctx)
}
