package shared

import (
	"context"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
)

// PrivateInventory describes one complete, validated journal snapshot.
// It exposes only the facts needed to reserve the original roots. Every
// reader still needs a current journal claim and fresh XFS observations.
type PrivateInventory struct {
	inventoryPrefix     *privatePrefix
	inventoryCheckpoint string
}

// Each attempt gets its own immutable ordered prefix. Even a retry
// against identical journal bytes must reserve the physical roots again.
type privatePrefix struct {
	inventoryMembers []RecordedImport
}

// PrivateReservationCheck is the journal owner's reply to one physical
// inspection. It cannot authorize a read, adoption or release.
type PrivateReservationCheck struct {
	checkedInventory PrivateInventory
	checkedDevice    uint64
}

// PrivateCount is the number of durable volumes in the booking.
func (v PrivateInventory) PrivateCount() int {
	if v.inventoryPrefix == nil {
		return 0
	}
	return len(v.inventoryPrefix.inventoryMembers)
}

// PrivateMember uses the transfer's one-based volume ordinal. Return
// value copies so storage cannot reorder the original inventory.
func (v PrivateInventory) PrivateMember(ordinal int) (migration.Transfer, RecordedStageFacts, error) {
	if ordinal < 1 || ordinal > v.PrivateCount() {
		return migration.Transfer{}, RecordedStageFacts{}, ErrTransferConflict
	}
	item := v.inventoryPrefix.inventoryMembers[ordinal-1]
	m := item.recordedMember
	return item.recordedScope, RecordedStageFacts{
		Durable: item.recordedDurable, ProjectID: m.ProjectID,
		RootInode: m.RootInode, MarkerInode: m.MarkerInode,
	}, nil
}

// CheckPrivateReservations brackets the physical inspection with two
// scans for outstanding launches and two checks of the journal owner.
// No transaction, pool lock or borrowed slice spans the storage call.
func (j *CloseSettlement) CheckPrivateReservations(ctx context.Context, inventory PrivateInventory,
	roots []fsidentity.Identity, inspect func() error) (PrivateReservationCheck, error) {
	var none PrivateReservationCheck
	if err := checkClaimContext(ctx); err != nil {
		return none, err
	}
	if !j.valid() || inspect == nil || len(roots) == 0 || inventory.PrivateCount() != len(roots) {
		return none, ErrTransferConflict
	}
	device := roots[0].Device
	members := inventory.inventoryPrefix.inventoryMembers
	first := members[0]
	local := first.recordedScope.Source.Intent.Destination
	backend, storage := j.callbacks.journalBackendIdentity("")
	if local.Backend != backend || local.StorageID != storage.String() {
		return none, ErrTransferConflict
	}
	var inodes volumetree.ProjectInodes
	ids := make(map[fsidentity.Identity]struct{}, len(roots))
	for i, m := range members {
		id := roots[i]
		if m.recordedStore != j.retentions || m.recordedChecksum != first.recordedChecksum ||
			m.recordedDurable != len(roots) || m.recordedScope.Volume != i+1 ||
			!id.Valid() || id.Device == 0 || id.Device != device || id.Inode != m.recordedMember.RootInode {
			return none, ErrTransferConflict
		}
		if !inodes.Add(id.Inode, m.recordedMember.MarkerInode) {
			return none, ErrTransferConflict
		}
		ids[id] = struct{}{}
	}
	check := func() error {
		if err := j.checkReservedRoots(ctx, local, ids, ""); err != nil {
			return err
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
	if err := check(); err != nil {
		return none, err
	}
	if err := inspect(); err != nil {
		return none, err
	}
	if err := check(); err != nil {
		return none, err
	}
	return PrivateReservationCheck{checkedInventory: inventory, checkedDevice: device}, nil
}
