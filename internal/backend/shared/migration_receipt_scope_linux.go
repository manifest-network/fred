package shared

import (
	"context"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

// ImportReceiver fixes the same pair, worker and device for receive and
// drain. Copies still have to claim the single journal attempt.
type ImportReceiver struct {
	receivePair   PairedImport
	receiveGroup  worker.Domain
	receiveDevice worker.Device
}

func (p PairedImport) ReceiverOn(d worker.Domain, device worker.Device) ImportReceiver {
	return ImportReceiver{receivePair: p, receiveGroup: d, receiveDevice: device}
}

// AssignedScope gives the storage owner a read-only preflight before
// spending the journal attempt. RunReceiver revalidates the same pair
// and the storage owner must still check the actual dispatch scope.
func (r ImportReceiver) AssignedScope() (migration.Transfer, error) {
	return r.receivePair.Current()
}

// RequestImportDrain obtains a separately signed command after successful
// dispatch. It runs outside all worker, pool, journal and file locks.
type RequestImportDrain func(context.Context, migration.Transfer) (migration.DrainImport, error)

// ReceiveAndRecord is synchronous so the storage owner can keep the
// original pins through the transaction. No caller can substitute a
// comparison, a drain result or a store between these steps.
func (r ImportReceiver) ReceiveAndRecord(ctx context.Context, receive ReceivePrivate, request RequestImportDrain) error {
	if receive == nil || request == nil {
		return ErrTransferConflict
	}
	var stage ComparedStage
	receipt, err := r.receivePair.RunReceiver(ctx, r.receiveGroup, r.receiveDevice, func(work context.Context, scope migration.Transfer, permit ReceivePermit) (ComparedStage, error) {
		got, err := receive(work, scope, permit)
		if err == nil {
			stage = got
		}
		return got, err
	})
	if err != nil {
		return err
	}
	if err := checkClaimContext(ctx); err != nil {
		return err
	}
	cmd, err := request(ctx, receipt.receiptScope)
	if err != nil {
		return err
	}
	store := receipt.receiptStore
	drained, err := store.DrainPrivateImport(ctx, receipt, r.receiveGroup, cmd)
	if err != nil {
		return err
	}
	if err := store.CommitPrivateImport(ctx, drained, stage); err != nil {
		return err
	}
	return checkClaimContext(ctx)
}
