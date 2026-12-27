package docker

import (
	"context"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/substratemutation"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// importPreparer is bound once to this backend's store, storage identity
// and XFS manager. A caller supplies the selected instance and single-use
// permit. There is no caller-selected path, project, size or operation.
type importPreparer struct {
	importShutdown   context.Context
	importInspection storageInspection
	preparePrivate   func(context.Context, plannedInstance, shared.StagePermit, *importFiles) (freshImport, error)
	receivePrivate   func(context.Context, importDelivery, shared.ReceivePermit) (shared.ComparedStage, error)
}

// Keep both original inodes open across the storage postcheck. Neither
// the preparation callback nor a detached receipt owns these handles.
func (p importPreparer) prepareStage(ctx context.Context, selected plannedInstance, permit shared.StagePermit, use func(importDelivery) error) error {
	if p.preparePrivate == nil || util.IsNilInterface(ctx) || use == nil {
		return errImportSetup
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	files := new(importFiles)
	defer files.releaseImportFiles()
	stage, err := p.preparePrivate(ctx, selected, permit, files)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if files.heldDirectory == nil || files.heldMarker == nil {
		return errImportSetup
	}
	// Only this frame holds the pair being closed. The worker
	// borrows a check. The adapter alone can receive and sync the stage.
	view := heldImport{
		setupFacts: stage,
		observeImport: func(ctx context.Context, phase importContents) error {
			return p.importInspection.checkHeldImport(ctx, selected, stage, files, phase)
		},
		holdDelivery: func(caller context.Context) (func(), error) {
			v := p.importInspection
			if v.refreshBackend == nil || v.stillLocal == nil || v.stageManager == nil {
				return nil, errImportSetup
			}
			return files.holdForJournal(func() error {
				return v.inspectLockedImport(caller, selected, stage, files, importDelivered)
			})
		},
	}
	return use(importDelivery{deliveryView: view, receiveAndSync: func(bound context.Context, receiver shared.StageReceiver) (shared.SyncedStage, error) {
		return p.importInspection.receiveImport(bound, selected, stage, files, receiver)
	}})
}

func newImportPreparer(ops storageMutationOperations) (importPreparer, error) {
	b := ops.backend
	x, ok := ops.volumes.(*xfsVolumeManager)
	if !ok || x == nil || b == nil || b.retentionStore == nil ||
		!b.storageAuthority.Valid() || b.storageAuthority.ID() != b.StorageIdentity() {
		return importPreparer{}, errImportSetup
	}
	storage, store := b.storageAuthority, b.retentionStore
	importInspection := storageInspection{stageManager: x, refreshBackend: b.requireStorageIdentity, stillLocal: func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if b.retentionStore != store || b.storageAuthority != storage || storage.ID() != b.StorageIdentity() ||
			(b.stopCtx != nil && b.stopCtx.Err() != nil) || b.terminalStorageAuthorityError() != nil {
			return shared.ErrTransferConflict
		}
		return nil
	}}
	// The delivery changes an existing private stage. Give it its
	// own authority check and postcheck, separate from allocation.
	receive := func(ctx context.Context, delivery importDelivery, permit shared.ReceivePermit) (shared.ComparedStage, error) {
		if delivery.receiveAndSync == nil {
			return shared.ComparedStage{}, errImportSetup
		}
		h := delivery.deliveryView
		pin := h.setupFacts.stageBinding
		return permit.WithReceiver(ctx, h.setupFacts.setupReceipt, pin, h, func(v shared.StageReceiver) (shared.SyncedStage, error) {
			var none shared.SyncedStage
			var got shared.SyncedStage
			const operation = "receive private XFS import"
			result := substratemutation.RunStep(ctx, operation, b.authorizeStorageMutation, b.completeStorageMutation, func(bound context.Context) error {
				var err error
				got, err = delivery.receiveAndSync(bound, v)
				return err
			})
			if err := b.resolveBackgroundStorageStep(operation, result); err != nil {
				return none, err
			}
			if result.Kind() != substratemutation.Attested {
				return none, errImportSetup
			}
			// The mutation context is now closed. Recheck the same
			// pins and quota with the original session still held.
			if err := h.CheckDeliveredImport(ctx, pin); err != nil {
				return none, err
			}
			return got, nil
		})
	}
	return importPreparer{importShutdown: b.stopCtx, importInspection: importInspection, receivePrivate: receive, preparePrivate: func(ctx context.Context, selected plannedInstance, permit shared.StagePermit, files *importFiles) (freshImport, error) {
		var none, stage freshImport
		destination := selected.instanceScope.Source.Intent.Destination
		if selected.instanceScope.Validate() != nil || destination.Backend != storage.BackendName() ||
			destination.StorageID != storage.ID().String() || b.retentionStore != store || b.storageAuthority != storage {
			return none, shared.ErrTransferConflict
		}
		const operation = "prepare private XFS import"
		result := substratemutation.RunStep(ctx, operation, b.authorizeStorageMutation, b.completeStorageMutation, func(bound context.Context) error {
			var err error
			stage, err = x.prepareImport(bound, store, selected, permit, files)
			return err
		})
		if err := b.resolveBackgroundStorageStep(operation, result); err != nil {
			return none, err
		}
		if result.Kind() != substratemutation.Attested || !stage.freshRoot.Valid() || stage.freshMarker == 0 {
			return none, errImportSetup
		}
		if b.retentionStore != store || b.storageAuthority != storage {
			return none, shared.ErrTransferConflict
		}
		if err := x.confirmFreshImport(ctx, selected, stage, files); err != nil {
			return none, err
		}
		return stage, nil
	}}, nil
}

// receiverFor selects exactly the signed instance in this local plan.
// Hold the files continuously from allocation through verification.
// The caller never receives a path, a mutation function or an open file.
func (p importPreparer) receiverFor(plan transferPlan) shared.ReceivePrivate {
	local := p.importInspection.stillLocal
	if p.preparePrivate == nil || p.receivePrivate == nil || local == nil {
		return nil
	}
	return func(ctx context.Context, scope migration.Transfer, permit shared.ReceivePermit) (shared.ComparedStage, error) {
		if util.IsNilInterface(ctx) {
			return shared.ComparedStage{}, errImportSetup
		}
		selected, err := plan.selectInstance(scope)
		if err != nil {
			return shared.ComparedStage{}, err
		}
		return withAdapterLifetime(ctx, p.importShutdown, local, func(work context.Context) (shared.ComparedStage, error) {
			var result shared.ComparedStage
			err := p.prepareStage(work, selected, permit.Preparation(), func(delivery importDelivery) error {
				if err := local(work); err != nil {
					return err
				}
				if err := checkAdapterLifetime(ctx, p.importShutdown); err != nil {
					return err
				}
				var err error
				result, err = p.receivePrivate(work, delivery, permit)
				return err
			})
			return result, err
		})
	}
}
