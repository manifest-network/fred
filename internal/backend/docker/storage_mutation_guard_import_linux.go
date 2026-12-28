package docker

import (
	"context"
	"errors"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/substratemutation"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// importPreparer is bound once to this backend's store, storage identity
// and XFS manager. A caller supplies the selected instance and single-use
// permit. There is no caller-selected path, project, size or operation.
type importPreparer struct {
	persistLayout    func(context.Context, shared.PrivateImportSeal, shared.TransferLayout) (shared.ImportSnapshot, error)
	sealPrivate      func(context.Context, storageInspection, plannedReader) (shared.PrivateImportSeal, error)
	importShutdown   context.Context
	importInspection storageInspection
	preparePrivate   func(context.Context, plannedInstance, shared.StagePermit, *importFiles) (freshImport, error)
	receivePrivate   func(context.Context, importDelivery, shared.ReceivePermit) (shared.ComparedStage, error)
}

// Each opening has its own files. Keep both originals until the
// outer operation returns, even on a failed preparation or a panic.
func withImportFiles(use func(*importFiles) error) error {
	files := new(importFiles)
	defer files.releaseImportFiles()
	return use(files)
}

func (p importPreparer) prepareStage(ctx context.Context, selected plannedInstance, permit shared.StagePermit, files *importFiles, use func(importDelivery) error) error {
	if p.preparePrivate == nil || util.IsNilInterface(ctx) || use == nil || !files.unusedImportFiles() {
		return errImportSetup
	}
	if err := ctx.Err(); err != nil {
		return err
	}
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
	// Only the outer storage scope closes the pair. The worker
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
	importInspection.currentMember = func(ctx context.Context, v shared.RecordedImport) (migration.Transfer, error) {
		scope, err := store.CheckRecordedImport(ctx, v)
		if err != nil {
			return migration.Transfer{}, err
		}
		dst := scope.Source.Intent.Destination
		if dst.Backend != storage.BackendName() || dst.StorageID != storage.ID().String() {
			return migration.Transfer{}, shared.ErrTransferConflict
		}
		return scope, nil
	}
	importInspection.compareMember = store.CheckRecordedStage
	importInspection.readMember = store.RecheckRecordedImport
	importInspection.readSet = store.RecheckRecordedSet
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
	// The reservation and its release belong to this storage owner.
	// The caller selects neither the journal nor the physical roots.
	closeOwner := b.closeSettlement
	seal := func(ctx context.Context, v storageInspection, target plannedReader) (result shared.PrivateImportSeal, err error) {
		if v.stageManager != x || closeOwner == nil || b.closeSettlement != closeOwner || util.IsNilInterface(b.docker) {
			return result, errImportSetup
		}
		held := &privateImportSet{sealInspection: v, sealPlan: target.readerPlan,
			sealAccess: &b.volumeAccess, sealSettlement: closeOwner, sealWriters: b.docker.ListVolumeWriters}
		defer func() {
			if closeErr := held.releasePrivateSet(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}()
		return store.SealRecordedSet(ctx, target.assignedReader, held)
	}
	return importPreparer{persistLayout: store.SaveImportSnapshot, sealPrivate: seal, importShutdown: b.stopCtx, importInspection: importInspection, receivePrivate: receive, preparePrivate: func(ctx context.Context, selected plannedInstance, permit shared.StagePermit, files *importFiles) (freshImport, error) {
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

// receiverFor performs one comparison. Its files are already closed
// when it returns. Use receiveAndRecord for durable progress.
func (p importPreparer) receiverFor(plan transferPlan) shared.ReceivePrivate {
	local := p.importInspection.stillLocal
	if p.preparePrivate == nil || p.receivePrivate == nil || local == nil {
		return nil
	}
	return func(ctx context.Context, scope migration.Transfer, permit shared.ReceivePermit) (shared.ComparedStage, error) {
		if util.IsNilInterface(ctx) {
			return shared.ComparedStage{}, errImportSetup
		}
		return withAdapterLifetime(ctx, p.importShutdown, local, func(work context.Context) (shared.ComparedStage, error) {
			var got shared.ComparedStage
			err := withImportFiles(func(files *importFiles) error {
				var err error
				got, err = p.pinnedReceiver(ctx, plan, files)(work, scope, permit)
				return err
			})
			return got, err
		})
	}
}

// plannedReceiver binds one local layout to its assigned receiver.
// The signed scope must select an exact instance of that layout.
type plannedReceiver struct {
	receiverPlan     transferPlan
	assignedReceiver shared.ImportReceiver
}

// Keep the shutdown link and both inodes through the separate drain
// and journal commit. A lost reply after commit requires a fresh lookup.
func (p importPreparer) receiveAndRecord(ctx context.Context, target plannedReceiver, request shared.RequestImportDrain) error {
	local := p.importInspection.stillLocal
	if util.IsNilInterface(ctx) || p.preparePrivate == nil || p.receivePrivate == nil || local == nil {
		return errImportSetup
	}
	if request == nil {
		return shared.ErrTransferConflict
	}
	return withAdapterScope(ctx, p.importShutdown, local, func(work context.Context) error {
		// A wiring mistake must not spend the only signed attempt.
		// pinnedReceiver checks again against the actual dispatch.
		scope, err := target.assignedReceiver.AssignedScope()
		if err != nil {
			return err
		}
		if _, err := target.receiverPlan.selectInstance(scope); err != nil {
			return err
		}
		return withImportFiles(func(files *importFiles) error {
			receive := p.pinnedReceiver(ctx, target.receiverPlan, files)
			return target.assignedReceiver.ReceiveAndRecord(work, receive, func(call context.Context, scope migration.Transfer) (migration.DrainImport, error) {
				var none migration.DrainImport
				check := func() error {
					if err := checkAdapterLifetime(ctx, p.importShutdown); err != nil {
						return err
					}
					if err := local(call); err != nil {
						return err
					}
					return checkAdapterLifetime(ctx, p.importShutdown)
				}
				if err := check(); err != nil {
					return none, err
				}
				cmd, err := request(call, scope)
				if err != nil {
					return none, err
				}
				if err := check(); err != nil {
					return none, err
				}
				return cmd, nil
			})
		})
	})
}

// Select exactly the signed instance. Storage never lends the path,
// a mutable file or a caller-selected journal to the dispatcher.
func (p importPreparer) pinnedReceiver(caller context.Context, plan transferPlan, files *importFiles) shared.ReceivePrivate {
	return func(ctx context.Context, scope migration.Transfer, permit shared.ReceivePermit) (shared.ComparedStage, error) {
		var none, result shared.ComparedStage
		selected, err := plan.selectInstance(scope)
		if err != nil {
			return none, err
		}
		check := func() error {
			if err := checkAdapterLifetime(caller, p.importShutdown); err != nil {
				return err
			}
			if err := p.importInspection.stillLocal(ctx); err != nil {
				return err
			}
			return checkAdapterLifetime(caller, p.importShutdown)
		}
		if err := checkAdapterLifetime(caller, p.importShutdown); err != nil {
			return none, err
		}
		err = p.prepareStage(ctx, selected, permit.Preparation(), files, func(delivery importDelivery) error {
			if err := check(); err != nil {
				return err
			}
			var err error
			result, err = p.receivePrivate(ctx, delivery, permit)
			return err
		})
		if err != nil {
			return none, err
		}
		if err := check(); err != nil {
			return none, err
		}
		return result, nil
	}
}
