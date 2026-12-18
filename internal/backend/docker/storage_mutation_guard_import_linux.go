package docker

import (
	"context"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/substratemutation"
	"github.com/manifest-network/fred/internal/util"
)

// importPreparer is bound once to this backend's store, storage identity
// and XFS manager. A caller supplies the selected instance and single-use
// permit. There is no caller-selected path, project, size or operation.
type importPreparer struct {
	importInspection storageInspection
	preparePrivate   func(context.Context, plannedInstance, shared.StagePermit, *importFiles) (freshImport, error)
}

// Keep both original inodes open across the storage postcheck. Neither
// the preparation callback nor a detached receipt owns these handles.
func (p importPreparer) prepareStage(ctx context.Context, selected plannedInstance, permit shared.StagePermit, use func(heldImport) error) error {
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
	// Only this frame holds the pair being closed. The receiver
	// borrows a check and cannot replace either file before cleanup.
	return use(heldImport{setupFacts: stage, observeImport: func(ctx context.Context, phase importContents) error {
		return p.importInspection.checkHeldImport(ctx, selected, stage, files, phase)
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
	return importPreparer{importInspection: importInspection, preparePrivate: func(ctx context.Context, selected plannedInstance, permit shared.StagePermit, files *importFiles) (freshImport, error) {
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
