package docker

import (
	"context"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/substratemutation"
)

// importPreparer is bound once to this backend's store, storage identity
// and XFS manager. A caller supplies the selected instance and single-use
// permit. There is no caller-selected path, project, size or operation.
type importPreparer struct {
	preparePrivate func(context.Context, plannedInstance, shared.StagePermit) (freshImport, error)
}

func (p importPreparer) prepareStage(ctx context.Context, selected plannedInstance, permit shared.StagePermit) (freshImport, error) {
	if p.preparePrivate == nil {
		return freshImport{}, errImportSetup
	}
	return p.preparePrivate(ctx, selected, permit)
}

func newImportPreparer(ops storageMutationOperations) (importPreparer, error) {
	b := ops.backend
	x, ok := ops.volumes.(*xfsVolumeManager)
	if !ok || x == nil || b == nil || b.retentionStore == nil ||
		!b.storageAuthority.Valid() || b.storageAuthority.ID() != b.StorageIdentity() {
		return importPreparer{}, errImportSetup
	}
	storage, store := b.storageAuthority, b.retentionStore
	return importPreparer{preparePrivate: func(ctx context.Context, selected plannedInstance, permit shared.StagePermit) (freshImport, error) {
		var none, stage freshImport
		destination := selected.instanceScope.Source.Intent.Destination
		if selected.instanceScope.Validate() != nil || destination.Backend != storage.BackendName() ||
			destination.StorageID != storage.ID().String() || b.retentionStore != store || b.storageAuthority != storage {
			return none, shared.ErrTransferConflict
		}
		const operation = "prepare private XFS import"
		result := substratemutation.RunStep(ctx, operation, b.authorizeStorageMutation, b.completeStorageMutation, func(bound context.Context) error {
			var err error
			stage, err = x.prepareImport(bound, store, selected, permit)
			return err
		})
		if err := b.resolveBackgroundStorageStep(operation, result); err != nil {
			return none, err
		}
		if result.Kind() != substratemutation.Attested || !stage.freshRoot.Valid() || stage.freshMarker == 0 {
			return none, errImportSetup
		}
		return stage, nil
	}}, nil
}
