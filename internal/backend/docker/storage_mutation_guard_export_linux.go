package docker

import (
	"context"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// The read side accepts one claimed source and a locally admitted
// layout. It has no mutation runner or authority to stop a writer.
type exportReader struct {
	inspectRetained func(context.Context, transferPlan, migration.Transfer, shared.ExportPermit, func(heldExport) error) error
}

// The reservation owner must recheck this exact guard. A storage
// callback cannot supply a replacement permission or journal check.
type sourceSurvey struct {
	sourceGuard    shared.ExportGuard
	sourceStore    *shared.RetentionStore
	sourceDevice   uint64
	surveyTransfer migration.Transfer
	surveyBackend  func(context.Context) error
}

func (q sourceSurvey) checkSurvey(ctx context.Context) error {
	if q.surveyBackend == nil || util.IsNilInterface(ctx) {
		return errExportStorage
	}
	if err := q.surveyBackend(ctx); err != nil {
		return err
	}
	return q.sourceGuard.Check(q.sourceStore, q.surveyTransfer, q.sourceDevice)
}

func newExportReader(ops storageMutationOperations) (exportReader, error) {
	b := ops.backend
	x, ok := ops.volumes.(*xfsVolumeManager)
	if !ok || x == nil || b == nil || util.IsNilInterface(b.volumes) || util.IsNilInterface(b.docker) ||
		b.retentionStore == nil || !b.storageAuthority.Valid() || b.storageAuthority.ID() != b.StorageIdentity() {
		return exportReader{}, errExportStorage
	}
	storage, store := b.storageAuthority, b.retentionStore
	x.mu.Lock()
	scanned := x.scannedVolumeRoot
	x.mu.Unlock()
	if !scanned.Valid() {
		return exportReader{}, errExportStorage
	}
	local := migration.Peer{Backend: storage.BackendName(), StorageID: storage.ID().String()}
	live := func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if b.retentionStore != store || b.storageAuthority != storage || b.StorageIdentity() != storage.ID() ||
			(b.stopCtx != nil && b.stopCtx.Err() != nil) || b.terminalStorageAuthorityError() != nil {
			return shared.ErrTransferConflict
		}
		x.mu.Lock()
		same := x.scannedVolumeRoot.Equal(scanned)
		x.mu.Unlock()
		if !same {
			return errExportStorage
		}
		return nil
	}
	return exportReader{inspectRetained: func(ctx context.Context, plan transferPlan, scope migration.Transfer, permit shared.ExportPermit, use func(heldExport) error) error {
		if util.IsNilInterface(ctx) || use == nil || scope.Source.Intent.Source != local {
			return shared.ErrTransferConflict
		}
		if err := live(ctx); err != nil {
			return err
		}
		if _, err := plan.selectInstance(scope); err != nil {
			return err
		}
		return permit.WithSource(ctx, store, scope, scanned.Device, func(guard shared.ExportGuard) error {
			q := sourceSurvey{sourceGuard: guard, sourceStore: store, sourceDevice: scanned.Device, surveyTransfer: scope, surveyBackend: live}
			if err := b.requireStorageIdentity(ctx); err != nil {
				return err
			}
			return b.withStoppedExport(ctx, x, plan, q, use)
		})
	}}, nil
}

// Enter only while holding the exclusive worker borrow. Reserve every
// identity before listing Docker. A previously accepted launch can still
// arrive after the list, so reject overlapping journal debt first.
// Never hold a journal transaction or source lock while waiting for I/O.
func (b *Backend) withStoppedExport(ctx context.Context, x *xfsVolumeManager, plan transferPlan, q sourceSurvey, use func(heldExport) error) error {
	if b == nil || x == nil || use == nil {
		return errExportStorage
	}
	if b == nil || x == nil || use == nil {
		return errExportStorage
	}
	if err := q.checkSurvey(ctx); err != nil {
		return err
	}
	scope := q.surveyTransfer
	lease := scope.Source.Intent.SourceLease
	var names []managedVolumeName
	for _, v := range plan.plannedLayout.volumes() {
		names = append(names, v.retainedInstanceName)
	}
	return b.volumeAccess.mutateNamespace(ctx, names, func(ctx context.Context) error {
		if err := q.checkSurvey(ctx); err != nil {
			return err
		}
		owned, err := b.reserveManagedNamespaceRoots(ctx, names)
		if err != nil {
			return err
		}
		defer owned.reservation.release()
		if err := q.checkSurvey(ctx); err != nil {
			return err
		}
		r := &retainedReservation{retainedManager: x, reservedRoots: owned, inspectGrant: q.checkSurvey}
		w, err := r.writerInventory(lease)
		if err != nil {
			return err
		}
		if err := q.sourceGuard.CheckReservations(q.sourceStore, scope, q.sourceDevice, w.physicalIDs); err != nil {
			return err
		}
		writers, err := b.docker.ListVolumeWriters(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return errExportStorage
		}
		if err := w.checkWriters(ctx, writers); err != nil {
			return err
		}
		if err := q.sourceGuard.CheckReservations(q.sourceStore, scope, q.sourceDevice, w.physicalIDs); err != nil {
			return err
		}
		if err := b.requireStorageIdentity(ctx); err != nil {
			return err
		}
		return r.measureSource(ctx, plan, scope, func(h heldExport) error {
			if err := use(h); err != nil {
				return err
			}
			// Keep the reservation and original handles until the backend
			// and the selected project have also passed their return checks.
			if err := q.surveyBackend(ctx); err != nil {
				return err
			}
			if err := b.requireStorageIdentity(ctx); err != nil {
				return err
			}
			return h.recheckSourceFiles(ctx)
		})
	})
}
