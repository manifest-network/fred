package docker

import (
	"context"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// Inspection and sending use separate permits on one reserved source.
// Neither operation has a mutation runner or authority to stop a writer.
type exportReader struct {
	inspectRetained func(context.Context, transferPlan, migration.Transfer, shared.ExportPermit, usePinnedSource) error
	senderFor       func(transferPlan) shared.SendRetained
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
	scannedMount := x.scannedVolumeMount
	x.mu.Unlock()
	if !scanned.Valid() || scannedMount == 0 {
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
		same := x.scannedVolumeRoot.Equal(scanned) && x.scannedVolumeMount == scannedMount
		x.mu.Unlock()
		if !same {
			return errExportStorage
		}
		return nil
	}
	check := func(ctx context.Context, plan transferPlan, scope migration.Transfer) error {
		if util.IsNilInterface(ctx) || scope.Source.Intent.Source != local {
			return shared.ErrTransferConflict
		}
		if err := live(ctx); err != nil {
			return err
		}
		_, err := plan.selectInstance(scope)
		return err
	}
	survey := func(guard shared.ExportGuard, scope migration.Transfer) sourceSurvey {
		return sourceSurvey{sourceGuard: guard, sourceStore: store, sourceDevice: scanned.Device, surveyTransfer: scope, surveyBackend: live}
	}
	return exportReader{
		inspectRetained: func(ctx context.Context, plan transferPlan, scope migration.Transfer, permit shared.ExportPermit, use usePinnedSource) error {
			if use == nil {
				return shared.ErrTransferConflict
			}
			if err := check(ctx, plan, scope); err != nil {
				return err
			}
			return permit.WithSource(ctx, store, scope, scanned.Device, func(guard shared.ExportGuard) error {
				return b.withStoppedExport(ctx, x, plan, survey(guard, scope), use)
			})
		},
		senderFor: func(plan transferPlan) shared.SendRetained {
			return func(ctx context.Context, scope migration.Transfer, permit shared.SendPermit) (shared.PublishedSource, error) {
				if err := check(ctx, plan, scope); err != nil {
					return shared.PublishedSource{}, err
				}
				// The shutdown callback can run late. Observe local authority
				// synchronously after registration and again after detaching,
				// when the journal and storage postchecks have both returned.
				work, cancel := context.WithCancel(ctx)
				defer cancel()
				pub, err := func() (shared.PublishedSource, error) {
					if b.stopCtx != nil {
						stop := context.AfterFunc(b.stopCtx, cancel)
						defer stop()
						if err := live(work); err != nil {
							return shared.PublishedSource{}, err
						}
					}
					return permit.WithSender(work, store, scope, scanned.Device, func(g shared.ExportGuard, sender shared.SourceSender) (shared.SentSource, error) {
						return b.sendStoppedExport(work, x, plan, survey(g, scope), sender)
					})
				}()
				if err != nil {
					return shared.PublishedSource{}, err
				}
				if err := live(work); err != nil {
					return shared.PublishedSource{}, err
				}
				return pub, nil
			}
		},
	}, nil
}

// An inspection returns the unused borrow. Check it before releasing the
// source, and again in WithSource after storage cleanup.
func (b *Backend) withStoppedExport(ctx context.Context, x *xfsVolumeManager, plan transferPlan, q sourceSurvey, use usePinnedSource) error {
	if use == nil {
		return errExportStorage
	}
	return b.reserveStoppedExport(ctx, x, plan, q, func(h heldExport) error {
		if err := h.withSourcePin(ctx, q, b.requireStorageIdentity, use); err != nil {
			return err
		}
		return q.checkSurvey(ctx)
	})
}

// A send spends the borrow. Only the receipt from the original sender can
// confirm the completed command after the private storage recheck.
func (b *Backend) sendStoppedExport(ctx context.Context, x *xfsVolumeManager, plan transferPlan, q sourceSurvey, sender shared.SourceSender) (shared.SentSource, error) {
	var sent shared.SentSource
	err := b.reserveStoppedExport(ctx, x, plan, q, func(h heldExport) error {
		err := h.withSourcePin(ctx, q, b.requireStorageIdentity, func(pin shared.SourcePin, v pinnedExport) error {
			var err error
			sent, err = sender.SendSource(pin, v)
			return err
		})
		if err != nil {
			return err
		}
		if err := q.sourceGuard.CheckSentSource(sent); err != nil {
			return err
		}
		return q.surveyBackend(ctx)
	})
	if err != nil {
		return shared.SentSource{}, err
	}
	return sent, nil
}

// Enter only while holding the exclusive worker borrow. Reserve every
// identity before listing Docker. A previously accepted launch can still
// arrive after the list, so reject overlapping journal debt first.
// Never hold a journal transaction or source lock while waiting for I/O.
func (b *Backend) reserveStoppedExport(ctx context.Context, x *xfsVolumeManager, plan transferPlan, q sourceSurvey, use func(heldExport) error) error {
	if b == nil || x == nil || use == nil {
		return errExportStorage
	}
	if err := b.requireStorageIdentity(ctx); err != nil {
		return err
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
		return r.measureSource(ctx, plan, scope, use)
	})
}
