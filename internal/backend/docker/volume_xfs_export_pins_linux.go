package docker

import (
	"context"
	"sync"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/util"
)

// Present only the local recheck and its exact pin to the transfer
// owner. The directory and marker stay with the storage reservation.
type usePinnedSource func(shared.SourcePin, pinnedExport) error

type pinnedExport struct{ exportCheck *retainedCheck }

// One lifetime for all copies. The reader revokes it before returning
// the handles or releasing either reservation. No journal or worker
// lock is held while the backend and XFS are inspected.
type retainedCheck struct {
	inspectionLock    sync.Mutex
	exportBinding     shared.SourcePin
	sourceObservation *heldExport
	sourceLocal       func(context.Context) error
	refreshSource     func(context.Context) error
}

func (v pinnedExport) CheckRetainedExport(ctx context.Context, pin shared.SourcePin) error {
	r := v.exportCheck
	if pin == (shared.SourcePin{}) {
		return errExportStorage
	}
	return r.inspectRetainedFiles(ctx, pin)
}

// Only the initial, unpublished observation has no pin. Once bound,
// compare the pin and inspect the files under the same revocation lock.
func (r *retainedCheck) inspectRetainedFiles(ctx context.Context, pin shared.SourcePin) error {
	if r == nil || util.IsNilInterface(ctx) {
		return errExportStorage
	}
	r.inspectionLock.Lock()
	defer r.inspectionLock.Unlock()
	if pin != r.exportBinding || r.sourceObservation == nil || r.sourceLocal == nil || r.refreshSource == nil {
		return errExportStorage
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.sourceLocal(ctx); err != nil {
		return err
	}
	if err := r.refreshSource(ctx); err != nil {
		return err
	}
	if err := r.sourceObservation.recheckSourceFiles(ctx); err != nil {
		return err
	}
	return r.sourceLocal(ctx)
}

func (r *retainedCheck) finishInspection() {
	r.inspectionLock.Lock()
	defer r.inspectionLock.Unlock()
	r.exportBinding = shared.SourcePin{}
	r.sourceLocal = nil
	r.refreshSource = nil
	r.sourceObservation = nil
}

// Only the selected instance can supply these descriptors and targets.
// The first successful inspection precedes the single pin attempt.
// Later storage rechecks can run during a worker birth, when the unused
// borrow check would correctly fail. The command checks its own claim.
func (h heldExport) withSourcePin(ctx context.Context, q sourceSurvey, refresh func(context.Context) error, use usePinnedSource) error {
	files, selected := h.sourceFiles, h.selectedSource
	if files == nil || h.sourceReservation == nil || refresh == nil || use == nil || selected.instanceScope != q.surveyTransfer {
		return errExportStorage
	}
	if err := q.checkSurvey(ctx); err != nil {
		return err
	}
	r := &retainedCheck{sourceObservation: &h, sourceLocal: q.surveyBackend, refreshSource: refresh}
	defer r.finishInspection()
	if err := r.inspectRetainedFiles(ctx, shared.SourcePin{}); err != nil {
		return err
	}
	// Read the pointers under the same lock as close. CaptureSource
	// inspects via SyscallConn, so a concurrent close fails closed.
	files.filesLock.Lock()
	dir, marker := files.stoppedDirectory, files.stoppedMarker
	files.filesLock.Unlock()
	if dir == nil || marker == nil {
		return errExportStorage
	}
	pin, err := q.sourceGuard.PinSource(q.sourceStore, selected.instanceScope, q.sourceDevice,
		dir, marker, selected.instanceVolume.durableBindings)
	if err != nil {
		return err
	}
	r.exportBinding = pin
	v := pinnedExport{exportCheck: r}
	if err := v.CheckRetainedExport(ctx, pin); err != nil {
		return err
	}
	if err := use(pin, v); err != nil {
		return err
	}
	return v.CheckRetainedExport(ctx, pin)
}
