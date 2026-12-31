package placement

import (
	"errors"
	"fmt"
	"slices"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

// RestoreDispatch is the indivisible Registry+Store authority for one restore
// call. It retains the process-local source reservation until exactly one
// terminal method consumes it. The zero value is invalid.
type RestoreDispatch struct {
	issuer    *operationCoordinatorMarker
	operation operation.DispatchOperation
	restore   RestoreClaim
}

// restoreCall proves that the exact joined restore dispatch crossed its
// Registry call barrier. Its zero value is invalid.
type restoreCall struct {
	issuer   *operationCoordinatorMarker
	dispatch RestoreDispatch
}

// restoreBoundDispatch proves that the Store-selected restore backend was
// bound into the exact Registry initiation. beginRestoreCallLocked accepts only this
// stage, making a call on an unbound restore dispatch unrepresentable.
type restoreBoundDispatch struct {
	issuer   *operationCoordinatorMarker
	dispatch RestoreDispatch
}

func (bound restoreBoundDispatch) Valid() bool {
	return bound.issuer != nil && bound.dispatch.Valid() && bound.issuer == bound.dispatch.issuer
}

func (call restoreCall) Valid() bool {
	return call.issuer != nil && call.dispatch.Valid() && call.issuer == call.dispatch.issuer
}

func (dispatch RestoreDispatch) Valid() bool {
	return dispatch.issuer != nil && dispatch.operation.Valid() && dispatch.restore.Valid()
}

func (dispatch RestoreDispatch) Metadata() operation.SettlementMetadata {
	if !dispatch.Valid() {
		return operation.SettlementMetadata{}
	}
	return dispatch.operation.Metadata()
}

// admitRestoreDispatch owns durable source/target admission and the Registry
// join as one construction step. A caller can receive either a complete
// RestoreDispatch or no mutation capability at all. Only the winner of
// TakeRestoreAdmission can retire the operation. A replay or unrelated
// ticket must leave the owner's pending reservation and dispatch intact.
func (coordinator *OperationCoordinator) admitRestoreDispatch(
	initiation operation.Initiation,
	baseline AdmissionBaseline,
	source *restoreSourceReservation,
	targetLeaseUUID string,
	request BackendRequestSnapshot,
	callbacks CallbackPair,
) (RestoreDispatch, string, error) {
	if !coordinator.Valid() {
		return RestoreDispatch{}, "", errors.New("valid restore admission authority is required")
	}
	admission, taken := coordinator.operations.TakeRestoreAdmission(initiation)
	if !taken {
		// A replay has no cleanup rights over the winning admission.
		return RestoreDispatch{}, "", ErrOperationSettlementGenerationUnavailable
	}
	// Reject a replacement owner's pending pointer even when it names
	// the same source. A lost pair still owns its own original cleanup.
	owned := source != nil && admission.OwnsSourceReservation(source.owner)
	// The source was reserved before reading the target. Check both
	// roles again before recording the attempt.
	var claim RestoreClaim
	var err error
	if !owned || !coordinator.operations.HoldsRestorePair(admission, source.revision.leaseUUID, targetLeaseUUID) {
		err = ErrOperationSettlementGenerationUnavailable
	} else {
		claim, err = coordinator.store.beginReservedRestore(
			baseline, source, targetLeaseUUID, admission.ID(), request, callbacks,
		)
	}
	if err != nil {
		refused, cleanupErr := coordinator.operations.RefuseRestoreAdmission(admission, func() error {
			if owned {
				coordinator.store.releaseRestoreSource(source)
			}
			return nil
		})
		if !refused {
			return RestoreDispatch{}, "", errors.Join(err, cleanupErr, ErrOperationSettlementGenerationUnavailable)
		}
		return RestoreDispatch{}, "", err
	}
	dispatch, err := coordinator.joinRestoreDispatch(admission, claim)
	if err != nil {
		return RestoreDispatch{}, claim.target.backendName, err
	}
	return dispatch, claim.target.backendName, nil
}

// joinRestoreDispatch proves that the preparing Registry operation and the
// Store's atomic source-reservation/target-Attempt pair describe one restore.
// A failed join disposes the claim only if this admission still owns
// the preparation. A prior join transfers cleanup to its dispatch.
func (coordinator *OperationCoordinator) joinRestoreDispatch(
	admission operation.RestoreAdmission,
	claim RestoreClaim,
) (RestoreDispatch, error) {
	if !coordinator.Valid() || !claim.Valid() || claim.target.issuer != coordinator.store ||
		admission.ID() != claim.target.operationID {
		return RestoreDispatch{}, errors.New("valid restore claim from this coordinator is required")
	}
	dispatch, joined := coordinator.operations.JoinRestoreAdmission(
		admission, claim.target.restoreSourceLeaseUUID, claim.target.leaseUUID,
	)
	if !joined {
		joinErr := fmt.Errorf("%w: exact preparation cannot join restore dispatch", ErrOperationSettlementGenerationUnavailable)
		_, cleanupErr := coordinator.operations.RefuseRestoreAdmission(admission, func() error {
			return coordinator.refuseUnjoinedRestore(claim)
		})
		return RestoreDispatch{}, errors.Join(joinErr, cleanupErr)
	}
	metadata := dispatch.Metadata()
	if metadata.Kind() != operation.KindRestore || metadata.Backend() != "" ||
		metadata.LeaseUUID() != claim.target.leaseUUID ||
		metadata.ID() != claim.target.operationID ||
		metadata.Tenant() != claim.target.requestSnapshot.Tenant() ||
		!slices.Equal(metadata.Items(), claim.target.requestSnapshot.Items()) ||
		!claim.target.callbackPair.ValidFor(metadata.ID()) {
		joinErr := fmt.Errorf(
			"%w: Registry and restore claim describe different operations",
			ErrOperationSettlementGenerationUnavailable,
		)
		return RestoreDispatch{}, errors.Join(
			joinErr, coordinator.disposeUnjoinedRestore(dispatch, claim),
		)
	}
	coordinator.store.mu.RLock()
	live, reserved := coordinator.store.restoreClaims[claim.target.restoreSourceLeaseUUID]
	_, targetCurrent := coordinator.store.matchAttemptTokenLocked(claim.target)
	coordinator.store.mu.RUnlock()
	if !reserved || live != claim || !targetCurrent {
		return RestoreDispatch{}, errors.Join(
			ErrOperationSettlementGenerationUnavailable,
			coordinator.disposeUnjoinedRestore(dispatch, claim),
		)
	}
	return RestoreDispatch{
		issuer: coordinator.marker, operation: dispatch, restore: claim,
	}, nil
}

func (coordinator *OperationCoordinator) refuseUnjoinedRestore(claim RestoreClaim) error {
	settled, err := coordinator.store.refuseRestore(claim)
	if err == nil && !settled {
		return ErrOperationSettlementGenerationUnavailable
	}
	return err
}

func (coordinator *OperationCoordinator) disposeUnjoinedRestore(
	dispatch operation.DispatchOperation,
	claim RestoreClaim,
) error {
	err := coordinator.refuseUnjoinedRestore(claim)
	registryCompletion := coordinator.operations.AbortDispatch(dispatch)
	if registryCompletion != operation.InitiationAborted &&
		registryCompletion != operation.InitiationFinished {
		err = errors.Join(err, fmt.Errorf(
			"abort unjoined restore initiation: outcome %d", registryCompletion,
		))
	}
	return err
}

func (coordinator *OperationCoordinator) validRestoreDispatch(dispatch RestoreDispatch) bool {
	return coordinator.Valid() && dispatch.Valid() && dispatch.issuer == coordinator.marker &&
		dispatch.restore.target.issuer == coordinator.store
}

// BindRestoreBackend performs the one-shot Registry bind from the backend
// already selected by the opaque Store claim.
func (coordinator *OperationCoordinator) bindRestoreBackendLocked(
	dispatch RestoreDispatch,
) (restoreBoundDispatch, bool) {
	if !coordinator.validRestoreDispatch(dispatch) {
		return restoreBoundDispatch{}, false
	}
	if !coordinator.operations.BindDispatchBackend(dispatch.operation, dispatch.restore.target.backendName) {
		return restoreBoundDispatch{}, false
	}
	return restoreBoundDispatch{issuer: coordinator.marker, dispatch: dispatch}, true
}

func (coordinator *OperationCoordinator) beginRestoreCallLocked(
	bound restoreBoundDispatch,
) (restoreCall, bool) {
	dispatch := bound.dispatch
	if !coordinator.validRestoreDispatch(dispatch) {
		return restoreCall{}, false
	}
	if !bound.Valid() || bound.issuer != coordinator.marker {
		return restoreCall{}, false
	}
	if !coordinator.operations.BeginDispatchCall(dispatch.operation) {
		return restoreCall{}, false
	}
	return restoreCall{issuer: coordinator.marker, dispatch: dispatch}, true
}

func (coordinator *OperationCoordinator) completeCallbackOwnedRestore(
	dispatch RestoreDispatch,
	accepted bool,
) DispatchResult {
	result := coordinator.completeCallbackOwnedDispatch(dispatch.operation, accepted)
	if !result.Superseded() {
		return result
	}
	settled, err := coordinator.store.abandonRestore(dispatch.restore)
	if err != nil {
		return DispatchResult{disposition: DispatchSuperseded, err: err}
	}
	if !settled {
		return DispatchResult{disposition: DispatchSuperseded, err: errors.New(
			"inline callback won but restore source reservation was already consumed",
		)}
	}
	return result
}

// completeRestoreAccepted promotes the target Attempt before activating the
// Registry operation. On a write failure the target Attempt remains durable,
// the source reservation is consumed, and the active Registry operation keeps
// callback/timeout settlement available.
func (coordinator *OperationCoordinator) completeRestoreAccepted(
	dispatch RestoreDispatch,
) DispatchResult {
	settled, err := coordinator.store.confirmRestore(dispatch.restore)
	if err != nil || !settled {
		completion := coordinator.operations.ActivateDispatch(dispatch.operation)
		if err == nil {
			err = ErrOperationSettlementGenerationUnavailable
		}
		if completion != operation.InitiationActivated {
			return DispatchResult{disposition: DispatchInvalid, err: fmt.Errorf(
				"activate restore after placement confirmation failure: outcome %d: %w",
				completion, err,
			)}
		}
		return DispatchResult{disposition: DispatchPreserved, err: err}
	}
	completion := coordinator.operations.ActivateDispatch(dispatch.operation)
	if completion != operation.InitiationActivated {
		return DispatchResult{disposition: DispatchInvalid, err: fmt.Errorf(
			"activate confirmed restore: Registry outcome %d", completion,
		)}
	}
	return DispatchResult{disposition: DispatchApplied}
}

func (coordinator *OperationCoordinator) restoreTargetPositivelyConfirmed(
	dispatch RestoreDispatch,
) bool {
	current := coordinator.store.Lookup(dispatch.restore.target.leaseUUID)
	if current.State() != StateConfirmed || current.Backend != dispatch.restore.target.backendName ||
		current.Attempt != "" {
		return false
	}
	id, err := lifecycleIDForOperation(dispatch.restore.target.operationID)
	if err != nil {
		return false
	}
	authorization, err := coordinator.store.authorizeLifecycle(dispatch.restore.target.leaseUUID, id)
	return err == nil && authorization.Authorized() && authorization.Backend() == dispatch.restore.target.backendName
}

// completeRestoreRefused consumes the Store's source reservation and clears
// the target Attempt before retiring the volatile initiation. A crash after
// the durable commit therefore cannot resurrect a known-unsent restore.
func (coordinator *OperationCoordinator) completeRestoreRefused(
	dispatch RestoreDispatch,
) DispatchResult {
	settled, err := coordinator.store.refuseRestore(dispatch.restore)
	if err != nil || !settled {
		if err == nil {
			err = ErrOperationSettlementGenerationUnavailable
		}
		completion := coordinator.operations.ActivateDispatch(dispatch.operation)
		if completion != operation.InitiationActivated {
			return DispatchResult{disposition: DispatchInvalid, err: fmt.Errorf(
				"preserve restore after placement refusal failure: outcome %d: %w", completion, err,
			)}
		}
		return DispatchResult{disposition: DispatchPreserved, err: err}
	}
	if coordinator.restoreTargetPositivelyConfirmed(dispatch) {
		completion := coordinator.operations.ActivateDispatch(dispatch.operation)
		if completion != operation.InitiationActivated {
			return DispatchResult{disposition: DispatchInvalid, err: fmt.Errorf(
				"activate positively confirmed restore: Registry outcome %d", completion,
			)}
		}
		return DispatchResult{disposition: DispatchSuperseded}
	}
	completion := coordinator.operations.AbortDispatch(dispatch.operation)
	if completion != operation.InitiationAborted {
		return DispatchResult{disposition: DispatchInvalid, err: fmt.Errorf(
			"abort durably refused restore: Registry outcome %d", completion,
		)}
	}
	return DispatchResult{disposition: DispatchApplied}
}

// completeRestoreAmbiguous consumes only the process-local source reservation;
// it leaves the target Attempt byte-for-byte unchanged before retiring the
// volatile initiation.
func (coordinator *OperationCoordinator) completeRestoreAmbiguous(
	dispatch RestoreDispatch,
) DispatchResult {
	settled, err := coordinator.store.abandonRestore(dispatch.restore)
	if err != nil || !settled {
		if err == nil {
			err = ErrOperationSettlementGenerationUnavailable
		}
		completion := coordinator.operations.ActivateDispatch(dispatch.operation)
		if completion != operation.InitiationActivated {
			return DispatchResult{disposition: DispatchInvalid, err: err}
		}
		return DispatchResult{disposition: DispatchPreserved, err: err}
	}
	completion := coordinator.operations.AbortDispatch(dispatch.operation)
	if completion != operation.InitiationAborted {
		return DispatchResult{disposition: DispatchInvalid, err: fmt.Errorf(
			"abort ambiguous restore: Registry outcome %d", completion,
		)}
	}
	return DispatchResult{disposition: DispatchPreserved}
}

// CompleteRestore is the sole synchronous restore settlement boundary. Restore
// has a different definitive-refusal vocabulary from provision; keeping both
// classifiers beside the joined mutations makes that distinction exhaustive
// and prevents application callers from selecting a terminal branch directly.
func (coordinator *OperationCoordinator) completeRestore(
	call restoreCall,
	callOutcome backend.RestoreCallOutcome,
) DispatchResult {
	callErr := callOutcome.Err()
	if !call.Valid() || call.issuer != coordinator.marker ||
		!coordinator.validRestoreDispatch(call.dispatch) {
		return DispatchResult{disposition: DispatchInvalid, err: errors.New("invalid restore call")}
	}
	dispatch := call.dispatch
	outcome := classifyRestoreCall(callOutcome)
	coordinator.dispatchMu.Lock()
	defer coordinator.dispatchMu.Unlock()
	var result DispatchResult
	switch {
	case coordinator.callbackOwnsDispatch(dispatch.operation):
		result = coordinator.completeCallbackOwnedRestore(dispatch, outcome == dispatchCallAccepted)
	case outcome == dispatchCallAccepted:
		result = coordinator.completeRestoreAccepted(dispatch)
	case outcome == dispatchCallRefused || outcome == dispatchCallNotDispatched:
		result = coordinator.completeRestoreRefused(dispatch)
	case outcome == dispatchCallAmbiguous:
		result = coordinator.completeRestoreAmbiguous(dispatch)
	default:
		result = DispatchResult{
			disposition: DispatchInvalid,
			err:         errors.New("invalid restore call outcome"),
		}
	}
	result = withCallOutcome(result, outcome, callErr)
	result.restoreRefusal = callOutcome.Refusal()
	return result
}

// AbortRestoreDispatch disposes a joined restore dispatch only while it is
// still provably pre-call.
func (coordinator *OperationCoordinator) abortRestoreDispatch(
	dispatch RestoreDispatch,
) DispatchResult {
	if !coordinator.validRestoreDispatch(dispatch) {
		return DispatchResult{disposition: DispatchInvalid, err: errors.New("invalid restore dispatch")}
	}
	coordinator.dispatchMu.Lock()
	defer coordinator.dispatchMu.Unlock()
	current, exists := coordinator.operations.Lookup(dispatch.Metadata().LeaseUUID())
	if !exists || current.ID() != dispatch.Metadata().ID() ||
		current.Phase() != operation.PhasePreparing {
		return DispatchResult{disposition: DispatchInvalid, err: errors.New(
			"restore dispatch is not awaiting its backend call",
		)}
	}
	settled, err := coordinator.store.refuseRestore(dispatch.restore)
	if err == nil && !settled {
		err = ErrOperationSettlementGenerationUnavailable
	}
	disposition := DispatchApplied
	if err != nil {
		disposition = DispatchPreserved
	} else if coordinator.restoreTargetPositivelyConfirmed(dispatch) {
		disposition = DispatchSuperseded
	}
	completion := coordinator.operations.AbortDispatch(dispatch.operation)
	if completion != operation.InitiationAborted && completion != operation.InitiationFinished {
		return DispatchResult{disposition: DispatchInvalid, err: errors.Join(
			err, fmt.Errorf("abort unsent restore: Registry outcome %d", completion),
		)}
	}
	return withCallOutcome(
		DispatchResult{disposition: disposition, err: err},
		dispatchCallNotDispatched,
		nil,
	)
}
