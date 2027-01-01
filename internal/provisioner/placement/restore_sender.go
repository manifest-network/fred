package placement

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

const restoreLeaseReadTimeout = 10 * time.Second

// One execution binding owns both physical paths. The first call has
// a start observer. A retry can only send the original journaled request.
type restoreSender struct {
	execution *ExecutionCoordinator
	observe   RestoreStartObserver
}

// readLease uses the exact chain reader bound beside this coordinator's
// Store/Registry/backend aggregate.
func (sender restoreSender) readLease(
	ctx context.Context,
	leaseUUID, expectedTenant string,
) exactLeaseObservation {
	if !sender.execution.Valid() || leaseUUID == "" {
		return observedLeaseUnknown{err: ErrInvalidRestoreCoordinator}
	}
	readCtx, cancel := context.WithTimeout(ctx, restoreLeaseReadTimeout)
	defer cancel()
	observation := sender.execution.controlPlane.observeLease(readCtx, leaseUUID, expectedTenant)
	if _, exact := observation.(observedExactLease); exact && readCtx.Err() != nil {
		return observedLeaseUnknown{err: readCtx.Err()}
	}
	return observation
}

// A retry belongs to a single unresolved target attempt. The backend,
// request, source and tenant are all derived from that attempt. The two
// Registry claims are held by the reconciliation sweep until Recover exits.
type restoreRetry struct {
	attempt        AttemptClaim
	target, source operation.LeaseClaim
}

// Snapshot before the RPC so a different source cannot inherit its result.
// The send gate compares it again under the lock that consumes the retry.
func (sender restoreSender) readRetrySource(ctx context.Context, claim AttemptClaim) (restoreSourceIdentity, error) {
	store := sender.execution.coordinator.store
	store.mu.RLock()
	before, err := store.restoreRetrySourceLocked(claim)
	store.mu.RUnlock()
	if err != nil {
		return restoreSourceIdentity{}, err
	}
	observation := sender.readLease(ctx, claim.restoreSourceLeaseUUID, claim.requestSnapshot.Tenant())
	source, exact := observation.(observedExactLease)
	if !exact {
		err := exactLeaseObservationError(observation)
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return restoreSourceIdentity{}, err
		}
		return restoreSourceIdentity{}, fmt.Errorf("re-read restore recovery source: %w", err)
	}
	if !source.mayHoldRetainedData() {
		return restoreSourceIdentity{}, errors.New("restore recovery source is not eligible to hold retained data")
	}
	return before, nil
}

// Both the first call and a retry use the exact journaled operation. No
// caller supplies a backend, request, approval or post-admission callback.
// Only values of these two types are admissible, including within
// placement. A pointer or an embedded method does not confer authority.
type restoreIntent interface {
	RestoreDispatch | restoreRetry
	restoreAttempt() AttemptToken
}

func (dispatch RestoreDispatch) restoreAttempt() AttemptToken { return dispatch.restore.target }
func (retry restoreRetry) restoreAttempt() AttemptToken       { return retry.attempt.attemptToken() }

// sendRestore is the only physical send. All external work precedes the
// final admission except for the start notification and the call itself.
// After admission even a cancellation may represent a completed restore.
func sendRestore[I restoreIntent](ctx context.Context, sender restoreSender, intent I) (restoreCall, backend.RestoreCallOutcome, error) {
	var noCall restoreCall
	var unsent backend.RestoreCallOutcome
	if !sender.execution.Valid() {
		return noCall, unsent, ErrInvalidRestoreCoordinator
	}
	coordinator := sender.execution.coordinator
	target := intent.restoreAttempt()
	if !target.Valid() || target.issuer != coordinator.store || target.operationKind != operation.KindRestore {
		return noCall, unsent, ErrInvalidAttemptToken
	}
	client, err := exactBackend(sender.execution.backends, target.backendName)
	if err != nil {
		return noCall, unsent, err
	}
	if backend.IsFenced(client) {
		return noCall, unsent, backend.ErrBackendFenced
	}
	request := target.requestSnapshot
	delivery, err := coordinator.attestRestore(backend.RestoreRequest{
		LeaseUUID: target.leaseUUID, FromLeaseUUID: target.restoreSourceLeaseUUID,
		Tenant: request.Tenant(), ProviderUUID: request.ProviderUUID(), Items: request.Items(),
		CallbackURL: target.callbackPair.OperationURL(), LifecycleCallbackURL: target.callbackPair.LifecycleURL(),
	})
	if err != nil {
		return noCall, unsent, err
	}
	var source restoreSourceIdentity
	if retry, recovering := any(intent).(restoreRetry); recovering {
		source, err = sender.readRetrySource(ctx, retry.attempt)
		if err != nil {
			return noCall, unsent, err
		}
	}
	if err := coordinator.store.reattestRuntimeAuthority(); err != nil {
		return noCall, unsent, err
	}
	call, err := admitRestoreCall(sender, ctx.Done(), intent, source)
	if err != nil {
		// Do not call user-defined context methods under either lock.
		if err == context.Canceled {
			if cause := ctx.Err(); cause != nil {
				err = cause
			}
		}
		return noCall, unsent, err
	}
	observeRestoreStart(sender.observe, target.leaseUUID, target.backendName)
	return call, invokeRestore(ctx, client, delivery), nil
}

// admitRestoreCall consumes the send right once while both the Store
// evidence and Registry claims are current. The order is dispatchMu,
// Store, then the short Registry transition. Neither backend resolution
// nor an observer, filesystem probe or chain read runs under these locks.
func admitRestoreCall[I restoreIntent](sender restoreSender, done <-chan struct{}, intent I, before restoreSourceIdentity) (restoreCall, error) {
	coordinator := sender.execution.coordinator
	target := intent.restoreAttempt()
	coordinator.dispatchMu.Lock()
	defer coordinator.dispatchMu.Unlock()
	store := coordinator.store
	store.mu.Lock()
	defer store.mu.Unlock()
	var noCall restoreCall
	if err := store.runtimeAuthorityFailure(); err != nil {
		return noCall, err
	}
	if err := store.validateConfiguredBackendLocked(target.backendName); err != nil {
		return noCall, err
	}
	if err := store.unprojectedPositiveErrorLocked(target.leaseUUID); err != nil {
		return noCall, err
	}
	switch issued := any(intent).(type) {
	case RestoreDispatch:
		if err := store.checkRestoreDispatchLocked(issued.restore); err != nil {
			return noCall, err
		}
		select {
		case <-done:
			return noCall, context.Canceled
		default:
		}
		bound, ok := coordinator.bindRestoreBackendLocked(issued)
		if !ok {
			return noCall, ErrOperationSettlementGenerationUnavailable
		}
		call, ok := coordinator.beginRestoreCallLocked(bound)
		if !ok {
			return noCall, ErrOperationSettlementGenerationUnavailable
		}
		return call, nil
	case restoreRetry:
		current, err := store.restoreRetrySourceLocked(issued.attempt)
		if err != nil {
			return noCall, err
		}
		if !current.sameSource(before) {
			return noCall, ErrRestoreSourceUnavailable
		}
		if !coordinator.operations.HoldsLeaseClaim(issued.target, target.leaseUUID) ||
			!coordinator.operations.HoldsLeaseClaim(issued.source, target.restoreSourceLeaseUUID) {
			return noCall, ErrInvalidAttemptToken
		}
		select {
		case <-done:
			return noCall, context.Canceled
		default:
		}
		slot := store.attemptClaims[target.leaseUUID]
		slot.restoreSent = true
		store.attemptClaims[target.leaseUUID] = slot
		return noCall, nil
	default:
		return noCall, ErrInvalidRestoreClaim
	}
}
