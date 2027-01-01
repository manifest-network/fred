package placement

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/leaseitems"
	"github.com/manifest-network/fred/internal/provisioner/operation"
	"github.com/manifest-network/fred/internal/provisioner/payload"
)

var ErrInvalidRestoreCoordinator = errors.New("restore coordinator is invalid")

// RestoreApplicationDisposition is the closed result of the construction-bound
// restore transaction. The zero value is invalid.
type RestoreApplicationDisposition uint8

const (
	RestoreApplicationInvalid RestoreApplicationDisposition = iota
	RestoreApplicationAccepted
	RestoreApplicationTargetNotPending
	RestoreApplicationSourceNotFound
	RestoreApplicationSourceUnavailable
	RestoreApplicationSourceBusy
	RestoreApplicationTargetBusy
	RestoreApplicationServiceUnavailable
	RestoreApplicationNotRetained
	RestoreApplicationBackendRejected
	// RestoreApplicationSourceLost: the source's data lived on a backend an
	// operator retired as irrecoverably lost.
	RestoreApplicationSourceLost
	// RestoreApplicationTargetBillingOnly: the target lease is billed but never
	// deployed, so nothing may be restored into it.
	RestoreApplicationTargetBillingOnly
	// RestoreApplicationTargetHasPayload: the target already holds a tenant
	// payload, so it is provisioned from that manifest instead (ENG-2117).
	RestoreApplicationTargetHasPayload
	// RestoreApplicationInventoryReconciling: placement refused admission only
	// because the inventory sweep still collecting has not yet projected a
	// lease this restore touches. Nothing was written, and that sweep's
	// projection is the next event that can admit the restore (ENG-2161).
	RestoreApplicationInventoryReconciling
	// RestoreApplicationAlreadyAccepted: the request repeats a restore a
	// backend has already accepted, into the same target from the same
	// source. Nothing is dispatched; the tenant gets the answer the first
	// request earned, which it may never have received.
	RestoreApplicationAlreadyAccepted
)

// RestoreApplicationRequest carries only authenticated identities. It cannot
// carry a chain lease, backend, callback destination, or settlement outcome.
type RestoreApplicationRequest struct {
	targetLeaseUUID string
	tenant          string
	sourceLeaseUUID string
}

func NewRestoreApplicationRequest(
	targetLeaseUUID, tenant, sourceLeaseUUID string,
) (RestoreApplicationRequest, error) {
	if targetLeaseUUID == "" || tenant == "" || sourceLeaseUUID == "" ||
		targetLeaseUUID == sourceLeaseUUID {
		return RestoreApplicationRequest{}, errors.New("restore request is incomplete")
	}
	return RestoreApplicationRequest{
		targetLeaseUUID: targetLeaseUUID, tenant: tenant,
		sourceLeaseUUID: sourceLeaseUUID,
	}, nil
}

func (request RestoreApplicationRequest) valid() bool {
	return request.targetLeaseUUID != "" && request.tenant != "" &&
		request.sourceLeaseUUID != "" && request.targetLeaseUUID != request.sourceLeaseUUID
}

// RestoreApplicationResult exposes observations only. Physical outcome and
// durable settlement are derived and applied inside RestoreCoordinator.
type RestoreApplicationResult struct {
	disposition   RestoreApplicationDisposition
	backendName   string
	callErr       error
	err           error
	callRefusal   backend.RestoreRefusal
	notDispatched bool
}

func (result RestoreApplicationResult) Disposition() RestoreApplicationDisposition {
	return result.disposition
}
func (result RestoreApplicationResult) BackendName() string { return result.backendName }
func (result RestoreApplicationResult) CallErr() error      { return result.callErr }
func (result RestoreApplicationResult) Err() error          { return result.err }
func (result RestoreApplicationResult) DefinitivelyRefused() bool {
	return result.Refusal() != backend.RestoreRefusalNone
}

// Refusal is the settled application verdict. A coded backend response alone
// cannot authorize a permanent rejection or a failed lifecycle event.
func (result RestoreApplicationResult) Refusal() backend.RestoreRefusal {
	if result.disposition != RestoreApplicationBackendRejected {
		return backend.RestoreRefusalNone
	}
	return result.callRefusal
}

// CallRefusedForCapacity records the backend's transport verdict for metrics,
// including a response whose rollback could not be committed.
func (result RestoreApplicationResult) CallRefusedForCapacity() bool {
	return result.callRefusal == backend.RestoreRefusalCapacity
}

func (result RestoreApplicationResult) NotDispatched() bool { return result.notDispatched }

// RestoreCoordinator is the construction-bound authority for one restore
// application service. It closes over one exact Store/Registry pair, so lease
// exclusion, initiation, durable source/target admission, and synchronous
// settlement cannot be assembled from unrelated collaborators. Its zero value
// is invalid.
type RestoreCoordinator struct {
	sender   restoreSender
	payloads *payload.Store
}

// RestoreCoordinator is minted from a provision authority, whose payload store
// is the one its execution coordinator bound first (ErrPayloadStoreRebound
// refuses any other). Restore admission therefore reads exactly the store
// every PayloadAdmitter of that execution inserts into, and a target holding a
// payload is refused under the same lease claim. A nil payload store holds no
// payloads, because its admitters store none.
func (authority *ProvisionCoordinator) RestoreCoordinator(
	observe RestoreStartObserver,
) (*RestoreCoordinator, error) {
	if !authority.Valid() {
		return nil, ErrInvalidRestoreCoordinator
	}
	return &RestoreCoordinator{
		sender:   restoreSender{execution: authority.coordinator.execution, observe: observe},
		payloads: authority.payloads,
	}, nil
}

func (authority *RestoreCoordinator) Valid() bool {
	return authority != nil && authority.sender.execution.Valid()
}

// ExecuteApplication owns restore authorization, exact source/target
// exclusion, durable write-ahead admission, backend invocation, and settlement.
// No intermediate claim, route, dispatch token, or caller-selected outcome
// crosses this boundary.
func (authority *RestoreCoordinator) ExecuteApplication(
	ctx context.Context,
	request RestoreApplicationRequest,
) RestoreApplicationResult {
	if !authority.Valid() || !request.valid() {
		return RestoreApplicationResult{
			disposition: RestoreApplicationInvalid,
			err:         errors.New("invalid restore application authority"),
		}
	}

	coordinator := authority.sender.execution.coordinator
	sourceObservation := authority.sender.readLease(
		ctx, request.sourceLeaseUUID, request.tenant,
	)
	switch observed := sourceObservation.(type) {
	case observedExactLease:
		if !observed.mayHoldRetainedData() {
			return RestoreApplicationResult{disposition: RestoreApplicationNotRetained}
		}
	case observedLeaseUnauthorized:
		return RestoreApplicationResult{
			disposition: RestoreApplicationSourceNotFound,
			err:         errors.New("restore source is not owned by the authenticated tenant and provider"),
		}
	case observedLeaseUnknown, observedLeaseNotFound:
		return RestoreApplicationResult{
			disposition: RestoreApplicationSourceUnavailable,
			err:         fmt.Errorf("read restore source lease: %w", exactLeaseObservationError(observed)),
		}
	default:
		return RestoreApplicationResult{
			disposition: RestoreApplicationSourceUnavailable,
			err:         ErrInvalidRestoreCoordinator,
		}
	}

	claims, outcome := coordinator.operations.TryClaimLeasePairNow(request.sourceLeaseUUID, request.targetLeaseUUID)
	switch outcome {
	case operation.LeasePairSourceBusy:
		return RestoreApplicationResult{disposition: RestoreApplicationSourceBusy}
	case operation.LeasePairTargetBusy:
		return RestoreApplicationResult{disposition: RestoreApplicationTargetBusy}
	case operation.LeasePairAcquired:
		defer func() {
			if !coordinator.operations.ReleaseLeasePair(claims) {
				slog.Error("failed to release restore lease pair", "source", request.sourceLeaseUUID, "target", request.targetLeaseUUID)
			}
		}()
	default:
		return RestoreApplicationResult{
			disposition: RestoreApplicationServiceUnavailable,
			err:         fmt.Errorf("claim restore lifecycle leases: outcome %d", outcome),
		}
	}

	// Select and reserve the exact source before the target chain read. A
	// Registry claim excludes lifecycle commands, while the Store reservation
	// also fences inventory captured before those Registry claims existed.
	source, err := coordinator.store.reserveRestoreSourceFor(request.sourceLeaseUUID, claims.ID())
	if err != nil {
		// A restore consumes its source, so a repeat of it can find none. It
		// is answered as the restore it repeats, not as a missing source.
		if repeated, ok := authority.repeatedAcceptedRestore(ctx, request); ok {
			return repeated
		}
		return restoreAdmissionApplicationFailure(err)
	}
	defer coordinator.store.releaseRestoreSource(source)
	if client, err := exactBackend(authority.sender.execution.backends, source.backendName); err == nil && backend.IsFenced(client) {
		// The retained data lives on a fenced backend. Refuse before any
		// target admission rather than journal a restore it cannot be asked.
		return RestoreApplicationResult{
			disposition: RestoreApplicationSourceUnavailable,
			err:         fmt.Errorf("restore source backend %q: %w", source.backendName, backend.ErrBackendFenced),
		}
	}

	targetObservation := authority.sender.readLease(
		ctx, request.targetLeaseUUID, request.tenant,
	)
	var targetLease *billingtypes.Lease
	switch target := targetObservation.(type) {
	case observedExactLease:
		targetLease = &target.lease
	case observedLeaseUnauthorized:
		return RestoreApplicationResult{
			disposition: RestoreApplicationInvalid,
			err:         errors.New("restore request is not authorized for current target lease"),
		}
	case observedLeaseUnknown, observedLeaseNotFound:
		return RestoreApplicationResult{
			disposition: RestoreApplicationServiceUnavailable,
			err:         fmt.Errorf("read restore target lease: %w", exactLeaseObservationError(target)),
		}
	default:
		return RestoreApplicationResult{
			disposition: RestoreApplicationServiceUnavailable,
			err:         ErrInvalidRestoreCoordinator,
		}
	}
	// A restore deploys a workload into the target exactly as a provision
	// does, so it needs the same classifier-issued capability. Billing-only is
	// decided before the state: Fred acknowledges such a lease as soon as it
	// sees it, so the target can already be ACTIVE, and the refusal must still
	// say why.
	targetClass := coordinator.classify(targetLease)
	if targetClass.BillingOnly() {
		return RestoreApplicationResult{disposition: RestoreApplicationTargetBillingOnly}
	}
	if repeated, ok := authority.acceptedRestoreInto(request, targetLease); ok {
		return repeated
	}
	if targetLease.State != billingtypes.LEASE_STATE_PENDING {
		return RestoreApplicationResult{disposition: RestoreApplicationTargetNotPending}
	}
	deployableTarget, isDeployable := targetClass.Deployable()
	if !isDeployable {
		return RestoreApplicationResult{
			disposition: RestoreApplicationServiceUnavailable,
			err:         fmt.Errorf("restore target lease %s cannot be classified for deployment", request.targetLeaseUUID),
		}
	}
	// Every payload insert holds this lease claim, so the answer holds until
	// the claim is released, and once the restore below is admitted,
	// PayloadAdmitter refuses every later upload (ENG-2117).
	if authority.payloads != nil {
		hasPayload, err := authority.payloads.Has(request.targetLeaseUUID)
		if err != nil {
			return RestoreApplicationResult{
				disposition: RestoreApplicationServiceUnavailable,
				err:         fmt.Errorf("read restore target payload: %w", err),
			}
		}
		if hasPayload {
			return RestoreApplicationResult{disposition: RestoreApplicationTargetHasPayload}
		}
	}
	if err := ctx.Err(); err != nil {
		return RestoreApplicationResult{disposition: RestoreApplicationServiceUnavailable, err: err}
	}
	items := leaseitems.FromLease(targetLease)
	restoreInitiation, err := operation.NewRestoreInitiation(
		request.targetLeaseUUID, request.tenant, items,
	)
	if err != nil {
		return RestoreApplicationResult{
			disposition: RestoreApplicationServiceUnavailable, err: err,
		}
	}
	initiated := coordinator.operations.TryInitiateRestoreClaimed(
		claims, restoreInitiation,
	)
	if !initiated.Started() {
		if initiated.Outcome() == operation.TrackBusy {
			return RestoreApplicationResult{disposition: RestoreApplicationTargetBusy}
		}
		return RestoreApplicationResult{
			disposition: RestoreApplicationServiceUnavailable,
			err:         fmt.Errorf("register claimed restore operation: outcome %d", initiated.Outcome()),
		}
	}
	initiation := initiated.Capability()
	abortBeforePlacement := func(cause error) RestoreApplicationResult {
		coordinator.store.releaseRestoreSource(source)
		completion := coordinator.operations.AbortInitiation(initiation)
		if completion != operation.InitiationAborted && completion != operation.InitiationFinished {
			slog.Error("failed to abort restore initiation before placement admission",
				"lease_uuid", request.targetLeaseUUID, "completion", completion)
		}
		return RestoreApplicationResult{
			disposition: RestoreApplicationServiceUnavailable, err: cause,
		}
	}
	requestSnapshot, err := coordinator.store.MintBackendRequestSnapshot(deployableTarget)
	if err != nil {
		return abortBeforePlacement(fmt.Errorf("bind exact restore backend request: %w", err))
	}
	callbackPair, err := authority.sender.execution.callbacks.ForOperation(initiation.ID())
	if err != nil {
		return abortBeforePlacement(fmt.Errorf("mint restore callback routes: %w", err))
	}
	if err := ctx.Err(); err != nil {
		return abortBeforePlacement(err)
	}
	dispatch, backendName, err := coordinator.admitRestoreDispatch(
		initiation,
		coordinator.store.CurrentAdmissionBaseline(), source,
		request.targetLeaseUUID, requestSnapshot, callbackPair,
	)
	if err != nil {
		failure := restoreAdmissionApplicationFailure(err)
		failure.backendName = backendName
		return failure
	}
	settlement := authority.execute(ctx, dispatch)
	if settlement.CallAccepted() || settlement.Superseded() {
		return RestoreApplicationResult{
			disposition: RestoreApplicationAccepted, backendName: backendName,
			err: settlement.Err(),
		}
	}
	callErr := settlement.CallErr()
	if callErr == nil {
		callErr = settlement.Err()
	}
	if settlement.CallErr() == nil && settlement.Err() != nil {
		failure := restoreAdmissionApplicationFailure(settlement.Err())
		failure.backendName = backendName
		return failure
	}
	disposition := RestoreApplicationBackendRejected
	if (settlement.CallDefinitivelyRefused() || settlement.CallNotDispatched()) && !settlement.Applied() {
		// Even if the transport never sent this request, recovery can still
		// deliver a durable attempt whose rollback did not commit.
		disposition = RestoreApplicationServiceUnavailable
	}
	return RestoreApplicationResult{
		disposition: disposition,
		backendName: backendName, callErr: callErr, err: settlement.Err(),
		callRefusal: settlement.RestoreRefusal(), notDispatched: settlement.CallNotDispatched(),
	}
}

// acceptedRestoreInto reports whether the request repeats a restore a backend
// has already accepted: the target's confirmed placement still carries the
// operation that produced it, a restore from the same source. The caller
// holds the target's lease claim, so that restore is no longer running here,
// and has read targetLease as the authenticated tenant.
//
// A tenant repeats a restore when it got no answer, or an error, for one the
// backend took: its answer can be lost on its way to the provider. Refusing
// the repeat would tell the tenant that the restore cannot happen, so it gets
// the first request's answer instead: accepted. As after any accepted
// restore, the lease's status says how it ended.
func (authority *RestoreCoordinator) acceptedRestoreInto(
	request RestoreApplicationRequest,
	targetLease *billingtypes.Lease,
) (RestoreApplicationResult, bool) {
	if targetLease == nil {
		return RestoreApplicationResult{}, false
	}
	// The restored workload runs before the provider's acknowledgement is on
	// chain, so the lease is pending for a moment after the restore is done.
	// A lease in any other state is not the live product of a restore.
	if targetLease.State != billingtypes.LEASE_STATE_PENDING &&
		targetLease.State != billingtypes.LEASE_STATE_ACTIVE {
		return RestoreApplicationResult{}, false
	}
	backendName, repeat := authority.RestoreRepeat(request)
	if repeat != RestoreRepeatAccepted {
		return RestoreApplicationResult{}, false
	}
	return RestoreApplicationResult{
		disposition: RestoreApplicationAlreadyAccepted, backendName: backendName,
	}, true
}

// RestoreRepeat reports what the placement of the request's target says about
// a restore from the request's source, and the backend it names. It reads
// durable placement state only: no chain read, no lease claim, no backend
// call.
//
// It answers for a caller that has itself authenticated the tenant against
// the target lease and observed it ACTIVE. A restore's target becomes active
// only once the restore succeeded, so for such a caller Accepted means the
// request repeats a restore that is done. Unresolved means the same restore
// is still being settled: the success callback acknowledges the lease on
// chain before it confirms the placement, so an ACTIVE target can still
// carry the attempt for a moment.
func (authority *RestoreCoordinator) RestoreRepeat(request RestoreApplicationRequest) (string, RestoreRepeat) {
	if !authority.Valid() || !request.valid() {
		return "", RestoreRepeatNone
	}
	return authority.sender.execution.coordinator.store.restoreRepeat(
		request.targetLeaseUUID, request.sourceLeaseUUID,
	)
}

// repeatedAcceptedRestore is acceptedRestoreInto for a caller that has not
// read the target lease yet. A target it cannot read as the authenticated
// tenant is no repeat.
func (authority *RestoreCoordinator) repeatedAcceptedRestore(
	ctx context.Context,
	request RestoreApplicationRequest,
) (RestoreApplicationResult, bool) {
	target, exact := authority.sender.readLease(
		ctx, request.targetLeaseUUID, request.tenant,
	).(observedExactLease)
	if !exact {
		return RestoreApplicationResult{}, false
	}
	return authority.acceptedRestoreInto(request, &target.lease)
}

func restoreAdmissionApplicationFailure(err error) RestoreApplicationResult {
	if inventorySweepPending(err) {
		return RestoreApplicationResult{disposition: RestoreApplicationInventoryReconciling, err: err}
	}
	disposition := RestoreApplicationServiceUnavailable
	switch {
	case errors.Is(err, ErrRestoreSourceNotFound):
		disposition = RestoreApplicationSourceNotFound
	case errors.Is(err, ErrRestoreSourceClaimed):
		disposition = RestoreApplicationSourceBusy
	case errors.Is(err, ErrRestoreTargetClaimed),
		errors.Is(err, ErrRestoreTargetUnavailable),
		errors.Is(err, ErrAttemptConflict):
		disposition = RestoreApplicationTargetBusy
	case errors.Is(err, ErrRestoreSourceUnavailable):
		disposition = RestoreApplicationSourceUnavailable
	case errors.Is(err, ErrPlacementLost):
		disposition = RestoreApplicationSourceLost
	}
	return RestoreApplicationResult{disposition: disposition, err: err}
}

func (authority *RestoreCoordinator) execute(
	ctx context.Context,
	dispatch RestoreDispatch,
) DispatchResult {
	if !authority.Valid() {
		return DispatchResult{err: ErrInvalidRestoreCoordinator}
	}
	if !dispatch.Valid() || dispatch.issuer != authority.sender.execution.issuer {
		return DispatchResult{disposition: DispatchInvalid, err: ErrInvalidRestoreCoordinator}
	}
	call, outcome, err := sendRestore(ctx, authority.sender, dispatch)
	if err != nil {
		return authority.abortInvalidRestore(dispatch, err)
	}
	return authority.sender.execution.coordinator.completeRestore(call, outcome)
}

func (authority *RestoreCoordinator) abortInvalidRestore(
	dispatch RestoreDispatch,
	cause error,
) DispatchResult {
	result := authority.sender.execution.coordinator.abortRestoreDispatch(dispatch)
	if result.err != nil {
		result.err = errors.Join(cause, result.err)
	} else {
		result.err = cause
	}
	return result
}
