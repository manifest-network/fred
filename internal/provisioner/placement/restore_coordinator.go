package placement

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/leaseitems"
	"github.com/manifest-network/fred/internal/provisioner/operation"
	"github.com/manifest-network/fred/internal/provisioner/payload"
	"github.com/manifest-network/fred/internal/util"
)

var ErrInvalidRestoreCoordinator = errors.New("restore coordinator is invalid")

const restoreLeaseReadTimeout = 10 * time.Second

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
	refusal       backend.RestoreRefusal
	notDispatched bool
}

func (result RestoreApplicationResult) Disposition() RestoreApplicationDisposition {
	return result.disposition
}
func (result RestoreApplicationResult) BackendName() string { return result.backendName }
func (result RestoreApplicationResult) CallErr() error      { return result.callErr }
func (result RestoreApplicationResult) Err() error          { return result.err }
func (result RestoreApplicationResult) DefinitivelyRefused() bool {
	return result.refusal != backend.RestoreRefusalNone
}
func (result RestoreApplicationResult) Refusal() backend.RestoreRefusal {
	return result.refusal
}
func (result RestoreApplicationResult) NotDispatched() bool { return result.notDispatched }

// RestoreCoordinator is the construction-bound authority for one restore
// application service. It closes over one exact Store/Registry pair, so lease
// exclusion, initiation, durable source/target admission, and synchronous
// settlement cannot be assembled from unrelated collaborators. Its zero value
// is invalid.
type RestoreCoordinator struct {
	coordinator  *OperationCoordinator
	issuer       *operationCoordinatorMarker
	backends     backendRuntime
	providerUUID string
	controlPlane *boundProviderControlPlane
	callbacks    *CallbackRouteFactory
	observe      RestoreStartObserver
	payloads     *payload.Store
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
		coordinator: authority.coordinator, issuer: authority.issuer,
		backends:     authority.backends,
		providerUUID: authority.providerUUID,
		controlPlane: authority.controlPlane, callbacks: authority.callbacks,
		observe: observe, payloads: authority.payloads,
	}, nil
}

func (authority *RestoreCoordinator) Valid() bool {
	return authority != nil && authority.coordinator != nil &&
		authority.coordinator.Valid() && authority.issuer == authority.coordinator.marker &&
		!util.IsNilInterface(authority.backends) && authority.providerUUID != "" &&
		authority.controlPlane != nil && authority.controlPlane.validFor(authority.coordinator.execution) &&
		authority.callbacks.Valid()
}

// ReadLease uses the exact chain reader bound beside this coordinator's
// Store/Registry/backend aggregate.
func (authority *RestoreCoordinator) readLease(
	ctx context.Context,
	leaseUUID, expectedTenant string,
) exactLeaseObservation {
	if !authority.Valid() || leaseUUID == "" {
		return observedLeaseUnknown{err: ErrInvalidRestoreCoordinator}
	}
	readCtx, cancel := context.WithTimeout(ctx, restoreLeaseReadTimeout)
	defer cancel()
	return authority.controlPlane.observeLease(readCtx, leaseUUID, expectedTenant)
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

	sourceObservation := authority.readLease(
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

	firstUUID, secondUUID := request.sourceLeaseUUID, request.targetLeaseUUID
	firstIsSource := true
	if secondUUID < firstUUID {
		firstUUID, secondUUID = secondUUID, firstUUID
		firstIsSource = false
	}
	first := authority.coordinator.operations.TryClaimLeaseNow(firstUUID)
	if !first.Acquired() {
		return restoreClaimApplicationFailure(first.Outcome(), firstIsSource)
	}
	second := authority.coordinator.operations.TryClaimLeaseNow(secondUUID)
	if !second.Acquired() {
		if !authority.coordinator.operations.ReleaseLease(first.Claim()) {
			slog.Error("failed to release partial restore lease claim", "lease_uuid", firstUUID)
		}
		return restoreClaimApplicationFailure(second.Outcome(), !firstIsSource)
	}
	var sourceClaim, targetClaim operation.LeaseClaim
	if firstIsSource {
		sourceClaim, targetClaim = first.Claim(), second.Claim()
	} else {
		targetClaim, sourceClaim = first.Claim(), second.Claim()
	}
	defer func() {
		if !authority.coordinator.operations.ReleaseLease(targetClaim) {
			slog.Error("failed to release restore target lease claim", "lease_uuid", request.targetLeaseUUID)
		}
		if !authority.coordinator.operations.ReleaseLease(sourceClaim) {
			slog.Error("failed to release restore source lease claim", "lease_uuid", request.sourceLeaseUUID)
		}
	}()

	// Select and reserve the exact source before the target chain read. A
	// Registry claim excludes lifecycle commands, while the Store reservation
	// also fences inventory captured before those Registry claims existed.
	source, err := authority.coordinator.store.reserveRestoreSource(request.sourceLeaseUUID)
	if err != nil {
		// A restore consumes its source, so a repeat of it can find none. It
		// is answered as the restore it repeats, not as a missing source.
		if repeated, ok := authority.repeatedAcceptedRestore(ctx, request); ok {
			return repeated
		}
		return restoreAdmissionApplicationFailure(err)
	}
	defer authority.coordinator.store.releaseRestoreSource(source)
	if client, err := exactBackend(authority.backends, source.backendName); err == nil && backend.IsFenced(client) {
		// The retained data lives on a fenced backend. Refuse before any
		// target admission rather than journal a restore it cannot be asked.
		return RestoreApplicationResult{
			disposition: RestoreApplicationSourceUnavailable,
			err:         fmt.Errorf("restore source backend %q: %w", source.backendName, backend.ErrBackendFenced),
		}
	}

	targetObservation := authority.readLease(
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
	targetClass := authority.coordinator.classify(targetLease)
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
	items := leaseitems.FromLease(targetLease)
	restoreInitiation, err := operation.NewRestoreInitiation(
		request.targetLeaseUUID, request.tenant, items,
	)
	if err != nil {
		return RestoreApplicationResult{
			disposition: RestoreApplicationServiceUnavailable, err: err,
		}
	}
	initiated := authority.coordinator.operations.TryInitiateRestoreClaimed(
		targetClaim, restoreInitiation,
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
		completion := authority.coordinator.operations.AbortInitiation(initiation)
		if completion != operation.InitiationAborted && completion != operation.InitiationFinished {
			slog.Error("failed to abort restore initiation before placement admission",
				"lease_uuid", request.targetLeaseUUID, "completion", completion)
		}
		return RestoreApplicationResult{
			disposition: RestoreApplicationServiceUnavailable, err: cause,
		}
	}
	requestSnapshot, err := authority.coordinator.store.MintBackendRequestSnapshot(deployableTarget)
	if err != nil {
		return abortBeforePlacement(fmt.Errorf("bind exact restore backend request: %w", err))
	}
	callbackPair, err := authority.callbacks.ForOperation(initiation.ID())
	if err != nil {
		return abortBeforePlacement(fmt.Errorf("mint restore callback routes: %w", err))
	}
	dispatch, backendName, err := authority.coordinator.admitRestoreDispatch(
		initiation,
		authority.coordinator.store.CurrentAdmissionBaseline(), source,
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
	return RestoreApplicationResult{
		disposition: RestoreApplicationBackendRejected,
		backendName: backendName, callErr: callErr, err: settlement.Err(),
		refusal: settlement.RestoreRefusal(), notDispatched: settlement.CallNotDispatched(),
	}
}

func restoreClaimApplicationFailure(outcome operation.LeaseClaimOutcome, isSource bool) RestoreApplicationResult {
	if outcome == operation.LeaseClaimBusy {
		if isSource {
			return RestoreApplicationResult{disposition: RestoreApplicationSourceBusy}
		}
		return RestoreApplicationResult{disposition: RestoreApplicationTargetBusy}
	}
	return RestoreApplicationResult{
		disposition: RestoreApplicationServiceUnavailable,
		err:         fmt.Errorf("claim restore lifecycle leases: outcome %d", outcome),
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
	return authority.coordinator.store.restoreRepeat(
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
	target, exact := authority.readLease(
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
	if !dispatch.Valid() || dispatch.issuer != authority.issuer {
		return DispatchResult{disposition: DispatchInvalid, err: ErrInvalidRestoreCoordinator}
	}
	claim := dispatch.restore
	backendClient, err := exactBackend(authority.backends, claim.backendName)
	if err != nil {
		return authority.abortInvalidRestore(dispatch, err)
	}
	requestSnapshot := claim.requestSnapshot
	request := backend.RestoreRequest{
		LeaseUUID: claim.targetLeaseUUID, FromLeaseUUID: claim.sourceLeaseUUID,
		Tenant: requestSnapshot.Tenant(), ProviderUUID: requestSnapshot.ProviderUUID(),
		Items:                requestSnapshot.Items(),
		CallbackURL:          claim.callbackPair.OperationURL(),
		LifecycleCallbackURL: claim.callbackPair.LifecycleURL(),
	}
	// Attest before the calling phase, so a refusal aborts the dispatch as
	// never sent.
	delivery, err := authority.coordinator.attestRestore(request)
	if err != nil {
		return authority.abortInvalidRestore(dispatch, err)
	}
	bound, boundOK := authority.coordinator.bindRestoreBackend(dispatch)
	if !boundOK {
		return authority.abortInvalidRestore(dispatch, errors.New("restore dispatch did not bind its backend"))
	}
	call, calling := authority.coordinator.beginRestoreCall(bound)
	if !calling {
		return authority.abortInvalidRestore(dispatch, errors.New("restore dispatch did not enter calling phase"))
	}
	observeRestoreStart(authority.observe, claim.targetLeaseUUID, claim.backendName)
	return authority.coordinator.completeRestore(call, invokeRestore(ctx, backendClient, delivery))
}

func (authority *RestoreCoordinator) abortInvalidRestore(
	dispatch RestoreDispatch,
	cause error,
) DispatchResult {
	result := authority.coordinator.abortRestoreDispatch(dispatch)
	if result.err != nil {
		result.err = errors.Join(cause, result.err)
	} else {
		result.err = cause
	}
	return result
}
