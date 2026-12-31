package placement

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/maintenanceid"
	"github.com/manifest-network/fred/internal/provisioner/operation"
	"github.com/manifest-network/fred/internal/util"
)

var ErrInvalidMaintenanceCoordinator = errors.New("maintenance coordinator is invalid")

const maintenanceChainReadTimeout = 10 * time.Second

type maintenanceCoordinatorMarker struct{ _ byte }

// MaintenanceCoordinator is the construction-bound authority for maintenance
// command admission, chain reauthorization, backend-outcome classification,
// durable settlement, recovery, and its matching Registry lease exclusion.
// Its zero value is invalid and its components cannot be independently
// replaced.
type MaintenanceCoordinator struct {
	coordinator  *OperationCoordinator
	issuer       *operationCoordinatorMarker
	marker       *maintenanceCoordinatorMarker
	providerUUID string
	controlPlane *boundProviderControlPlane
	backends     backendRuntime
	payloads     MaintenancePayloadPersister
}

// MaintenanceCoordinator binds the chain reader and provider identity to the
// exact Store+Registry pair. Downstream services receive this purpose facet,
// never independently swappable chain and durable authorities.
func (execution *ExecutionCoordinator) MaintenanceCoordinator(
	payloads MaintenancePayloadPersister,
) (*MaintenanceCoordinator, error) {
	controlPlane, err := execution.providerControlPlane()
	if err != nil {
		return nil, ErrInvalidMaintenanceCoordinator
	}
	if util.IsNilInterface(payloads) {
		payloads = nil
	}
	return &MaintenanceCoordinator{
		coordinator: execution.coordinator, issuer: execution.issuer,
		marker:       &maintenanceCoordinatorMarker{},
		providerUUID: execution.coordinator.store.providerUUID, controlPlane: controlPlane,
		backends: execution.backends, payloads: payloads,
	}, nil
}

func (authority *MaintenanceCoordinator) Valid() bool {
	return authority != nil && authority.coordinator != nil && authority.marker != nil &&
		authority.coordinator.Valid() && authority.issuer == authority.coordinator.marker &&
		authority.providerUUID != "" && authority.providerUUID == authority.coordinator.store.providerUUID &&
		authority.controlPlane != nil && authority.controlPlane.validFor(authority.coordinator.execution) &&
		!util.IsNilInterface(authority.backends)
}

func (authority *MaintenanceCoordinator) tryClaimLeaseNow(leaseUUID string) operation.LeaseClaimResult {
	if !authority.Valid() {
		return operation.LeaseClaimResult{}
	}
	return authority.coordinator.operations.TryClaimLeaseNow(leaseUUID)
}

func (authority *MaintenanceCoordinator) releaseLease(claim operation.LeaseClaim) bool {
	return authority.Valid() && authority.coordinator.operations.ReleaseLease(claim)
}

// MaintenanceAuthorizationOutcome is a read-only result of exact chain
// authorization. It is never accepted by a mutation method, so observing a
// terminal outcome does not grant the caller settlement authority.
type MaintenanceAuthorizationOutcome uint8

const (
	MaintenanceAuthorizationInvalid MaintenanceAuthorizationOutcome = iota
	MaintenanceAuthorizationGranted
	MaintenanceAuthorizationNotActive
	MaintenanceAuthorizationLeaseEnded
	MaintenanceAuthorizationRevoked
)

// MaintenancePreparation either carries one Store-minted command capability
// or a read-only chain rejection. Its fields are private so callers cannot
// combine a command with authority observed from another lease/coordinator.
type MaintenancePreparation struct {
	issuer   *maintenanceCoordinatorMarker
	prepared PreparedMaintenanceCommand
	outcome  MaintenanceAuthorizationOutcome
	err      error
}

func (result MaintenancePreparation) Authorized() bool {
	return result.issuer != nil && result.outcome == MaintenanceAuthorizationGranted &&
		result.err == nil && result.prepared.Valid()
}

func (result MaintenancePreparation) Command() MaintenanceCommand {
	if !result.Authorized() {
		return MaintenanceCommand{}
	}
	return result.prepared.Command()
}

func (result MaintenancePreparation) Outcome() MaintenanceAuthorizationOutcome { return result.outcome }
func (result MaintenancePreparation) Err() error                               { return result.err }

func (authority *MaintenanceCoordinator) prepareMaintenanceCommand(
	ctx context.Context,
	id maintenanceid.ID,
	leaseUUID, tenant string,
	kind MaintenanceCommandKind,
	payload []byte,
) MaintenancePreparation {
	if !authority.Valid() {
		return MaintenancePreparation{err: ErrInvalidMaintenanceCoordinator}
	}
	outcome, err := authority.authorizeCurrentLease(ctx, leaseUUID, tenant)
	if err != nil || outcome != MaintenanceAuthorizationGranted {
		return MaintenancePreparation{issuer: authority.marker, outcome: outcome, err: err}
	}
	prepared, err := authority.coordinator.store.prepareMaintenanceCommand(id, leaseUUID, kind, payload)
	if err != nil {
		return MaintenancePreparation{issuer: authority.marker, err: err}
	}
	command := prepared.Command()
	if command.Tenant() != tenant || command.ProviderUUID() != authority.providerUUID ||
		command.LeaseUUID() != leaseUUID {
		return MaintenancePreparation{
			issuer: authority.marker, outcome: MaintenanceAuthorizationRevoked,
		}
	}
	client, err := exactBackend(authority.backends, command.BackendName())
	if err != nil {
		return MaintenancePreparation{issuer: authority.marker, err: err}
	}
	if backend.IsFenced(client) {
		// Refused before durable admission: a command journaled now would
		// dispatch whenever the fence lifts, long after the tenant asked.
		return MaintenancePreparation{
			issuer: authority.marker,
			err:    fmt.Errorf("lease %s: %w", leaseUUID, backend.ErrBackendFenced),
		}
	}
	if command.Kind() == MaintenanceCommandUpdate && authority.payloads == nil {
		return MaintenancePreparation{
			issuer: authority.marker,
			err:    errors.New("update payload persister is unavailable"),
		}
	}
	return MaintenancePreparation{
		issuer: authority.marker, prepared: prepared,
		outcome: MaintenanceAuthorizationGranted,
	}
}

func (authority *MaintenanceCoordinator) authorizeCurrentLease(
	ctx context.Context,
	leaseUUID, tenant string,
) (MaintenanceAuthorizationOutcome, error) {
	readCtx, cancel := context.WithTimeout(ctx, maintenanceChainReadTimeout)
	defer cancel()
	switch observation := authority.controlPlane.observeLease(readCtx, leaseUUID, tenant).(type) {
	case observedLeaseUnauthorized:
		return MaintenanceAuthorizationRevoked, nil
	case observedLeaseUnknown, observedLeaseNotFound:
		return MaintenanceAuthorizationInvalid, exactLeaseObservationError(observation)
	case observedExactLease:
		switch observation.lease.State {
		case billingtypes.LEASE_STATE_ACTIVE:
			return MaintenanceAuthorizationGranted, nil
		case billingtypes.LEASE_STATE_PENDING:
			return MaintenanceAuthorizationNotActive, nil
		case billingtypes.LEASE_STATE_CLOSED,
			billingtypes.LEASE_STATE_REJECTED,
			billingtypes.LEASE_STATE_EXPIRED:
			return MaintenanceAuthorizationLeaseEnded, nil
		default:
			return MaintenanceAuthorizationInvalid,
				errors.New("lease has an unknown state during maintenance authorization")
		}
	default:
		return MaintenanceAuthorizationInvalid, ErrInvalidMaintenanceCoordinator
	}
}

// AuthorizedMaintenanceCommand is chain authority for exactly one still-
// pending durable command. Only ReauthorizeMaintenanceCommand can mint it.
type AuthorizedMaintenanceCommand struct {
	issuer   *maintenanceCoordinatorMarker
	delivery maintenanceDelivery
	state    *maintenanceAuthorizationState
}

type maintenanceAuthorizationState struct{ consumed atomic.Bool }

func (authorization AuthorizedMaintenanceCommand) Valid() bool {
	return authorization.issuer != nil && authorization.delivery.valid() &&
		authorization.state != nil && !authorization.state.consumed.Load()
}

func (authorization AuthorizedMaintenanceCommand) Command() MaintenanceCommand {
	if !authorization.Valid() {
		return MaintenanceCommand{}
	}
	return authorization.delivery.claim.Command()
}

// MaintenanceReauthorization either carries current chain authority for the
// exact pending command, records a coordinator-selected terminal outcome, or
// reports uncertainty without mutating the Pending record.
type MaintenanceReauthorization struct {
	issuer        *maintenanceCoordinatorMarker
	authorization AuthorizedMaintenanceCommand
	outcome       MaintenanceCommandOutcome
	err           error
	waiting       acceptedMaintenanceUpdate
	payload       confirmedMaintenanceUpdate
}

func (result MaintenanceReauthorization) Authorized() bool {
	return result.issuer != nil && result.err == nil &&
		result.outcome == MaintenanceOutcomePending &&
		result.authorization.Valid() && result.authorization.issuer == result.issuer
}

func (result MaintenanceReauthorization) Authorization() AuthorizedMaintenanceCommand {
	if !result.Authorized() {
		return AuthorizedMaintenanceCommand{}
	}
	return result.authorization
}

func (result MaintenanceReauthorization) Settled() bool {
	return result.issuer != nil && result.err == nil &&
		result.outcome != MaintenanceOutcomePending && !result.authorization.Valid() && !result.payload.valid() && !result.waiting.valid()
}

func (result MaintenanceReauthorization) Outcome() MaintenanceCommandOutcome {
	if !result.Settled() {
		return MaintenanceOutcomePending
	}
	return result.outcome
}

func (result MaintenanceReauthorization) Err() error { return result.err }

func (authority *MaintenanceCoordinator) reauthorizeMaintenanceCommand(
	ctx context.Context,
	claim MaintenanceCommandClaim,
) MaintenanceReauthorization {
	if !authority.Valid() || !claim.Valid() || claim.issuer != authority.coordinator.store {
		return MaintenanceReauthorization{err: ErrInvalidMaintenanceCoordinator}
	}
	command := claim.Command()
	work, err := authority.coordinator.store.maintenanceWork(claim)
	if err != nil {
		return MaintenanceReauthorization{issuer: authority.marker, err: err}
	}
	var delivery maintenanceDelivery
	switch work := work.(type) {
	case acceptedMaintenanceUpdate, confirmedMaintenanceUpdate:
		update := work.(maintenanceUpdateWork)
		if ended := authority.observeEndedMaintenanceUpdate(ctx, update); ended.valid() {
			if err := authority.coordinator.store.endAcceptedMaintenanceUpdate(ended); err != nil {
				return MaintenanceReauthorization{issuer: authority.marker, err: err}
			}
			return MaintenanceReauthorization{issuer: authority.marker, outcome: MaintenanceOutcomeLeaseEnded}
		}
		// Only positive exact terminal evidence makes the accepted payload
		// unnecessary. Active, absent, foreign, unknown and failed observations
		// do not grant that authority. Confirmed payload persistence can still
		// complete locally; an unconfirmed update keeps awaiting its callback.
		if confirmed, ok := work.(confirmedMaintenanceUpdate); ok {
			return MaintenanceReauthorization{issuer: authority.marker, payload: confirmed}
		}
		return MaintenanceReauthorization{issuer: authority.marker, waiting: work.(acceptedMaintenanceUpdate)}
	case maintenanceDelivery:
		delivery = work
	default:
		return MaintenanceReauthorization{err: ErrInvalidMaintenanceCommand}
	}
	authorizationOutcome, err := authority.authorizeCurrentLease(
		ctx, command.LeaseUUID(), command.Tenant(),
	)
	if err != nil {
		return MaintenanceReauthorization{issuer: authority.marker, err: err}
	}
	var terminal MaintenanceCommandOutcome
	switch authorizationOutcome {
	case MaintenanceAuthorizationGranted:
		if command.ProviderUUID() != authority.providerUUID {
			terminal = MaintenanceOutcomeAuthorityRevoked
		} else if err := authority.coordinator.store.reauthorizeMaintenanceCommand(claim); err == errDisputedMaintenanceOwner {
			// A positive contradiction revokes delivery for this exact
			// pending owner. A mere unavailable peer cannot do so.
			terminal = MaintenanceOutcomeAuthorityRevoked
		} else if err != nil {
			return MaintenanceReauthorization{issuer: authority.marker, err: err}
		} else {
			return MaintenanceReauthorization{
				issuer: authority.marker,
				authorization: AuthorizedMaintenanceCommand{
					issuer: authority.marker, delivery: delivery,
					state: &maintenanceAuthorizationState{},
				},
			}
		}
	case MaintenanceAuthorizationNotActive:
		return MaintenanceReauthorization{
			issuer: authority.marker,
			err:    errors.New("pending maintenance lease has not reached an active state"),
		}
	case MaintenanceAuthorizationLeaseEnded:
		terminal = MaintenanceOutcomeLeaseEnded
	case MaintenanceAuthorizationRevoked:
		terminal = MaintenanceOutcomeAuthorityRevoked
	default:
		return MaintenanceReauthorization{
			issuer: authority.marker,
			err:    errors.New("invalid maintenance chain authorization outcome"),
		}
	}
	if err := authority.settleMaintenanceCommand(claim, terminal); err != nil {
		return MaintenanceReauthorization{issuer: authority.marker, err: err}
	}
	return MaintenanceReauthorization{
		issuer: authority.marker, outcome: terminal,
	}
}

// MaintenanceCall proves both current chain authority and a final exact local
// aggregate check immediately before backend dispatch. A claim or decoded
// record alone cannot be presented for backend-outcome settlement.
type maintenanceCall struct {
	issuer   *maintenanceCoordinatorMarker
	delivery maintenanceDelivery
	state    *maintenanceCallState
}

type maintenanceCallState struct{ consumed atomic.Bool }

func (call maintenanceCall) valid() bool {
	return call.issuer != nil && call.delivery.valid() && call.state != nil &&
		!call.state.consumed.Load()
}

func (authority *MaintenanceCoordinator) beginMaintenanceCall(
	authorization AuthorizedMaintenanceCommand,
) (maintenanceCall, error) {
	if !authority.Valid() || !authorization.Valid() ||
		authorization.issuer != authority.marker ||
		authorization.delivery.claim.issuer != authority.coordinator.store {
		return maintenanceCall{}, ErrInvalidMaintenanceCoordinator
	}
	if !authorization.state.consumed.CompareAndSwap(false, true) {
		return maintenanceCall{}, ErrInvalidMaintenanceCoordinator
	}
	if err := authority.coordinator.store.reauthorizeMaintenanceCommand(authorization.delivery.claim); err != nil {
		return maintenanceCall{}, err
	}
	return maintenanceCall{
		issuer: authority.marker, delivery: authorization.delivery,
		state: &maintenanceCallState{},
	}, nil
}

// MaintenanceCompletion reports whether the coordinator could derive and
// durably record a terminal outcome from the observed call result. Ambiguous
// errors deliberately leave the exact command Pending.
type MaintenanceCompletion struct {
	outcome  MaintenanceCommandOutcome
	callErr  error
	err      error
	accepted bool
	detail   string
}

func (result MaintenanceCompletion) Settled() bool {
	return result.err == nil && result.outcome != MaintenanceOutcomePending
}
func (result MaintenanceCompletion) Outcome() MaintenanceCommandOutcome {
	if !result.Settled() {
		return MaintenanceOutcomePending
	}
	return result.outcome
}
func (result MaintenanceCompletion) Detail() string        { return result.detail }
func (result MaintenanceCompletion) Err() error            { return result.err }
func (result MaintenanceCompletion) CallErr() error        { return result.callErr }
func (result MaintenanceCompletion) BackendAccepted() bool { return result.accepted }

func (authority *MaintenanceCoordinator) completeMaintenanceCall(
	call maintenanceCall,
	observed backend.MaintenanceCallOutcome,
) MaintenanceCompletion {
	callErr := observed.Err()
	if !authority.Valid() || !call.valid() || call.issuer != authority.marker ||
		call.delivery.claim.issuer != authority.coordinator.store {
		return MaintenanceCompletion{callErr: callErr, err: ErrInvalidMaintenanceCoordinator}
	}
	if !call.state.consumed.CompareAndSwap(false, true) {
		return MaintenanceCompletion{callErr: callErr, err: ErrInvalidMaintenanceCoordinator}
	}
	settlement, definitive := classifyMaintenanceCall(observed)
	outcome := settlement.outcome
	if !definitive {
		return MaintenanceCompletion{callErr: callErr}
	}
	receipt, err := authority.coordinator.store.settleMaintenanceDelivery(call.delivery.claim, settlement)
	if err != nil {
		return MaintenanceCompletion{callErr: callErr, err: err, accepted: outcome == MaintenanceOutcomeAccepted}
	}
	return MaintenanceCompletion{outcome: receipt.Outcome(), detail: receipt.Detail(), callErr: callErr, accepted: outcome == MaintenanceOutcomeAccepted}
}

// ExecuteMaintenance is the only backend execution boundary for an authorized
// command. The backend, request, observed return, payload persistence, and
// settlement classifier cannot be supplied independently by callers.
func (authority *MaintenanceCoordinator) executeMaintenance(
	ctx context.Context,
	authorization AuthorizedMaintenanceCommand,
) MaintenanceCompletion {
	if !authority.Valid() || !authorization.Valid() || authorization.issuer != authority.marker {
		return MaintenanceCompletion{err: ErrInvalidMaintenanceCoordinator}
	}
	command := authorization.Command()
	client, err := exactBackend(authority.backends, command.BackendName())
	if err != nil {
		return MaintenanceCompletion{err: err}
	}
	call, err := authority.beginMaintenanceCall(authorization)
	if err != nil {
		return MaintenanceCompletion{err: err}
	}
	callOutcome := invokeMaintenance(ctx, client, command)
	if !callOutcome.Accepted() {
		return authority.completeMaintenanceCall(call, callOutcome)
	}
	if command.Kind() == MaintenanceCommandUpdate {
		if !call.state.consumed.CompareAndSwap(false, true) {
			return MaintenanceCompletion{accepted: true, err: ErrInvalidMaintenanceCommand}
		}
		accepted, err := authority.coordinator.store.acceptMaintenanceUpdate(call.delivery)
		if err != nil {
			// A failed completion may have atomically retired the command before
			// the original HTTP acceptance reaches this goroutine.
			record, found, lookupErr := authority.lookupMaintenanceCommand(command.LeaseUUID(), command.ID())
			if lookupErr == nil && found && record.Outcome() != MaintenanceOutcomePending {
				return MaintenanceCompletion{accepted: true, outcome: record.Outcome()}
			}
			return MaintenanceCompletion{accepted: true, err: fmt.Errorf("record backend update acceptance: %w", err)}
		}
		switch work := accepted.(type) {
		case acceptedMaintenanceUpdate:
			return MaintenanceCompletion{accepted: true}
		case confirmedMaintenanceUpdate:
			return authority.completeConfirmedUpdate(work)
		default:
			return MaintenanceCompletion{accepted: true, err: ErrInvalidMaintenanceCommand}
		}
	}
	return authority.completeMaintenanceCall(call, callOutcome)
}

func classifyMaintenanceCall(observed backend.MaintenanceCallOutcome) (maintenanceSettlement, bool) {
	switch {
	case observed.Accepted():
		return maintenanceSettlement{outcome: MaintenanceOutcomeAccepted}, true
	case observed.NotDispatched():
		// This proves only that this physical invocation was not sent. The
		// durable command may already have an earlier ambiguous delivery;
		// delivery_outstanding intentionally cannot prove "never dispatched".
		// Even a first attempt against an already-open breaker stays Pending:
		// recovery may execute it later, and a different key remains fenced.
		return maintenanceSettlement{outcome: MaintenanceOutcomePending}, false
	case observed.Refused():
		switch observed.Refusal() {
		case backend.MaintenanceRefusalNotProvisioned:
			return maintenanceSettlement{outcome: MaintenanceOutcomeNotProvisioned}, true
		case backend.MaintenanceRefusalInvalidState:
			return maintenanceSettlement{outcome: MaintenanceOutcomeInvalidState}, true
		case backend.MaintenanceRefusalValidation:
			return maintenanceSettlement{outcome: MaintenanceOutcomeValidationRejected, detail: observed.RefusalDetail()}, true
		case backend.MaintenanceRefusalCapacity:
			return maintenanceSettlement{outcome: MaintenanceOutcomeCapacityRefused}, true
		case backend.MaintenanceRefusalExpired:
			return maintenanceSettlement{outcome: MaintenanceOutcomeExpired}, true
		default:
			return maintenanceSettlement{outcome: MaintenanceOutcomePending}, false
		}
	default:
		return maintenanceSettlement{outcome: MaintenanceOutcomePending}, false
	}
}

// completeConfirmedUpdate owns payload persistence after an exact successful
// backend completion. The exclusive lease lane survives until the terminal
// receipt commits, so a retried write cannot overtake a successor command.
func (authority *MaintenanceCoordinator) completeConfirmedUpdate(confirmed confirmedMaintenanceUpdate) MaintenanceCompletion {
	if !authority.Valid() || !confirmed.valid() || confirmed.claim.issuer != authority.coordinator.store {
		return MaintenanceCompletion{err: ErrInvalidMaintenanceCoordinator}
	}
	store := authority.coordinator.store
	store.mu.RLock()
	err := store.requireMaintenancePhaseLocked(confirmed.claim, maintenancePayloadConfirmed)
	store.mu.RUnlock()
	if err != nil {
		return MaintenanceCompletion{accepted: true, err: err}
	}
	if authority.payloads == nil {
		return MaintenanceCompletion{accepted: true, err: errors.New("update payload persister is unavailable")}
	}
	command := confirmed.claim.command
	if err := authority.payloads.OverwritePayload(command.LeaseUUID(), command.Payload()); err != nil {
		return MaintenanceCompletion{accepted: true, err: fmt.Errorf("persist confirmed update payload: %w", err)}
	}
	commit := maintenancePayloadCommit{issuer: authority, confirmed: confirmed, consumed: &atomic.Bool{}}
	if err := store.completeMaintenanceUpdate(commit); err != nil {
		return MaintenanceCompletion{accepted: true, err: err}
	}
	return MaintenanceCompletion{accepted: true, outcome: MaintenanceOutcomeAccepted}
}

func (authority *MaintenanceCoordinator) settleMaintenanceCommand(
	claim MaintenanceCommandClaim,
	outcome MaintenanceCommandOutcome,
) error {
	// outcome is derived only by the closed chain/backend classifiers above;
	// no public method accepts it as caller-selected settlement input.
	return authority.coordinator.store.settleMaintenanceCommand(claim, outcome)
}

func (authority *MaintenanceCoordinator) lookupMaintenanceCommand(
	leaseUUID string,
	id maintenanceid.ID,
) (MaintenanceCommandRecord, bool, error) {
	if !authority.Valid() {
		return MaintenanceCommandRecord{}, false, ErrInvalidMaintenanceCoordinator
	}
	return authority.coordinator.store.LookupMaintenanceCommand(leaseUUID, id)
}

func (authority *MaintenanceCoordinator) beginMaintenanceCommand(
	preparation MaintenancePreparation,
) (MaintenanceCommandAdmission, error) {
	if !authority.Valid() || !preparation.Authorized() ||
		preparation.issuer != authority.marker ||
		preparation.prepared.issuer != authority.coordinator.store {
		return MaintenanceCommandAdmission{}, ErrInvalidMaintenanceCoordinator
	}
	return authority.coordinator.store.beginMaintenanceCommand(preparation.prepared)
}

func (authority *MaintenanceCoordinator) pendingMaintenanceCommands() ([]MaintenanceCommandClaim, error) {
	if !authority.Valid() {
		return nil, ErrInvalidMaintenanceCoordinator
	}
	return authority.coordinator.store.pendingMaintenanceCommands()
}
