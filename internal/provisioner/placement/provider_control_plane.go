package placement

import (
	"context"
	"errors"
	"fmt"
	"slices"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"

	"github.com/manifest-network/fred/internal/chain"
	"github.com/manifest-network/fred/internal/provisioner/operation"
	"github.com/manifest-network/fred/internal/util"
)

// ProviderControlPlane is the one broad composition-root port from which all
// purpose-specific placement applications derive their chain authority. It is
// bound once to the Store/Registry/backend aggregate before any application is
// constructed; downstream code receives only narrow typed coordinators.
type ProviderControlPlane interface {
	MigrationReader() chain.MigrationReader
	GetLease(context.Context, string) (*billingtypes.Lease, error)
	GetPendingLeases(context.Context, string) ([]billingtypes.Lease, error)
	GetActiveLeasesByProvider(context.Context, string) ([]billingtypes.Lease, error)
	RejectLeases(context.Context, []string, string) (uint64, []string, error)
	CloseLeases(context.Context, []string, string) (uint64, []string, error)
	Acknowledge(context.Context, string) (bool, string, error)
}

// The following narrow read ports remain useful to adapters and tests, but no
// production coordinator constructor accepts one independently. All executable
// authority is derived from ProviderControlPlane after its one-time binding.
type PruneLeaseReader interface {
	GetLease(context.Context, string) (*billingtypes.Lease, error)
}

type ProvisionLeaseReader = PruneLeaseReader
type RestoreLeaseReader = PruneLeaseReader
type MaintenanceLeaseReader = PruneLeaseReader

type CallbackChain interface {
	PruneLeaseReader
	RejectLeases(context.Context, []string, string) (uint64, []string, error)
}

type CallbackAcknowledger interface {
	Acknowledge(context.Context, string) (bool, string, error)
}

// exactLeaseObservation is a sealed sum. A mutation decision can consume an
// exact lease, a positive authority mismatch, an absent response, or a failed
// read. Ledger history is immutable, so absence never grants authority to
// retire durable evidence, but it remains distinct from a transient read error.
type exactLeaseObservation interface {
	exactLeaseObservation()
}

type observedExactLease struct{ lease billingtypes.Lease }
type observedLeaseUnauthorized struct{ lease billingtypes.Lease }
type observedLeaseNotFound struct{}
type observedLeaseUnknown struct{ err error }

func (observedExactLease) exactLeaseObservation()        {}
func (observedLeaseUnauthorized) exactLeaseObservation() {}
func (observedLeaseNotFound) exactLeaseObservation()     {}
func (observedLeaseUnknown) exactLeaseObservation()      {}

type boundProviderControlPlane struct {
	execution    *ExecutionCoordinator
	providerUUID string
	control      ProviderControlPlane
	// Pinned once at composition. A retry cannot substitute a new reader.
	migration chain.MigrationReader
}

func cloneProviderLease(lease *billingtypes.Lease) billingtypes.Lease {
	if lease == nil {
		return billingtypes.Lease{}
	}
	clone := *lease
	clone.Items = append([]billingtypes.LeaseItem(nil), lease.Items...)
	clone.MetaHash = append([]byte(nil), lease.MetaHash...)
	if lease.ClosedAt != nil {
		value := *lease.ClosedAt
		clone.ClosedAt = &value
	}
	if lease.AcknowledgedAt != nil {
		value := *lease.AcknowledgedAt
		clone.AcknowledgedAt = &value
	}
	if lease.RejectedAt != nil {
		value := *lease.RejectedAt
		clone.RejectedAt = &value
	}
	if lease.ExpiredAt != nil {
		value := *lease.ExpiredAt
		clone.ExpiredAt = &value
	}
	return clone
}

func (control *boundProviderControlPlane) validFor(execution *ExecutionCoordinator) bool {
	return control != nil && execution != nil && execution.coordinator != nil &&
		execution.coordinator.Valid() && execution.issuer == execution.coordinator.marker &&
		execution.coordinator.execution == execution && !util.IsNilInterface(execution.backends) &&
		execution.callbacks != nil && execution.callbacks.Valid() &&
		execution.deprovision != nil && execution.deprovision.execution == execution &&
		control.execution == execution && execution.controlPlane == control &&
		control.providerUUID != "" &&
		control.providerUUID == execution.coordinator.store.providerUUID &&
		!util.IsNilInterface(control.control)
}

func (execution *ExecutionCoordinator) providerControlPlane() (*boundProviderControlPlane, error) {
	if !execution.Valid() || execution.controlPlane == nil ||
		!execution.controlPlane.validFor(execution) {
		return nil, errors.New("provider control plane is not bound")
	}
	return execution.controlPlane, nil
}

func (control *boundProviderControlPlane) observeLease(
	ctx context.Context,
	leaseUUID string,
	expectedTenant string,
) exactLeaseObservation {
	if !control.validFor(control.execution) || ctx == nil || leaseUUID == "" {
		return observedLeaseUnknown{err: errors.New("invalid exact lease observation")}
	}
	lease, err := control.control.GetLease(ctx, leaseUUID)
	if err != nil {
		return observedLeaseUnknown{err: err}
	}
	if lease == nil {
		return observedLeaseNotFound{}
	}
	if lease.Uuid != leaseUUID {
		return observedLeaseUnknown{
			err: fmt.Errorf("lease %s observation returned UUID %q", leaseUUID, lease.Uuid),
		}
	}
	copy := cloneProviderLease(lease)
	if copy.ProviderUuid != control.providerUUID ||
		(expectedTenant != "" && copy.Tenant != expectedTenant) {
		return observedLeaseUnauthorized{lease: copy}
	}
	return observedExactLease{lease: copy}
}

func (control *boundProviderControlPlane) observeLeaseBounded(
	ctx context.Context,
	leaseUUID string,
	expectedTenant string,
) exactLeaseObservation {
	readCtx, cancel := context.WithTimeout(ctx, pruneConfirmationTimeout)
	defer cancel()
	return control.observeLease(readCtx, leaseUUID, expectedTenant)
}

func exactLeaseObservationError(observation exactLeaseObservation) error {
	switch observation := observation.(type) {
	case observedExactLease:
		return nil
	case observedLeaseUnauthorized:
		return errors.New("lease observation is outside the bound tenant or provider authority")
	case observedLeaseNotFound:
		return fmt.Errorf("exact lease observation returned no result: %w", billingtypes.ErrLeaseNotFound)
	case observedLeaseUnknown:
		if observation.err != nil {
			return observation.err
		}
		return errors.New("lease observation is unknown")
	default:
		return errors.New("lease observation is invalid")
	}
}

func exactLeaseFromObservation(
	observation exactLeaseObservation,
) (billingtypes.Lease, bool) {
	exact, ok := observation.(observedExactLease)
	return exact.lease, ok
}

// endableLease is a lease the current billing policy lets Fred end on chain.
// Every rejection and close issued here ends a lease on a workload signal: a
// failed, timed-out or invalid deployment, or a lost backend. A billing-only
// lease has no Fred workload, so no such signal may end it, including one left
// by a deployment attempted before its SKU became billing-only. Only mayEnd
// and mayEndOperation build one, and rejectLease and closeLease accept nothing
// else.
type endableLease struct{ uuid string }

// errBillingOnlyLeaseNotEnded reports a lease the current billing policy
// classifies as billing-only.
var errBillingOnlyLeaseNotEnded = errors.New("the billing policy classifies this lease as billing-only; Fred does not end it")

// mayEnd judges an exactly observed lease by its items.
func (control *boundProviderControlPlane) mayEnd(lease *billingtypes.Lease) (endableLease, error) {
	if !control.validFor(control.execution) || !control.execution.policy.valid() {
		return endableLease{}, errors.New("invalid provider lease-end authority")
	}
	class := control.execution.policy.Classify(lease)
	if class.BillingOnly() {
		return endableLease{}, fmt.Errorf("lease %s: %w", lease.Uuid, errBillingOnlyLeaseNotEnded)
	}
	if _, deployable := class.Deployable(); !deployable {
		return endableLease{}, errors.New("a lease that cannot be classified is not ended")
	}
	return endableLease{uuid: lease.Uuid}, nil
}

// mayEndOperation judges the lease of an operation by the items it was started
// with, so settling a timed-out operation needs no chain read.
func (control *boundProviderControlPlane) mayEndOperation(
	metadata operation.SettlementMetadata,
) (endableLease, error) {
	if !control.validFor(control.execution) || !control.execution.policy.valid() || !metadata.Valid() {
		return endableLease{}, errors.New("invalid provider lease-end authority")
	}
	if !control.execution.policy.permits(metadata.Items()) {
		return endableLease{}, fmt.Errorf("lease %s: %w", metadata.LeaseUUID(), errBillingOnlyLeaseNotEnded)
	}
	return endableLease{uuid: metadata.LeaseUUID()}, nil
}

func (control *boundProviderControlPlane) rejectLease(
	ctx context.Context,
	lease endableLease,
	reason string,
) (uint64, []string, error) {
	if !control.validFor(control.execution) || ctx == nil || lease.uuid == "" {
		return 0, nil, errors.New("invalid provider rejection authority")
	}
	return control.control.RejectLeases(ctx, []string{lease.uuid}, reason)
}

func (control *boundProviderControlPlane) closeLease(
	ctx context.Context,
	lease endableLease,
	reason string,
) (uint64, []string, error) {
	if !control.validFor(control.execution) || ctx == nil || lease.uuid == "" {
		return 0, nil, errors.New("invalid provider close authority")
	}
	return control.control.CloseLeases(ctx, []string{lease.uuid}, reason)
}

func (control *boundProviderControlPlane) acknowledgeLease(
	ctx context.Context,
	leaseUUID string,
) (bool, string, error) {
	if !control.validFor(control.execution) || ctx == nil || leaseUUID == "" {
		return false, "", errors.New("invalid provider acknowledgement authority")
	}
	return control.control.Acknowledge(ctx, leaseUUID)
}

func (control *boundProviderControlPlane) inventoryLeases(
	ctx context.Context,
	state billingtypes.LeaseState,
) ([]billingtypes.Lease, error) {
	if !control.validFor(control.execution) || ctx == nil {
		return nil, errors.New("invalid provider inventory authority")
	}
	var (
		leases []billingtypes.Lease
		err    error
	)
	switch state {
	case billingtypes.LEASE_STATE_PENDING:
		leases, err = control.control.GetPendingLeases(ctx, control.providerUUID)
	case billingtypes.LEASE_STATE_ACTIVE:
		leases, err = control.control.GetActiveLeasesByProvider(ctx, control.providerUUID)
	default:
		return nil, errors.New("invalid provider inventory state")
	}
	if err != nil {
		return nil, err
	}
	result := make([]billingtypes.Lease, 0, len(leases))
	seen := make(map[string]struct{}, len(leases))
	for index := range leases {
		lease := &leases[index]
		if lease.Uuid == "" || lease.ProviderUuid != control.providerUUID || lease.State != state {
			return nil, fmt.Errorf(
				"provider inventory item %d does not match bound provider/state authority", index,
			)
		}
		if _, duplicate := seen[lease.Uuid]; duplicate {
			return nil, fmt.Errorf("provider inventory repeats lease %s", lease.Uuid)
		}
		seen[lease.Uuid] = struct{}{}
		result = append(result, cloneProviderLease(lease))
	}
	return slices.Clip(result), nil
}
