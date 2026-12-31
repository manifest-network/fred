package inventory

import (
	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
)

// RetentionObservation retains the exact optional identity from the retention
// endpoint. An empty field is evidence of omission, never an inferred owner.
type RetentionObservation struct {
	backendName string
	lease       backend.RetainedLease
}

func (observation RetentionObservation) LeaseUUID() string    { return observation.lease.LeaseUUID }
func (observation RetentionObservation) BackendName() string  { return observation.backendName }
func (observation RetentionObservation) ProviderUUID() string { return observation.lease.ProviderUUID }
func (observation RetentionObservation) Tenant() string       { return observation.lease.Tenant }

// LeaseObservation binds one lease to a sealed collector epoch. Reporters
// includes every positive, even from rejected and single-endpoint reads.
// A reporter with no trusted row still counts against a claim of absence.
type LeaseObservation struct {
	snapshot  Snapshot
	binding   Binding
	leaseUUID string
}

// Lease selects a view of one lease. Every read checks the binding again
// because a later collection revokes all views of this snapshot.
func (snapshot Snapshot) Lease(binding Binding, leaseUUID string) LeaseObservation {
	return LeaseObservation{snapshot: snapshot, binding: binding, leaseUUID: leaseUUID}
}

func (lease LeaseObservation) Reporters() []string {
	return lease.snapshot.LeaseReporters(lease.binding, lease.leaseUUID)
}

// Provision returns only a provision from a physically consistent endpoint
// pair. An overlapping or rejected row has no trusted payload.
func (lease LeaseObservation) Provision(backendName string) (ProvisionObservation, bool) {
	if !lease.snapshot.TrustedReporter(lease.binding, backendName, lease.leaseUUID) ||
		lease.snapshot.UntrustedReporter(lease.binding, backendName, lease.leaseUUID) {
		return ProvisionObservation{}, false
	}
	row, ok := lease.snapshot.provision[backendName].provisions[lease.leaseUUID]
	return row, ok
}

// Retention has the same pairing requirement as Provision. The optional
// identity fields cannot establish a live generation.
func (lease LeaseObservation) Retention(backendName string) (RetentionObservation, bool) {
	if !lease.snapshot.TrustedReporter(lease.binding, backendName, lease.leaseUUID) ||
		lease.snapshot.UntrustedReporter(lease.binding, backendName, lease.leaseUUID) {
		return RetentionObservation{}, false
	}
	row, ok := lease.snapshot.retention[backendName].retentions[lease.leaseUUID]
	return row, ok
}

// PairedOverlap requires a sole reporter and its existing storage pin.
// Neither endpoint's row is available through the trusted methods above.
func (lease LeaseObservation) PairedOverlap(backendName string, storageID backendidentity.ID) (PairedOverlapObservation, bool) {
	return lease.snapshot.PairedOverlap(lease.binding, backendName, lease.leaseUUID, storageID)
}
