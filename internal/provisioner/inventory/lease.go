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

// UnpairedProvision carries only the identity needed to challenge an
// incumbent. Keeping the sealed row private prevents its use as a provision
// from paired inventory, even by explicit conversion.
type UnpairedProvision struct{ row ProvisionObservation }

func (p UnpairedProvision) Tenant() string       { return p.row.Tenant() }
func (p UnpairedProvision) ProviderUUID() string { return p.row.ProviderUUID() }
func (p UnpairedProvision) LifecycleGeneration() *backend.LifecycleGenerationObservation {
	return p.row.LifecycleGeneration()
}

// UnpairedRetention can narrow the incumbent's tenant without granting
// retention authority.
type UnpairedRetention struct{ row RetentionObservation }

func (r UnpairedRetention) Tenant() string       { return r.row.Tenant() }
func (r UnpairedRetention) ProviderUUID() string { return r.row.ProviderUUID() }

// UnpairedProvision exposes a sealed, storage-pinned provision half solely for
// refutation and tenant-narrowing checks when the paired endpoint was missing
// or rejected. It never authorizes ownership, settlement, or hold release.
func (lease LeaseObservation) UnpairedProvision(backendName string, storageID backendidentity.ID) (UnpairedProvision, bool) {
	if !lease.snapshot.ValidFor(lease.binding) || !storageID.Valid() || lease.leaseUUID == "" {
		return UnpairedProvision{}, false
	}
	if endpoint, ok := lease.snapshot.untrustedProvisions[backendName]; ok {
		if row, present := endpoint.rows[lease.leaseUUID]; present {
			if endpoint.storageID != storageID {
				return UnpairedProvision{}, false
			}
			return UnpairedProvision{row: row}, true
		}
	}
	if lease.snapshot.TrustedReporter(lease.binding, backendName, lease.leaseUUID) {
		return UnpairedProvision{}, false
	}
	endpoint, recorded := lease.snapshot.provision[backendName]
	if !recorded || endpoint.storageID != storageID {
		return UnpairedProvision{}, false
	}
	row, ok := endpoint.provisions[lease.leaseUUID]
	return UnpairedProvision{row: row}, ok
}

// UnpairedRetention exposes a sealed, storage-pinned retention half solely for
// refutation and tenant-narrowing checks when the paired provision endpoint was
// missing or rejected. It never authorizes ownership, settlement, or hold release.
func (lease LeaseObservation) UnpairedRetention(backendName string, storageID backendidentity.ID) (UnpairedRetention, bool) {
	if !lease.snapshot.ValidFor(lease.binding) || !storageID.Valid() || lease.leaseUUID == "" {
		return UnpairedRetention{}, false
	}
	if endpoint, ok := lease.snapshot.untrustedRetentions[backendName]; ok {
		if row, present := endpoint.rows[lease.leaseUUID]; present {
			if endpoint.storageID != storageID {
				return UnpairedRetention{}, false
			}
			return UnpairedRetention{row: row}, true
		}
	}
	if lease.snapshot.TrustedReporter(lease.binding, backendName, lease.leaseUUID) {
		return UnpairedRetention{}, false
	}
	endpoint, recorded := lease.snapshot.retention[backendName]
	if !recorded || endpoint.storageID != storageID {
		return UnpairedRetention{}, false
	}
	row, ok := endpoint.retentions[lease.leaseUUID]
	return UnpairedRetention{row: row}, ok
}
