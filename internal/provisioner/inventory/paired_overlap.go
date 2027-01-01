package inventory

import "github.com/manifest-network/fred/internal/backendidentity"

// PairedOverlapObservation carries a provision-to-retention overlap from one
// identity-valid backend pair. Its rows are available only for checking whether
// existing durable authority already represents it. It cannot establish an
// owner, settle an attempt, or grant lifecycle/absence authority.
type PairedOverlapObservation struct {
	provision ProvisionObservation
	retention RetentionObservation
}

func (observation PairedOverlapObservation) Provision() ProvisionObservation {
	return observation.provision
}

func (observation PairedOverlapObservation) Retention() RetentionObservation {
	return observation.retention
}

// PairedOverlap requires the exact current epoch, a pinned physical identity,
// and a sole reporter. Explicit rejection removes this observation during
// construction, including rejection recorded before or after paired reads.
func (snapshot Snapshot) PairedOverlap(
	binding Binding,
	backendName, leaseUUID string,
	storageID backendidentity.ID,
) (PairedOverlapObservation, bool) {
	row, ok := snapshot.pinnedOverlap(binding, backendName, leaseUUID, storageID)
	if !ok {
		return PairedOverlapObservation{}, false
	}
	reporters := snapshot.LeaseReporters(binding, leaseUUID)
	if len(reporters) != 1 || reporters[0] != backendName {
		return PairedOverlapObservation{}, false
	}
	return row, true
}

// CompetingOverlap exposes only the two identities from a sealed overlap
// when another backend also reports this lease. A peer cannot erase the
// incumbent's own evidence. Neither half can become a trusted row.
func (lease LeaseObservation) CompetingOverlap(
	backendName string, storageID backendidentity.ID,
) (UnpairedProvision, UnpairedRetention, bool) {
	row, ok := lease.snapshot.pinnedOverlap(lease.binding, backendName, lease.leaseUUID, storageID)
	if !ok || len(lease.Reporters()) < 2 {
		return UnpairedProvision{}, UnpairedRetention{}, false
	}
	return UnpairedProvision{row: row.provision}, UnpairedRetention{row: row.retention}, true
}

func (snapshot Snapshot) pinnedOverlap(
	binding Binding,
	backendName, leaseUUID string,
	storageID backendidentity.ID,
) (PairedOverlapObservation, bool) {
	if !snapshot.ValidFor(binding) || !storageID.Valid() {
		return PairedOverlapObservation{}, false
	}
	provision, provisioned := snapshot.provision[backendName]
	retention, retained := snapshot.retention[backendName]
	if !provisioned || !retained || provision.storageID != storageID || retention.storageID != storageID {
		return PairedOverlapObservation{}, false
	}
	row, ok := snapshot.overlaps[backendName][leaseUUID]
	return row, ok
}
