package placement

import (
	"errors"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/provisioner/leaseitems"
)

// MigrationItems is the comparison input from the provider's original
// source request and the target fixed by this migration. It carries no
// placement, chain or storage authority.
type MigrationItems struct {
	Source   migration.ProtectedSource
	Original BackendRequestSnapshot
	Target   migration.Target
	// CreatedLease is the UUID from the pinned creation, independent of the current lease read.
	CreatedLease string
}

var (
	ErrMigrationItems       = errors.New("migration lease items do not match the recorded plans")
	ErrMigrationBillingOnly = errors.New("billing-only lease cannot participate in a migration")
)

// CheckMigrationItems checks a detached pair from the confirmed read.
// A successful comparison cannot bind either UUID. The placement owner
// still needs the creation, sealed layout, current window and both claims.
func (p *BillingPolicy) CheckMigrationItems(plan MigrationItems, source, target *billingtypes.Lease) error {
	i := plan.Source.Intent
	if !p.valid() || plan.Source.Validate() != nil || !plan.Original.Valid() || plan.Target.LayoutBytes == 0 ||
		plan.Original.Tenant() != i.Tenant || plan.Original.ProviderUUID() != i.ProviderUUID ||
		source == nil || source.Uuid != i.SourceLease || target == nil || target.Uuid != plan.CreatedLease || target.Uuid == i.SourceLease ||
		!backend.IsCanonicalLeaseUUID(target.Uuid) || source.Tenant != i.Tenant || target.Tenant != i.Tenant ||
		source.ProviderUuid != i.ProviderUUID || target.ProviderUuid != i.ProviderUUID {
		return ErrMigrationItems
	}
	digest, err := plan.Target.Digest()
	if err != nil || digest != i.IntentSHA256 {
		return ErrMigrationItems
	}
	old, next := plan.Original.Items(), plan.Target.Items
	if !leaseitems.MatchesSourceOperation(source, old) || !leaseitems.MatchesOperation(target, next) {
		return ErrMigrationItems
	}
	// Normalize only the detached copy, after exact comparison. The original
	// single-service request can have no name on chain and "app" on disk.
	if backend.NormalizeProvisionRequest(&backend.ProvisionRequest{Items: old}) != nil ||
		!migration.SameServiceInstances(old, next) {
		return ErrMigrationItems
	}
	if !p.permits(old) || !p.permits(next) {
		return ErrMigrationBillingOnly
	}
	return nil
}
