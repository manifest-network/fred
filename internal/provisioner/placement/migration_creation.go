package placement

import (
	"context"

	"github.com/manifest-network/fred/internal/chain"
	"github.com/manifest-network/fred/internal/migration"
)

// A lookup is descriptive. In particular, a well-formed transaction
// hash is not evidence that a tenant authorized it or that a placement
// journal registered it. Never accept a target UUID as a lookup result.
type migrationCreationLookup struct {
	final             migration.Transfer
	target            migration.Target
	network           string
	transactionSHA256 string
	manifestSHA256    string
}

// Retain no reference to the caller's item slice. The intent commits to
// every ordered item while the event carries just their count.
func (l migrationCreationLookup) query(provider string) (chain.LeaseCreationQuery, error) {
	intent := l.final.Source.Intent
	if l.final.Validate() != nil || intent.ProviderUUID != provider || l.target.LayoutBytes == 0 {
		return chain.LeaseCreationQuery{}, chain.ErrInvalidCreationQuery
	}
	digest, err := l.target.Digest()
	if err != nil || digest != intent.IntentSHA256 {
		return chain.LeaseCreationQuery{}, chain.ErrInvalidCreationQuery
	}
	tx, txOK := migration.DecodeDigest(l.transactionSHA256)
	manifest, manifestOK := migration.DecodeDigest(l.manifestSHA256)
	if !txOK || !manifestOK {
		return chain.LeaseCreationQuery{}, chain.ErrInvalidCreationQuery
	}
	return chain.LeaseCreationQuery{
		ChainID: l.network, SourceLease: intent.SourceLease, Tenant: intent.Tenant,
		ProviderUUID: provider, ItemCount: len(l.target.Items),
		TxSHA256: tx, ManifestSHA256: manifest,
	}, nil
}

// An observation proves only historical creation. Retain both the exact
// transfer and the binding that read it. Two placement owners can share
// a client without sharing an observation.
type migrationCreationObservation struct {
	owner   *boundProviderControlPlane
	final   migration.Transfer
	created chain.LeaseCreation
}

func (e *ExecutionCoordinator) observeMigrationCreation(ctx context.Context, lookup migrationCreationLookup) (migrationCreationObservation, error) {
	var none migrationCreationObservation
	bound, err := e.providerControlPlane()
	if err != nil {
		return none, err
	}
	q, err := lookup.query(bound.providerUUID)
	if err != nil {
		return none, err
	}
	created, err := bound.migration.LookupLeaseCreation(ctx, q)
	if err != nil {
		return none, err
	}
	return migrationCreationObservation{owner: bound, final: lookup.final, created: created}, nil
}

// The caller must supply the current full lookup again. A chain event
// by itself omits both local fences, the transfer epoch and the layout.
func (o migrationCreationObservation) matches(e *ExecutionCoordinator, lookup migrationCreationLookup) bool {
	if !e.Valid() || o.owner != e.controlPlane || o.final != lookup.final {
		return false
	}
	q, err := lookup.query(o.owner.providerUUID)
	return err == nil && o.created.Matches(o.owner.migration, q)
}
