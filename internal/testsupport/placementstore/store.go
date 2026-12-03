// Package placementstore contains explicit test-fixture construction for the
// placement authority. Production packages must never import this package.
package placementstore

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/provisioner/placement"
)

const (
	// ProviderUUID is the canonical provider identity bound to fixture stores.
	ProviderUUID = "bc19c267-ddbd-47c8-84ca-c944b9a9c74f"
	seedBackend  = "__fred_test_fixture_seed__"
	seedStorage  = "5cbac2aa-63f3-49eb-a177-bbc9b5c98e38"
)

type emptyChainSnapshot struct {
	providerUUID string
}

func (emptyChainSnapshot) Valid() bool { return true }
func (snapshot emptyChainSnapshot) ProviderUUID() string {
	return snapshot.providerUUID
}
func (emptyChainSnapshot) BlockHeight() int64      { return 1 }
func (emptyChainSnapshot) TotalLeases() int        { return 0 }
func (emptyChainSnapshot) BlockingLeaseCount() int { return 0 }

// NewStore explicitly initializes an absent test database through the same
// proof-backed API used by the offline command, or reopens an existing fixture.
// Its removable seed topology carries complete empty-inventory evidence; tests
// remain responsible for configuring their real topology before constructing
// runtime components.
func NewStore(dbPath string, opts ...placement.Option) (*placement.Store, error) {
	return NewStoreForProvider(dbPath, ProviderUUID, opts...)
}

// NewStoreForProvider is NewStore with an explicit provider identity. Use it
// when the surrounding fixture already has a canonical provider UUID: the
// initialized database and every runtime component must share that authority.
func NewStoreForProvider(
	dbPath string,
	providerUUID string,
	opts ...placement.Option,
) (*placement.Store, error) {
	return newStore(dbPath, providerUUID, time.Now, opts...)
}

// NewStoreWithClock is NewStore with the clock that stamps the store's
// records, for a fixture that needs them dated in the past or on a clock the
// test moves.
func NewStoreWithClock(
	dbPath string,
	now func() time.Time,
	opts ...placement.Option,
) (*placement.Store, error) {
	return newStore(dbPath, ProviderUUID, now, opts...)
}

func newStore(
	dbPath string,
	providerUUID string,
	now func() time.Time,
	opts ...placement.Option,
) (*placement.Store, error) {
	callbackRoutes, err := placement.NewCallbackRouteFactory("https://provider.test/callback")
	if err != nil {
		return nil, err
	}
	// Every runtime-capable fixture has one Store-owned callback issuer. An
	// explicit test option follows this default and therefore remains able to
	// select a scenario-specific origin without introducing a second issuer.
	opts = append([]placement.Option{placement.WithCallbackRouteFactory(callbackRoutes)}, opts...)
	store, err := placement.OpenStore(dbPath, providerUUID, now, opts...)
	if err == nil {
		return store, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	storageID, err := backendidentity.Parse(seedStorage)
	if err != nil {
		return nil, err
	}
	chainProof, err := placement.NewFreshChainProof(emptyChainSnapshot{
		providerUUID: providerUUID,
	})
	if err != nil {
		return nil, err
	}
	backendProof, err := placement.NewFreshBackendProof(
		[]string{seedBackend},
		map[string]placement.BackendInventory{
			seedBackend: {
				StorageIdentity:        storageID,
				Provisions:             []string{},
				ProvisionProviderUUIDs: map[string]string{},
				Retentions:             []string{},
			},
		},
	)
	if err != nil {
		return nil, err
	}
	target, err := placement.NewFreshInitializationTarget(
		dbPath, providerUUID, []string{seedBackend},
	)
	if err != nil {
		return nil, err
	}
	quiescence, err := placement.ConfirmFreshQuiescence(target, target.Confirmation())
	if err != nil {
		return nil, err
	}
	proofCtx, cancelProof := context.WithTimeout(context.Background(), time.Minute)
	defer cancelProof()
	plan, err := placement.NewFreshInitializationPlan(
		proofCtx,
		target,
		chainProof,
		backendProof,
		quiescence,
	)
	if err != nil {
		return nil, err
	}
	if err := placement.InitializeFreshStoreContext(proofCtx, plan); err != nil &&
		!errors.Is(err, placement.ErrPlacementStoreExists) {
		return nil, err
	}
	return placement.OpenStore(dbPath, providerUUID, now, opts...)
}

// ConfigureBackendTopologyWithStorageIdentities converts concise fixture
// identities into concrete empty provision and retention observations. The
// production Store no longer exposes an identity-only topology mutation.
func ConfigureBackendTopologyWithStorageIdentities(
	store *placement.Store,
	names []string,
	identities map[string]backendidentity.ID,
) error {
	observations := make(map[string]placement.CompleteBackendObservation, len(names))
	for _, backendName := range names {
		observation, err := placement.NewCompleteBackendObservation(
			identities[backendName], []backend.ProvisionInfo{}, []backend.RetainedLease{},
		)
		if err != nil {
			return err
		}
		observations[backendName] = observation
	}
	return store.ConfigureBackendTopologyWithCompleteObservations(names, observations)
}

// NoBillingOnlySKUs returns the policy of a provider that lists no
// billing-only SKU: every lease is deployable.
func NoBillingOnlySKUs() *placement.BillingPolicy {
	policy, err := placement.NewBillingPolicy(nil)
	if err != nil {
		panic(err)
	}
	return policy
}
