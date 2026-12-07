package docker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	composetypes "github.com/compose-spec/compose-go/v2/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/leasesm"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
)

func seedCustomDomainMaintenanceAuthority(
	t *testing.T,
	b *Backend,
	leaseUUID string,
	stack *manifest.StackManifest,
	items []backend.LeaseItem,
	operationID shared.OperationID,
	callbackURL, lifecycleCallbackURL string,
	client *http.Client,
) {
	t.Helper()
	manifestBytes, err := json.Marshal(stack)
	require.NoError(t, err)
	profiles := testResourceProfiles(t, items)

	attachBoundOperationHandoffStores(t, b)
	activeRelease := seedProvisionReleaseForBackendTest(t, b, leaseUUID, shared.Release{
		Manifest:         manifestBytes,
		Image:            "stack",
		OperationID:      operationID,
		Items:            append([]backend.LeaseItem(nil), items...),
		ResourceProfiles: shared.CloneSKUResourceSnapshot(profiles),
		RuntimeAuthority: mustTestReleaseRuntimeAuthority(
			t, operationID, "tenant-a", nominalDockerProviderUUID,
			callbackURL, lifecycleCallbackURL,
		),
		Status:    "active",
		CreatedAt: time.Now(),
	})

	b.provisionsMu.Lock()
	provision := b.provisions[leaseUUID]
	b.provisionsMu.Unlock()
	require.NotNil(t, provision)
	b.provisionsMu.Lock()
	provision.Tenant = "tenant-a"
	provision.ProviderUUID = nominalDockerProviderUUID
	provision.CallbackURL = callbackURL
	provision.LifecycleCallbackURL = lifecycleCallbackURL
	provision.ActiveOperationID = operationID
	provision.ActiveReleaseVersion = activeRelease.Version
	provision.ResourceProfiles = shared.CloneSKUResourceSnapshot(profiles)
	b.provisionsMu.Unlock()

	rebuildCallbackSender(b, client)
	b.wg.Go(b.callbackSender.RunReplayLoop)
	t.Cleanup(func() {
		b.stopCancel()
		b.wg.Wait()
	})
}

func TestReconcileCustomDomain_NoProvision(t *testing.T) {
	// Lease isn't provisioned by this backend → silent no-op (and no error).
	b := newBackendForTest(&mockDockerClient{}, nil)

	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "web", CustomDomain: "foo.example.com"},
	})
	require.NoError(t, err)
}

func TestReconcileCustomDomain_NotActive(t *testing.T) {
	// Reconcile only runs when the provision is in Ready state. Anything
	// else (Provisioning, Restarting, Updating, Failed, …) is "not the
	// right time": skip without error.
	for _, status := range []backend.ProvisionStatus{
		backend.ProvisionStatusProvisioning,
		backend.ProvisionStatusRestarting,
		backend.ProvisionStatusUpdating,
		backend.ProvisionStatusFailing,
		backend.ProvisionStatusFailed,
		backend.ProvisionStatusDeprovisioning,
		backend.ProvisionStatusUnknown,
	} {
		t.Run(string(status), func(t *testing.T) {
			provisions := map[string]*provision{
				"lease-1": {ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
					Status: status,
					Items: []backend.LeaseItem{
						{SKU: "docker-small", ServiceName: "web", CustomDomain: ""},
					}},
				},
			}
			b := newBackendForTest(&mockDockerClient{}, provisions)

			err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
				{SKU: "docker-small", ServiceName: "web", CustomDomain: "foo.example.com"},
			})
			require.NoError(t, err)

			// In-memory state must be unchanged — Restart wasn't triggered.
			assert.Equal(t, "", b.provisions["lease-1"].Items[0].CustomDomain)
		})
	}
}

func TestReconcileCustomDomain_NoChange(t *testing.T) {
	// Items already match incoming → no-op even when Status is Ready.
	provisions := map[string]*provision{
		"lease-1": {ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
			Status: backend.ProvisionStatusReady,
			Items: []backend.LeaseItem{
				{SKU: "docker-small", ServiceName: "web", CustomDomain: "foo.example.com"},
				{SKU: "docker-small", ServiceName: "db", CustomDomain: ""},
			}},
		},
	}
	b := newBackendForTest(&mockDockerClient{}, provisions)

	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "web", CustomDomain: "foo.example.com"},
		{SKU: "docker-small", ServiceName: "db", CustomDomain: ""},
	})
	require.NoError(t, err)
	assert.Equal(t, "foo.example.com", b.provisions["lease-1"].Items[0].CustomDomain)
	assert.Equal(t, "", b.provisions["lease-1"].Items[1].CustomDomain)
}

func TestReconcileCustomDomain_InvalidDomainSkipsThatItem(t *testing.T) {
	// A malformed/forbidden domain on one item must not poison the whole
	// reconcile. The bad item is left at its current value; valid items
	// proceed.
	provisions := map[string]*provision{
		"lease-1": {ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
			Status: backend.ProvisionStatusReady,
			Items: []backend.LeaseItem{
				{SKU: "docker-small", ServiceName: "web", CustomDomain: ""},
				{SKU: "docker-small", ServiceName: "admin", CustomDomain: ""},
			}},
		},
	}
	b := newBackendForTest(&mockDockerClient{}, provisions)
	b.cfg.Ingress = IngressConfig{
		Enabled:        true,
		WildcardDomain: "barney0.manifest0.net",
		Entrypoint:     "websecure",
	}

	// "evil.barney0.manifest0.net" is a subdomain of the wildcard — chain
	// would have rejected it; Fred's defense-in-depth check must too. The
	// "admin" item is left unchanged ("" → "") so it's a no-op too. With
	// both items short-circuited, no override is computed and the method must
	// return nil — assert that contract here so a future regression that
	// returns an error from the no-overrides path gets caught.
	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "web", CustomDomain: "evil.barney0.manifest0.net"},
		{SKU: "docker-small", ServiceName: "admin", CustomDomain: ""}, // unchanged: also no-op
	})
	require.NoError(t, err, "validation-rejected items must be skipped without failing the whole reconcile")

	// Bad item not mutated.
	assert.Equal(t, "", b.provisions["lease-1"].Items[0].CustomDomain,
		"validation-rejected item must not have its CustomDomain mutated in memory")
	// Other unchanged item also untouched.
	assert.Equal(t, "", b.provisions["lease-1"].Items[1].CustomDomain)
}

func TestReconcileCustomDomain_IngressDisabledIsNoOp(t *testing.T) {
	// When the backend is configured with ingress disabled, applyIngressLabels
	// emits no Traefik labels at all — a Restart triggered for custom-domain
	// drift would recreate containers without LabelCustomDomain, and the next
	// recoverState tick would rebuild prov.Items[].CustomDomain back to "" from
	// the unlabeled containers. That puts the reconciler into a permanent
	// restart loop against the chain's non-empty value, which a tenant could
	// trigger by setting a custom_domain on a provider that runs ingress-less.
	// The fix: short-circuit the reconcile when ingress is disabled.
	provisions := map[string]*provision{
		"lease-1": {ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
			Status: backend.ProvisionStatusReady,
			Items: []backend.LeaseItem{
				{SKU: "docker-small", ServiceName: "web", CustomDomain: ""},
			}},
		},
	}
	b := newBackendForTest(&mockDockerClient{}, provisions)
	b.cfg.Ingress = IngressConfig{Enabled: false}

	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "web", CustomDomain: "foo.example.com"},
	})
	require.NoError(t, err)

	// In-memory state unchanged — no Restart triggered, no mutation.
	assert.Equal(t, "", b.provisions["lease-1"].Items[0].CustomDomain,
		"ingress-disabled backend must not mutate prov.Items in memory")
}

func TestReconcileCustomDomain_UnknownServiceNameSkipped(t *testing.T) {
	// Chain item references a service_name not present in the provision
	// (e.g. partial recovery, cross-version lease). Reconcile must not
	// panic or error; it silently skips that item.
	provisions := map[string]*provision{
		"lease-1": {ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
			Status: backend.ProvisionStatusReady,
			Items: []backend.LeaseItem{
				{SKU: "docker-small", ServiceName: "web", CustomDomain: ""},
			}},
		},
	}
	b := newBackendForTest(&mockDockerClient{}, provisions)

	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "ghost", CustomDomain: "foo.example.com"},
	})
	require.NoError(t, err)
	assert.Equal(t, "", b.provisions["lease-1"].Items[0].CustomDomain)
}

func TestReconcileCustomDomain_RestartSyncError_LeavesItemsUnchanged(t *testing.T) {
	// A synchronous redeploy error (here: no active release authority)
	// must surface to the caller, and prov.Items must be UNCHANGED — the
	// reconciler no longer mutates prov.Items off-actor, so there is nothing to
	// roll back; the staged value only ever lands via the actor on success.
	const leaseUUID = durableCallbackTestLeaseUUID
	_, callbackURL, lifecycleCallbackURL := newTestRestoreCallbackAuthority(t)
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: leaseUUID,
		Tenant:               "tenant-a",
		ProviderUUID:         nominalDockerProviderUUID,
		SKU:                  "docker-small",
		Status:               backend.ProvisionStatusReady,
		StackManifest:        routableCustomDomainStack("app"), // no active release: restart admission fails
		ContainerIDs:         []string{"old-c1"},
		CallbackURL:          callbackURL,
		LifecycleCallbackURL: lifecycleCallbackURL,
		Items: []backend.LeaseItem{
			{SKU: "docker-small", Quantity: 1, ServiceName: "", CustomDomain: "old.example.com"},
		},
		Quantity: 1},
	}
	prov.ResourceProfiles = testResourceProfiles(t, prov.Items)
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{leaseUUID: prov})
	attachBoundMaintenanceCallbackStore(t, b)
	defer b.stopCancel()
	b.cfg.Ingress = IngressConfig{
		Enabled:        true,
		WildcardDomain: "barney0.manifest0.net",
		Entrypoint:     "websecure",
	}
	b.customDomainDNSReady = func(_ context.Context, _ string) bool { return true }

	err := b.ReconcileCustomDomain(context.Background(), leaseUUID, []backend.LeaseItem{
		{SKU: "docker-small", Quantity: 1, ServiceName: "", CustomDomain: "new.example.com"},
	})
	require.Error(t, err, "ReconcileCustomDomain must surface synchronous redeploy errors")

	b.provisionsMu.RLock()
	got := b.provisions[leaseUUID].Items[0].CustomDomain
	b.provisionsMu.RUnlock()
	assert.Equal(t, "old.example.com", got,
		"prov.Items must be unchanged on a failed redeploy (no off-actor mutation; commit is actor/success-only)")
}

func TestReconcileCustomDomain_LegacyEmptyServiceName(t *testing.T) {
	// Legacy single-item lease addresses its only item by ServiceName="".
	// Reconcile must match on that and apply a no-op when domains match.
	provisions := map[string]*provision{
		"lease-1": {ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
			Status: backend.ProvisionStatusReady,
			Items: []backend.LeaseItem{
				{SKU: "docker-small", ServiceName: "", CustomDomain: "foo.example.com"},
			}},
		},
	}
	b := newBackendForTest(&mockDockerClient{}, provisions)

	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "", CustomDomain: "foo.example.com"},
	})
	require.NoError(t, err)
	assert.Equal(t, "foo.example.com", b.provisions["lease-1"].Items[0].CustomDomain)
}

func TestReconcileCustomDomain_FreshSingleImage_ChainServiceNameEmpty(t *testing.T) {
	// ENG-264 regression. A freshly-provisioned single-image lease has its
	// lone item normalized to DefaultServiceName ("app") on the provision path
	// (NormalizeProvisionRequest), so the container carries
	// fred.service_name="app" and recoverState rebuilds
	// prov.Items[].ServiceName="app". A custom_domain set AFTER deploy arrives
	// here from chain via leaseitems.FromLease, which copies the RAW on-chain
	// service_name — "" for a single-image deploy created without
	// -service-name. Matching "app" against "" finds nothing, so drift is never
	// detected and the domain is silently dropped (no -custom router, no cert).
	//
	// The reconcile must normalize BOTH sides (a lone unnamed item → "app")
	// before matching. We assert drift IS detected by driving the synchronous
	// Restart-error path (missing active release authority): that error only
	// fires if an override was computed, i.e. chain "" matched container
	// "app". Before the fix this returns nil (no drift); after, it errors.
	const leaseUUID = durableCallbackTestLeaseUUID
	_, callbackURL, lifecycleCallbackURL := newTestRestoreCallbackAuthority(t)
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: leaseUUID,
		Tenant:               "tenant-a",
		ProviderUUID:         "prov-1",
		SKU:                  "docker-small",
		Status:               backend.ProvisionStatusReady,
		StackManifest:        routableCustomDomainStack("app"),
		ContainerIDs:         []string{"old-c1"},
		CallbackURL:          callbackURL,
		LifecycleCallbackURL: lifecycleCallbackURL,
		Items: []backend.LeaseItem{
			{SKU: "docker-small", Quantity: 1, ServiceName: "app", CustomDomain: ""},
		},
		Quantity: 1},
	}
	prov.ResourceProfiles = testResourceProfiles(t, prov.Items)
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{leaseUUID: prov})
	attachBoundMaintenanceCallbackStore(t, b)
	b.cfg.Ingress = IngressConfig{
		Enabled:        true,
		WildcardDomain: "barney0.manifest0.net",
		Entrypoint:     "websecure",
	}

	err := b.ReconcileCustomDomain(context.Background(), leaseUUID, []backend.LeaseItem{
		{SKU: "docker-small", Quantity: 1, ServiceName: "", CustomDomain: "new.example.com"},
	})
	require.Error(t, err,
		`drift must be detected: chain service_name="" must match container ServiceName="app" after normalization (ENG-264)`)

	// prov.Items is never mutated off-actor — value remains the original "".
	b.provisionsMu.RLock()
	got := b.provisions[leaseUUID].Items[0].CustomDomain
	b.provisionsMu.RUnlock()
	assert.Equal(t, "", got, "prov.Items must be unchanged (no off-actor mutation; commit is actor/success-only)")
}

func TestReconcileCustomDomain_NotDNSReady_DoesNotEmit(t *testing.T) {
	// ENG-266: domain set on chain, container has none yet, DNS not pointing
	// here → reconcile must NOT stage a change (no -custom router, no order, no
	// Restart). With no change staged, the method returns nil and the in-memory
	// value stays "".
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
		Status: backend.ProvisionStatusReady, StackManifest: routableCustomDomainStack("app"),
		Items: []backend.LeaseItem{{SKU: "docker-small", ServiceName: "app", CustomDomain: ""}}},
	}
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{"lease-1": prov})
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	b.customDomainDNSReady = func(_ context.Context, _ string) bool { return false }

	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "", CustomDomain: "new.example.com"},
	})
	require.NoError(t, err)
	assert.Equal(t, "", b.provisions["lease-1"].Items[0].CustomDomain,
		"not-ready domain must not be staged for emission")
}

func TestReconcileCustomDomain_DNSReady_Emits(t *testing.T) {
	// Same shape as NotDNSReady but DNS ready → drift detected → Restart
	// attempted. Missing active release authority makes Restart fail synchronously,
	// which only fires if a change was staged.
	const leaseUUID = durableCallbackTestLeaseUUID
	_, callbackURL, lifecycleCallbackURL := newTestRestoreCallbackAuthority(t)
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: leaseUUID,
		Tenant: "t", ProviderUUID: "p", SKU: "docker-small",
		Status: backend.ProvisionStatusReady, StackManifest: routableCustomDomainStack("app"), ContainerIDs: []string{"c1"},
		CallbackURL: callbackURL, LifecycleCallbackURL: lifecycleCallbackURL,
		Items: []backend.LeaseItem{{SKU: "docker-small", Quantity: 1, ServiceName: "app", CustomDomain: ""}}, Quantity: 1},
	}
	prov.ResourceProfiles = testResourceProfiles(t, prov.Items)
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{leaseUUID: prov})
	attachBoundMaintenanceCallbackStore(t, b)
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	b.customDomainDNSReady = func(_ context.Context, _ string) bool { return true }

	err := b.ReconcileCustomDomain(context.Background(), leaseUUID, []backend.LeaseItem{
		{SKU: "docker-small", Quantity: 1, ServiceName: "", CustomDomain: "new.example.com"},
	})
	require.Error(t, err)
}

func TestReconcileCustomDomain_AlreadyEmitted_NotTornDownOnDNSBlip(t *testing.T) {
	// Domain already emitted; DNS now NOT matching (transient). Must NOT remove
	// it — no change staged, no Restart, value preserved.
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
		Status: backend.ProvisionStatusReady, StackManifest: routableCustomDomainStack("app"),
		Items: []backend.LeaseItem{{SKU: "docker-small", ServiceName: "app", CustomDomain: "live.example.com"}}},
	}
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{"lease-1": prov})
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	b.customDomainDNSReady = func(_ context.Context, _ string) bool { return false }

	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "", CustomDomain: "live.example.com"},
	})
	require.NoError(t, err)
	assert.Equal(t, "live.example.com", b.provisions["lease-1"].Items[0].CustomDomain,
		"an already-emitted domain must not be removed on a transient DNS mismatch")
}

func TestReconcileCustomDomain_Clear_NotGated(t *testing.T) {
	// Chain clears the domain; removal must proceed regardless of DNS readiness
	// (here the Restart fails without active release authority, proving a change was staged).
	const leaseUUID = durableCallbackTestLeaseUUID
	_, callbackURL, lifecycleCallbackURL := newTestRestoreCallbackAuthority(t)
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: leaseUUID,
		Tenant: "t", ProviderUUID: "p", SKU: "docker-small",
		Status: backend.ProvisionStatusReady, StackManifest: routableCustomDomainStack("app"), ContainerIDs: []string{"c1"},
		CallbackURL: callbackURL, LifecycleCallbackURL: lifecycleCallbackURL,
		Items: []backend.LeaseItem{{SKU: "docker-small", Quantity: 1, ServiceName: "app", CustomDomain: "old.example.com"}}, Quantity: 1},
	}
	prov.ResourceProfiles = testResourceProfiles(t, prov.Items)
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{leaseUUID: prov})
	attachBoundMaintenanceCallbackStore(t, b)
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	b.customDomainDNSReady = func(_ context.Context, _ string) bool { return false } // irrelevant for clear

	err := b.ReconcileCustomDomain(context.Background(), leaseUUID, []backend.LeaseItem{
		{SKU: "docker-small", Quantity: 1, ServiceName: "", CustomDomain: ""},
	})
	require.Error(t, err, "clear must still trigger restart admission")
}

func TestReconcileCustomDomain_ChangedDomain_NewNotReady(t *testing.T) {
	// ENG-266: domain changes old->new while new's DNS isn't pointing here yet.
	// The gate must keep the OLD domain emitted (not switch, not tear down) and
	// stage no change (no Restart) until new resolves.
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
		Status: backend.ProvisionStatusReady, StackManifest: routableCustomDomainStack("app"),
		Items: []backend.LeaseItem{{SKU: "docker-small", ServiceName: "app", CustomDomain: "old.example.com"}}},
	}
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{"lease-1": prov})
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	b.customDomainDNSReady = func(_ context.Context, _ string) bool { return false }

	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "", CustomDomain: "new.example.com"},
	})
	require.NoError(t, err)
	assert.Equal(t, "old.example.com", b.provisions["lease-1"].Items[0].CustomDomain,
		"a not-ready new domain must not replace the working old one")
}

func TestReconcileCustomDomain_ChangedDomain_NewReady(t *testing.T) {
	// Same change but new's DNS is ready → drift detected → Restart attempted
	// (fails without active release authority). prov.Items is unchanged
	// because there is no off-actor mutation; the commit lands on success only.
	const leaseUUID = durableCallbackTestLeaseUUID
	_, callbackURL, lifecycleCallbackURL := newTestRestoreCallbackAuthority(t)
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: leaseUUID,
		Tenant: "t", ProviderUUID: "p", SKU: "docker-small",
		Status: backend.ProvisionStatusReady, StackManifest: routableCustomDomainStack("app"), ContainerIDs: []string{"c1"},
		CallbackURL: callbackURL, LifecycleCallbackURL: lifecycleCallbackURL,
		Items: []backend.LeaseItem{{SKU: "docker-small", Quantity: 1, ServiceName: "app", CustomDomain: "old.example.com"}}, Quantity: 1},
	}
	prov.ResourceProfiles = testResourceProfiles(t, prov.Items)
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{leaseUUID: prov})
	attachBoundMaintenanceCallbackStore(t, b)
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	b.customDomainDNSReady = func(_ context.Context, _ string) bool { return true }

	err := b.ReconcileCustomDomain(context.Background(), leaseUUID, []backend.LeaseItem{
		{SKU: "docker-small", Quantity: 1, ServiceName: "", CustomDomain: "new.example.com"},
	})
	require.Error(t, err)
	assert.Equal(t, "old.example.com", b.provisions[leaseUUID].Items[0].CustomDomain,
		"prov.Items unchanged on failed redeploy (no off-actor mutation; commit is actor/success-only)")
}

func TestReconcileCustomDomain_MultiService_MixedReadiness(t *testing.T) {
	// Per-service independence: an already-emitted service is untouched while a
	// different service's not-ready new domain is deferred — same reconcile, no
	// Restart.
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
		Status: backend.ProvisionStatusReady, StackManifest: routableCustomDomainStack("frontend", "api"),
		Items: []backend.LeaseItem{
			{SKU: "docker-small", ServiceName: "frontend", CustomDomain: "live.example.com"},
			{SKU: "docker-small", ServiceName: "api", CustomDomain: ""},
		}},
	}
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{"lease-1": prov})
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	b.customDomainDNSReady = func(_ context.Context, d string) bool { return d == "live.example.com" }

	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "frontend", CustomDomain: "live.example.com"},
		{SKU: "docker-small", ServiceName: "api", CustomDomain: "notready.example.com"},
	})
	require.NoError(t, err)
	byService := map[string]string{}
	for _, it := range b.provisions["lease-1"].Items {
		byService[it.ServiceName] = it.CustomDomain
	}
	assert.Equal(t, "live.example.com", byService["frontend"], "already-emitted service untouched")
	assert.Equal(t, "", byService["api"], "not-ready service deferred independently")
}

func TestReconcileCustomDomain_DeferredThenReady(t *testing.T) {
	// ENG-266 core behavior: a domain set while DNS isn't ready is deferred on
	// one tick, then emitted on a later tick once DNS resolves — same domain, no
	// chain change in between.
	const leaseUUID = durableCallbackTestLeaseUUID
	_, callbackURL, lifecycleCallbackURL := newTestRestoreCallbackAuthority(t)
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: leaseUUID,
		Tenant: "t", ProviderUUID: "p", SKU: "docker-small",
		Status: backend.ProvisionStatusReady, StackManifest: routableCustomDomainStack("app"), ContainerIDs: []string{"c1"},
		CallbackURL: callbackURL, LifecycleCallbackURL: lifecycleCallbackURL,
		Items: []backend.LeaseItem{{SKU: "docker-small", Quantity: 1, ServiceName: "app", CustomDomain: ""}}, Quantity: 1},
	}
	prov.ResourceProfiles = testResourceProfiles(t, prov.Items)
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{leaseUUID: prov})
	attachBoundMaintenanceCallbackStore(t, b)
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}

	ready := false
	b.customDomainDNSReady = func(_ context.Context, _ string) bool { return ready }
	chain := []backend.LeaseItem{{SKU: "docker-small", Quantity: 1, ServiceName: "", CustomDomain: "app.example.com"}}

	// Tick 1: DNS not ready → deferred, no change staged, no error.
	require.NoError(t, b.ReconcileCustomDomain(context.Background(), leaseUUID, chain))
	assert.Equal(t, "", b.provisions[leaseUUID].Items[0].CustomDomain, "tick 1: deferred while DNS not ready")

	// Tick 2: DNS now ready → drift detected → Restart attempted (missing active authority
	// proves the override was computed this time).
	ready = true
	err := b.ReconcileCustomDomain(context.Background(), leaseUUID, chain)
	require.Error(t, err, "tick 2: restart admission is attempted once DNS becomes ready")
}

func TestReconcileCustomDomain_RecoverStateSwap_RedeploysNewDomain(t *testing.T) {
	// ENG-278 regression. A recoverState struct-swap that reverts
	// prov.Items[].CustomDomain to the OLD container-label value, landing in the
	// Ready window, must NOT cause the redeploy to render the old domain. The
	// override is captured read-only before the swap and re-applied by
	// ServiceName, so the redeploy renders NEW and the actor commits NEW.

	// Stack manifest with a routable port so the custom-domain Traefik label
	// (LabelCustomDomain) is actually rendered (ingress gate requires a port).
	stack := &manifest.StackManifest{
		Services: map[string]*manifest.Manifest{
			"app": {Image: "nginx:latest", Ports: map[string]manifest.PortConfig{"80/tcp": {}}},
		},
	}

	const leaseUUID = "550e8400-e29b-41d4-a716-446655440001"

	// mu guards both callbackPayload (written by the callback handler goroutine,
	// read at the assertion) and capturedProject (written by the compose Up mock).
	var mu sync.Mutex

	// Callback server signals redeploy completion.
	var callbackPayload backend.CallbackPayload
	var callbackRequestURI string
	callbackReceived := make(chan struct{})
	callbackServer := newCallbackTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p backend.CallbackPayload
		json.NewDecoder(r.Body).Decode(&p)
		w.WriteHeader(http.StatusOK)
		mu.Lock()
		callbackPayload = p
		callbackRequestURI = r.URL.RequestURI()
		mu.Unlock()
		select {
		case <-callbackReceived:
		default:
			close(callbackReceived)
		}
	}))
	defer callbackServer.Close()
	const lifecycleID = "550e8400-e29b-41d4-a716-446655440000"
	operationID := mustDockerOperationID(lifecycleID)
	operationURL := callbackServer.URL + "?operation_id=" + lifecycleID
	lifecycleURL := callbackServer.URL + "?lifecycle_id=" + lifecycleID
	substrate := ContainerInfo{
		ContainerID:          "old-app",
		LeaseUUID:            leaseUUID,
		BackendName:          "docker",
		SKU:                  "docker-small",
		Tenant:               "tenant-a",
		ProviderUUID:         nominalDockerProviderUUID,
		CallbackURL:          operationURL,
		LifecycleCallbackURL: lifecycleURL,
		ServiceName:          "app",
		Image:                "nginx:latest",
		InstanceIndex:        0,
		Status:               "running",
		CreatedAt:            time.Now().Add(-time.Minute),
		CustomDomain:         "old.example.com",
		Name:                 "fred-" + leaseUUID + "-app-0",
	}

	// Fake managed container carrying the OLD domain label — what recoverState
	// rebuilds prov.Items from.
	mock := &mockDockerClient{
		ListManagedContainersFn: func(ctx context.Context) ([]ContainerInfo, error) {
			mu.Lock()
			defer mu.Unlock()
			return []ContainerInfo{substrate}, nil
		},
		InspectContainerFn: func(ctx context.Context, containerID string) (*ContainerInfo, error) {
			mu.Lock()
			defer mu.Unlock()
			copy := substrate
			copy.ContainerID = containerID
			return &copy, nil
		},
	}

	var capturedProject *composetypes.Project
	composeMock := &mockComposeExecutor{
		UpFn: func(ctx context.Context, project *composetypes.Project, opts composeUpOpts) error {
			mu.Lock()
			capturedProject = project
			service := project.Services["app"]
			substrate.ContainerID = "new-app-c1"
			substrate.CustomDomain = service.Labels[LabelCustomDomain]
			substrate.MaintenanceID = mustParseMaintenanceID(t, service.Labels[LabelMaintenanceID])
			imageReference, err := containerImageReference(service.Image, service.Image, service.Labels)
			if err != nil {
				mu.Unlock()
				return err
			}
			substrate.Image = imageReference
			mu.Unlock()
			return nil
		},
		PSFn: func(ctx context.Context, projectName string) ([]composeContainerSummary, error) {
			return []composeContainerSummary{{ID: "new-app-c1", Service: "app", State: "running"}}, nil
		},
	}

	provisions := map[string]*provision{
		leaseUUID: {ProvisionState: leasesm.ProvisionState{LeaseUUID: leaseUUID,
			Tenant:               "tenant-a",
			ProviderUUID:         nominalDockerProviderUUID,
			SKU:                  "docker-small",
			Status:               backend.ProvisionStatusReady,
			StackManifest:        stack,
			ContainerIDs:         []string{"old-app"},
			ServiceContainers:    map[string][]string{"app": {"old-app"}},
			CallbackURL:          operationURL,
			LifecycleCallbackURL: lifecycleURL,
			Items: []backend.LeaseItem{
				{SKU: "docker-small", Quantity: 1, ServiceName: "app", CustomDomain: "old.example.com"},
			},
			Quantity: 1},
		},
	}

	b := newBackendForProvisionTest(t, mock, provisions)
	b.compose = composeMock
	seedCustomDomainMaintenanceAuthority(
		t, b, leaseUUID, stack, provisions[leaseUUID].Items,
		operationID, operationURL, lifecycleURL, callbackServer.Client(),
	)
	b.cfg.StartupVerifyDuration = 10 * time.Millisecond
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}

	chain := []backend.LeaseItem{{SKU: "docker-small", Quantity: 1, ServiceName: "", CustomDomain: "new.example.com"}}

	// 1. Compute the override read-only while Ready (mirrors ReconcileCustomDomain
	//    under provisionsMu), with the new domain DNS-ready.
	// DNS readiness is supplied directly to computeCustomDomainOverrides here, so
	// b.customDomainDNSReady (the production probe) is intentionally not wired in this white-box test.
	b.provisionsMu.Lock()
	prov := b.provisions[leaseUUID]
	overrides := b.computeCustomDomainOverrides(prov, chain, map[string]bool{"new.example.com": true})
	b.provisionsMu.Unlock()
	require.Equal(t, map[string]string{"app": "new.example.com"}, overrides,
		`chain service_name "" must normalize to "app" and stage the new domain`)

	// 2. Concurrent recoverState lands in the Ready window: it rebuilds the
	//    provision from the OLD-labeled container and swaps the map.
	require.NoError(t, b.recoverState(context.Background()))
	b.provisionsMu.RLock()
	swapped := b.provisions[leaseUUID].Items[0].CustomDomain
	b.provisionsMu.RUnlock()
	require.Equal(t, "old.example.com", swapped, "sanity: recoverState swapped prov.Items back to the old domain")

	// 3. Route the redeploy with the pre-swap override.
	requestPayload, err := json.Marshal(overrides)
	require.NoError(t, err)
	request, err := b.maintenanceSettlement.NewMaintenanceRequestAuthority(
		mustParseMaintenanceID(t, "6ba7b811-9dad-41d1-80b4-00c04fd430c8"), shared.MaintenanceIntentCustomDomain,
		leaseUUID, lifecycleURL, requestPayload,
	)
	require.NoError(t, err)
	route, err := customDomainRoute(overrides)
	require.NoError(t, err)
	require.NoError(t, b.routeReplaceRestart(context.Background(), request, route))

	// 4. Wait for the async redeploy to complete.
	select {
	case <-callbackReceived:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for redeploy callback")
	}
	mu.Lock()
	gotStatus := callbackPayload.Status
	gotCallbackRequestURI := callbackRequestURI
	mu.Unlock()
	require.Equal(t, backend.CallbackStatusSuccess, gotStatus)
	require.Equal(t, "/callbacks/provision?lifecycle_id="+lifecycleID, gotCallbackRequestURI,
		"custom-domain redeploy must reuse the typed lifecycle capability")

	// 5. The redeploy rendered the NEW domain despite the swap.
	mu.Lock()
	proj := capturedProject
	mu.Unlock()
	require.NotNil(t, proj, "compose Up was not called")
	assert.Equal(t, "new.example.com", proj.Services["app"].Labels[LabelCustomDomain],
		"redeploy must render the new domain even though recoverState swapped prov.Items to the old one")

	// 6. The actor committed the new domain to prov.Items on success.
	b.provisionsMu.RLock()
	committed := b.provisions[leaseUUID].Items[0].CustomDomain
	status := b.provisions[leaseUUID].Status
	committedOperationURL := b.provisions[leaseUUID].CallbackURL
	committedLifecycleURL := b.provisions[leaseUUID].LifecycleCallbackURL
	b.provisionsMu.RUnlock()
	assert.Equal(t, "new.example.com", committed, "actor must commit the new domain to prov.Items on success")
	assert.Equal(t, backend.ProvisionStatusReady, status)
	assert.Equal(t, operationURL, committedOperationURL,
		"autonomous custom-domain reconciliation must preserve the operation half of the callback pair")
	assert.Equal(t, lifecycleURL, committedLifecycleURL,
		"autonomous custom-domain reconciliation must preserve lifecycle authority")

	b.stopCancel()
	b.wg.Wait()
}

func TestReconcileCustomDomain_ConcurrentRecoverState_NoRace(t *testing.T) {
	// Lock-discipline guard (run under -race): ReconcileCustomDomain and
	// recoverState hammering the same lease concurrently must not race and must
	// converge to the new domain. Correctness of the interleaving is pinned by
	// TestReconcileCustomDomain_RecoverStateSwap_RedeploysNewDomain.
	stack := &manifest.StackManifest{
		Services: map[string]*manifest.Manifest{
			"app": {Image: "nginx:latest", Ports: map[string]manifest.PortConfig{"80/tcp": {}}},
		},
	}
	const (
		leaseUUID = "550e8400-e29b-41d4-a716-446655440002"
	)
	operationID := mustDockerOperationID("550e8400-e29b-41d4-a716-446655440000")

	callbackReceived := make(chan struct{}, 1)
	callbackServer := newCallbackTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		select {
		case callbackReceived <- struct{}{}:
		default:
		}
	}))
	defer callbackServer.Close()
	operationURL := callbackServer.URL + "?operation_id=" + operationID.String()
	lifecycleURL := callbackServer.URL + "?lifecycle_id=" + operationID.String()

	var substrateMu sync.Mutex
	substrate := ContainerInfo{
		ContainerID: "old-app", LeaseUUID: leaseUUID, SKU: "docker-small",
		BackendName: "docker",
		Tenant:      "tenant-a", ProviderUUID: nominalDockerProviderUUID,
		CallbackURL: operationURL, LifecycleCallbackURL: lifecycleURL,
		ServiceName: "app", InstanceIndex: 0, Status: "running",
		CreatedAt:    time.Now().Add(-time.Minute),
		CustomDomain: "old.example.com", Image: "nginx:latest",
		Name: "fred-" + leaseUUID + "-app-0",
	}
	mock := &mockDockerClient{
		ListManagedContainersFn: func(ctx context.Context) ([]ContainerInfo, error) {
			substrateMu.Lock()
			defer substrateMu.Unlock()
			return []ContainerInfo{substrate}, nil
		},
		InspectContainerFn: func(ctx context.Context, containerID string) (*ContainerInfo, error) {
			substrateMu.Lock()
			defer substrateMu.Unlock()
			copy := substrate
			copy.ContainerID = containerID
			return &copy, nil
		},
	}
	composeMock := &mockComposeExecutor{
		UpFn: func(ctx context.Context, project *composetypes.Project, opts composeUpOpts) error {
			service := project.Services["app"]
			substrateMu.Lock()
			substrate.ContainerID = "new-app-c1"
			substrate.CustomDomain = service.Labels[LabelCustomDomain]
			substrate.MaintenanceID = mustParseMaintenanceID(t, service.Labels[LabelMaintenanceID])
			imageReference, err := containerImageReference(service.Image, service.Image, service.Labels)
			if err != nil {
				substrateMu.Unlock()
				return err
			}
			substrate.Image = imageReference
			substrateMu.Unlock()
			return nil
		},
		PSFn: func(ctx context.Context, projectName string) ([]composeContainerSummary, error) {
			return []composeContainerSummary{{ID: "new-app-c1", Service: "app", State: "running"}}, nil
		},
	}
	provisions := map[string]*provision{
		leaseUUID: {ProvisionState: leasesm.ProvisionState{LeaseUUID: leaseUUID,
			Tenant: "tenant-a", ProviderUUID: nominalDockerProviderUUID, SKU: "docker-small",
			Status: backend.ProvisionStatusReady, StackManifest: stack,
			ContainerIDs: []string{"old-app"}, ServiceContainers: map[string][]string{"app": {"old-app"}},
			CallbackURL: operationURL, LifecycleCallbackURL: lifecycleURL,
			Items:    []backend.LeaseItem{{SKU: "docker-small", Quantity: 1, ServiceName: "app", CustomDomain: "old.example.com"}},
			Quantity: 1}},
	}

	b := newBackendForProvisionTest(t, mock, provisions)
	b.compose = composeMock
	seedCustomDomainMaintenanceAuthority(
		t, b, leaseUUID, stack, provisions[leaseUUID].Items,
		operationID, operationURL, lifecycleURL, callbackServer.Client(),
	)
	b.cfg.StartupVerifyDuration = 10 * time.Millisecond
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	// recordingDNS so we can assert the candidate filter holds under concurrency:
	// only the changed domain is ever resolved (customDomainDNSReady is invoked
	// solely from the reconcile goroutine below — recoverState never resolves —
	// so *resolved is safe to read after the loop completes).
	resolved := recordingDNS(b, func(string) bool { return true })

	chain := []backend.LeaseItem{{SKU: "docker-small", Quantity: 1, ServiceName: "", CustomDomain: "new.example.com"}}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_ = b.recoverState(context.Background())
		}
	}()
	// Reconcile retries against the concurrent swap until the redeploy is
	// accepted (ErrInvalidState/no-op ticks are expected while a swap is mid-flight).
	require.Eventually(t, func() bool {
		_ = b.ReconcileCustomDomain(context.Background(), leaseUUID, chain)
		select {
		case <-callbackReceived:
			return true
		default:
			return false
		}
	}, 5*time.Second, 20*time.Millisecond)
	wg.Wait()

	// ENG-277: even under concurrent recoverState swaps, only the changed
	// candidate domain is ever resolved — never the already-emitted value
	// ("old.example.com"), which is never a chain-desired value.
	for _, d := range *resolved {
		assert.Equal(t, "new.example.com", d, "only the candidate domain may be resolved, even under concurrency")
	}

	b.stopCancel()
	b.wg.Wait()
}

// recordingDNS wraps customDomainDNSReady to record which domains are resolved
// and return a per-domain readiness verdict. Uses the existing injectable seam
// (no test-only production code).
func recordingDNS(b *Backend, ready func(d string) bool) *[]string {
	var mu sync.Mutex
	var resolved []string
	b.customDomainDNSReady = func(_ context.Context, d string) bool {
		mu.Lock()
		resolved = append(resolved, d)
		mu.Unlock()
		return ready(d)
	}
	return &resolved
}

func TestReconcileCustomDomain_SteadyState_NoDNS(t *testing.T) {
	// A Ready lease whose custom domain already equals the chain value must
	// perform ZERO DNS lookups (ENG-277 primary acceptance).
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
		Status: backend.ProvisionStatusReady, StackManifest: routableCustomDomainStack("app"),
		Items: []backend.LeaseItem{{SKU: "docker-small", ServiceName: "app", CustomDomain: "live.example.com"}}},
	}
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{"lease-1": prov})
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	resolved := recordingDNS(b, func(string) bool { return true })

	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "", CustomDomain: "live.example.com"},
	})
	require.NoError(t, err)
	assert.Empty(t, *resolved, "an already-emitted unchanged domain must not be resolved")
}

func TestReconcileCustomDomain_CandidateOnly_ResolvesOnlyChanged(t *testing.T) {
	// Two services: one already-emitted (unchanged), one changed. Only the
	// changed domain is a candidate, so only it is resolved.
	const leaseUUID = durableCallbackTestLeaseUUID
	_, callbackURL, lifecycleCallbackURL := newTestRestoreCallbackAuthority(t)
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: leaseUUID,
		Tenant: "t", ProviderUUID: "p", SKU: "docker-small",
		Status: backend.ProvisionStatusReady, StackManifest: routableCustomDomainStack("frontend", "api"), ContainerIDs: []string{"c1"},
		CallbackURL: callbackURL, LifecycleCallbackURL: lifecycleCallbackURL,
		Items: []backend.LeaseItem{
			{SKU: "docker-small", Quantity: 1, ServiceName: "frontend", CustomDomain: "live.example.com"},
			{SKU: "docker-small", Quantity: 1, ServiceName: "api", CustomDomain: ""},
		}, Quantity: 1},
	}
	prov.ResourceProfiles = testResourceProfiles(t, prov.Items)
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{leaseUUID: prov})
	attachBoundMaintenanceCallbackStore(t, b)
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	resolved := recordingDNS(b, func(string) bool { return true })

	// The changed (api) domain stages an override → routeReplaceRestart fails on
	// missing active release authority; that only happens if api was
	// resolved+gated, confirming the candidate path ran end-to-end.
	err := b.ReconcileCustomDomain(context.Background(), leaseUUID, []backend.LeaseItem{
		{SKU: "docker-small", Quantity: 1, ServiceName: "frontend", CustomDomain: "live.example.com"},
		{SKU: "docker-small", Quantity: 1, ServiceName: "api", CustomDomain: "new.example.com"},
	})
	require.Error(t, err)
	assert.Equal(t, []string{"new.example.com"}, *resolved,
		"only the changed domain is a candidate; the already-emitted one must not be resolved")
}

func TestReconcileCustomDomain_NotReady_NoDNS(t *testing.T) {
	// A not-Ready lease must perform ZERO DNS lookups (the pre-pass returns
	// before resolving). Pre-ENG-277 the all-domains precompute ran before the
	// Ready gate and would resolve here.
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
		Status: backend.ProvisionStatusProvisioning,
		Items:  []backend.LeaseItem{{SKU: "docker-small", ServiceName: "app", CustomDomain: ""}}},
	}
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{"lease-1": prov})
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	resolved := recordingDNS(b, func(string) bool { return true })

	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "", CustomDomain: "new.example.com"},
	})
	require.NoError(t, err)
	assert.Empty(t, *resolved, "a not-Ready lease must not resolve any custom domain")
}

func TestReconcileCustomDomain_InvalidChangedDomain_NoDNS(t *testing.T) {
	// A changed-but-invalid domain (subdomain of the wildcard) is rejected by
	// validation, so it is NOT a candidate and is never resolved (validate
	// before resolve). No override is staged.
	prov := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1",
		Status: backend.ProvisionStatusReady, StackManifest: routableCustomDomainStack("app"),
		Items: []backend.LeaseItem{{SKU: "docker-small", ServiceName: "app", CustomDomain: ""}}},
	}
	b := newBackendForTest(&mockDockerClient{}, map[string]*provision{"lease-1": prov})
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	resolved := recordingDNS(b, func(string) bool { return true })

	err := b.ReconcileCustomDomain(context.Background(), "lease-1", []backend.LeaseItem{
		{SKU: "docker-small", ServiceName: "", CustomDomain: "evil.barney0.manifest0.net"},
	})
	require.NoError(t, err)
	assert.Empty(t, *resolved, "an invalid changed domain must not be resolved")
	assert.Equal(t, "", b.provisions["lease-1"].Items[0].CustomDomain)
}

func TestReconcileCustomDomain_AmbiguousRedeployPreservesIntentAndDoesNotCommit(t *testing.T) {
	// A Compose Up error is post-effect ambiguity: the remote request may still
	// publish its target after the immediate inventory read. The actor must not
	// commit the new domain or emit a terminal callback; durable recovery owns the
	// exact Started maintenance generation from this point.
	stack := &manifest.StackManifest{
		Services: map[string]*manifest.Manifest{
			"app": {Image: "nginx:latest", Ports: map[string]manifest.PortConfig{"80/tcp": {}}},
		},
	}

	callbackReceived := make(chan struct{}, 1)
	callbackServer := newCallbackTestServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		select {
		case callbackReceived <- struct{}{}:
		default:
		}
	}))
	defer callbackServer.Close()
	const (
		leaseUUID = "550e8400-e29b-41d4-a716-446655440003"
	)
	operationID := mustDockerOperationID("550e8400-e29b-41d4-a716-446655440000")
	operationURL := callbackServer.URL + "?operation_id=" + operationID.String()
	lifecycleURL := callbackServer.URL + "?lifecycle_id=" + operationID.String()

	sourceContainer := ContainerInfo{
		ContainerID:          "old-app",
		LeaseUUID:            leaseUUID,
		BackendName:          "docker",
		Tenant:               "tenant-a",
		ProviderUUID:         nominalDockerProviderUUID,
		CallbackURL:          operationURL,
		LifecycleCallbackURL: lifecycleURL,
		SKU:                  "docker-small",
		ServiceName:          "app",
		Image:                "nginx:latest",
		InstanceIndex:        0,
		Status:               "running",
		CreatedAt:            time.Now().Add(-time.Minute),
		CustomDomain:         "old.example.com",
		Name:                 "fred-" + leaseUUID + "-app-0",
	}
	mock := &mockDockerClient{
		ListManagedContainersFn: func(context.Context) ([]ContainerInfo, error) {
			return []ContainerInfo{sourceContainer}, nil
		},
		InspectContainerFn: func(ctx context.Context, containerID string) (*ContainerInfo, error) {
			copy := sourceContainer
			copy.ContainerID = containerID
			return &copy, nil
		},
	}
	// Worker fails on the forward deploy, then the source rollback succeeds.
	// This produces a definitive Failed maintenance completion while restoring
	// the lease to Ready; OnSuccess for the target generation is never invoked.
	var upCalls int
	composeMock := &mockComposeExecutor{
		UpFn: func(ctx context.Context, project *composetypes.Project, opts composeUpOpts) error {
			upCalls++
			if upCalls == 1 {
				return fmt.Errorf("compose up failed (test)")
			}
			return nil
		},
		PSFn: func(context.Context, string) ([]composeContainerSummary, error) {
			return []composeContainerSummary{{
				ID: sourceContainer.ContainerID, Service: "app", State: "running",
			}}, nil
		},
	}

	provisions := map[string]*provision{
		leaseUUID: {ProvisionState: leasesm.ProvisionState{LeaseUUID: leaseUUID,
			Tenant:               "tenant-a",
			ProviderUUID:         nominalDockerProviderUUID,
			SKU:                  "docker-small",
			Status:               backend.ProvisionStatusReady,
			StackManifest:        stack,
			ContainerIDs:         []string{"old-app"},
			ServiceContainers:    map[string][]string{"app": {"old-app"}},
			CallbackURL:          operationURL,
			LifecycleCallbackURL: lifecycleURL,
			Items: []backend.LeaseItem{
				{SKU: "docker-small", Quantity: 1, ServiceName: "app", CustomDomain: "old.example.com"},
			},
			Quantity: 1},
		},
	}

	b := newBackendForProvisionTest(t, mock, provisions)
	b.compose = composeMock
	seedCustomDomainMaintenanceAuthority(
		t, b, leaseUUID, stack, provisions[leaseUUID].Items,
		operationID, operationURL, lifecycleURL, callbackServer.Client(),
	)
	b.cfg.StartupVerifyDuration = 10 * time.Millisecond
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}
	b.customDomainDNSReady = func(_ context.Context, _ string) bool { return true }

	// Drive the PUBLIC reconcile path. The route + ack succeed (Status flips to
	// Restarting) and ReconcileCustomDomain returns nil; the redeploy then fails
	// asynchronously in the worker.
	err := b.ReconcileCustomDomain(context.Background(), leaseUUID, []backend.LeaseItem{
		{SKU: "docker-small", Quantity: 1, ServiceName: "", CustomDomain: "new.example.com"},
	})
	require.NoError(t, err, "route + ack succeed; the redeploy fails asynchronously in the worker")

	require.Eventually(t, func() bool {
		intent, found, readErr := b.maintenanceSettlement.GetMaintenanceIntent(leaseUUID)
		return readErr == nil && found &&
			intent.ExecutionPhase() == shared.MaintenanceExecutionStarted &&
			!b.actorOwnsMaintenance(leaseUUID, intent.MaintenanceID())
	}, 2*time.Second, 5*time.Millisecond,
		"the exact Started generation must hand off from the live worker to recovery")
	select {
	case <-callbackReceived:
		t.Fatal("an ambiguous Compose result must not emit a terminal callback")
	case <-time.After(50 * time.Millisecond):
	}

	// The actor committed nothing: prov.Items still carries the OLD domain, and
	// the lease is not left Ready-with-the-new-domain.
	b.provisionsMu.RLock()
	got := b.provisions[leaseUUID].Items[0].CustomDomain
	status := b.provisions[leaseUUID].Status
	b.provisionsMu.RUnlock()
	assert.Equal(t, "old.example.com", got,
		"a failed worker redeploy must not commit the new domain to prov.Items (OnSuccess is success-only)")
	assert.Equal(t, backend.ProvisionStatusRestarting, status,
		"post-effect ambiguity remains non-terminal until strict recovery settles the generation")

	b.stopCancel()
	b.wg.Wait()
}

func TestReconcileCustomDomain_WindowDeferralThenSelfHeal(t *testing.T) {
	// White-box (ENG-277 window safety). The candidate pre-pass and the main
	// diff read prov twice across the resolve window. If a recoverState swap
	// changes the emitted value in that window, a domain that was NOT a candidate
	// (so dnsReady lacks it) becomes a change the main pass sees → the asymmetric
	// gate DEFERS it that tick (no tear-down), and the NEXT tick's pre-pass
	// resolves it → emits. The swap is represented by two prov states.
	b := newBackendForTest(&mockDockerClient{}, nil)
	b.cfg.Ingress = IngressConfig{Enabled: true, WildcardDomain: "barney0.manifest0.net", Entrypoint: "websecure"}

	chain := []backend.LeaseItem{{SKU: "docker-small", ServiceName: "", CustomDomain: "new.example.com"}}
	// Pre-pass state: domain already emitted == desired → NOT a candidate.
	provPrepass := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1", StackManifest: routableCustomDomainStack("app"),
		Items: []backend.LeaseItem{{SKU: "docker-small", ServiceName: "app", CustomDomain: "new.example.com"}}}}
	// Window state after a recoverState swap: emitted reverted to old.
	provSwapped := &provision{ProvisionState: leasesm.ProvisionState{LeaseUUID: "lease-1", StackManifest: routableCustomDomainStack("app"),
		Items: []backend.LeaseItem{{SKU: "docker-small", ServiceName: "app", CustomDomain: "old.example.com"}}}}

	// The helpers require the caller to hold provisionsMu; we wrap each call to
	// match the production call shape (the prov values here are local, so the
	// lock guards nothing real in the test — it just honors the precondition).
	b.provisionsMu.RLock()
	cands := b.customDomainDNSCandidates(provPrepass, chain)
	b.provisionsMu.RUnlock()
	require.Empty(t, cands, "an already-emitted domain is not a DNS candidate")

	// Tick 1 main pass on the swapped state with the (empty) dnsReady: the now-
	// changed domain is unresolved → DEFERRED (emitted preserved, no override).
	b.provisionsMu.RLock()
	deferred := b.computeCustomDomainOverrides(provSwapped, chain, map[string]bool{})
	b.provisionsMu.RUnlock()
	assert.Empty(t, deferred, "an unresolved changed domain must be deferred, not applied")

	// Tick 2 pre-pass on the swapped state: now a candidate → resolved.
	b.provisionsMu.RLock()
	cands2 := b.customDomainDNSCandidates(provSwapped, chain)
	b.provisionsMu.RUnlock()
	require.Equal(t, []string{"new.example.com"}, cands2, "the changed domain is now a candidate")

	// Tick 2 main pass with the resolved-ready domain: SELF-HEAL → emits.
	b.provisionsMu.RLock()
	healed := b.computeCustomDomainOverrides(provSwapped, chain, map[string]bool{"new.example.com": true})
	b.provisionsMu.RUnlock()
	assert.Equal(t, map[string]string{"app": "new.example.com"}, healed, "next tick emits the new domain")
}
