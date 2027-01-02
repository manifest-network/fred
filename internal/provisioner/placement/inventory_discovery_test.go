package placement

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

func firstInventoryHold(t *testing.T) quarantineReaffirmationFixture {
	t.Helper()
	const lease = reconciliationSweepLease
	setup := newR5SweepFixture(t)
	f := quarantineReaffirmationFixture{
		coordinatorFixture: coordinatorFixture{store: setup.store, coordinator: setup.coordinator},
		reconciliation:     setup.reconciler,
	}
	sweep, err := f.reconciliation.BeginSweep()
	require.NoError(t, err)
	defer sweep.End()
	require.NoError(t, sweep.RecordUntrusted("backend-a", []string{lease}))
	require.NoError(t, sweep.SealInventory())
	_, err = sweep.Project()
	require.NoError(t, err)
	require.True(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
	require.NotContains(t, f.store.lifecycleCache, lease)
	require.False(t, f.store.CurrentLifecycle(lease).Authorized())
	return f
}

func TestFirstProvisionAfterUnownedHold(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, kind := range []string{"typed", "legacy", "unknown"} {
		for _, when := range []string{"same process", "reopened"} {
			t.Run(kind+"/"+when, func(t *testing.T) {
				f := firstInventoryHold(t)
				if when == "reopened" {
					path := f.store.db.Path()
					require.NoError(t, f.store.Close())
					reopened, err := OpenStore(path, freshTestProviderUUID)
					require.NoError(t, err)
					f = f.bindReopened(t, reopened)
				}
				require.NotContains(t, f.store.lifecycleCache, lease)
				row := backend.ProvisionInfo{
					LeaseUUID: lease, BackendName: "backend-a", Tenant: "older-tenant", ProviderUUID: freshTestProviderUUID,
				}
				id := requireLifecycleID(t, "8116")
				switch kind {
				case "typed":
					row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id.String()}
				case "legacy":
					row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
				}
				projectRetiredRow(t, f, "backend-a", row)
				require.Equal(t, StateConfirmed, f.store.Lookup(lease).State())
				c := f.store.lifecycleCache[lease]
				if kind == "unknown" {
					require.True(t, c.localStorage.Valid())
					require.Equal(t, row.Tenant, c.localTenant)
					require.False(t, f.store.CurrentLifecycle(lease).Authorized())
				} else {
					require.True(t, c.usable())
					require.Equal(t, row.Tenant, c.principal.tenant)
					require.Equal(t, row.ProviderUUID, c.principal.providerUUID)
					require.Equal(t, kind == "typed", c.id.Valid())
					if kind == "typed" {
						require.Equal(t, id, c.id)
						require.True(t, f.store.CurrentLifecycle(lease).Authorized())
					} else {
						require.Equal(t, LifecycleVerdictLegacy, f.store.CurrentLifecycle(lease).Verdict())
					}
				}
				f = f.reopen(t)
				projectIdleOwner(t, f, "retention only")
				require.False(t, f.store.CurrentLifecycle(lease).Authorized())
				held, err := f.store.reserveRestoreSource(lease)
				require.NoError(t, err)
				defer f.store.releaseRestoreSource(held)
				wrong := testBackendRequestSnapshot(t)
				right, err := newBackendRequestSnapshot(row.Tenant, row.ProviderUUID, wrong.Items())
				require.NoError(t, err)
				require.True(t, held.allows(f.store.Lookup(lease), right, f.store.providerUUID))
				require.False(t, held.allows(f.store.Lookup(lease), wrong, f.store.providerUUID))
			})
		}
	}
}

func TestUnownedHoldWithLifecycleCannotDiscoverAgain(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, data := range []string{evidenceFreeSentinelRow, "{"} {
		f := reopenWithLifecycleRow(t, firstInventoryHold(t), []byte(data))
		before := f.store.lifecycleCache[lease]
		require.False(t, before.usable())
		row := backend.ProvisionInfo{
			LeaseUUID: lease, BackendName: "backend-a", Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: requireLifecycleID(t, "8117").String()},
		}
		projectRetiredRow(t, f, "backend-a", row)
		require.False(t, f.store.CurrentLifecycle(lease).Authorized())
		require.Equal(t, before, f.store.lifecycleCache[lease])
		requireRetiredSource(t, f.store, false)
	}
}

func TestInspectionUnderstandsFirstInventoryHold(t *testing.T) {
	f := firstInventoryHold(t)
	path := f.store.db.Path()
	require.NoError(t, f.store.Close())
	expectation, err := NewAuthorityExpectation(freshTestProviderUUID, []string{"backend-a", "backend-b"})
	require.NoError(t, err)
	report, err := InspectAuthorityFile(path, expectation)
	require.NoError(t, err)
	require.NotContains(t, authorityDiagnosticCodes(report), "placement_lifecycle_missing")
	require.Len(t, report.Rows, 1)
	require.True(t, report.Rows[0].UntrustedPositive)
}

// An unrelated missing peer cannot turn a malformed tenant into an
// anonymous one or make a matching observation change a stable revision.
func TestIncompleteRetentionIdentity(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, tc := range []struct {
		name, tenant string
		invalid      bool
	}{
		{"omitted", "", false}, {"matching", "tenant-test", false},
		{"blank", " ", true}, {"malformed", "\xff", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			op := requireOperationID(t, "8118")
			token := requireTypedAttempt(t, s, lease, "backend-a", op)
			ok, err := confirmAttemptForTest(s, token)
			require.NoError(t, err)
			require.True(t, ok)
			before := s.Lookup(lease)
			f.backendA.retentions = []backend.RetainedLease{{LeaseUUID: lease, Tenant: tc.tenant}}
			sweep, err := f.reconciler.BeginSweep()
			require.NoError(t, err)
			projectCollectedRows(t, sweep)
			if !tc.invalid {
				require.Equal(t, before, s.Lookup(lease))
				return
			}
			require.True(t, s.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
			requireRetiredSource(t, s, false)
			f.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID: lease, BackendName: "backend-a", Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: op.String()},
			}}, nil, nil, nil)
			requireRetiredSource(t, s, true)
		})
	}
}

func TestPendingTenantRestrictionWithPartialRetention(t *testing.T) {
	for _, kind := range []inventoryReportKind{retentionReport, unpairedRetentionReport} {
		in := inventoryInput{
			owner: inventoryOwner{
				record: Placement{Backend: "backend-a", revision: 15}, exists: true, hasCapability: true,
				providerUUID: freshTestProviderUUID, capability: lifecycleCapability{backend: "backend-a"},
			},
			report:   inventoryReport{kind: kind, name: "backend-a", reporters: []string{"backend-a"}},
			observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
			protection: inventoryOperationActive, prior: inventoryDispute{Revision: 15, Backends: []string{"backend-a"}, RestrictTenant: "older-tenant"},
		}
		require.Equal(t, inventoryUnresolved{dispute: in.prior, barrier: unaccountedPositive}, in.decide())
		if kind == unpairedRetentionReport {
			in.report.untrusted = true
			change, ok := in.decide().(*inventoryChange)
			require.True(t, ok)
			require.True(t, change.placement.CanResolveUntrustedPositive("backend-a"))
		}
	}
}

func TestActiveAttemptWithDifferentIncumbent(t *testing.T) {
	const lease = reconciliationSweepLease
	id := requireOperationID(t, "8119")
	oldID := requireLifecycleID(t, "8120")
	nextID := lifecycleIDFromOperation(t, id)
	request := testBackendRequestSnapshot(t)
	principal := runtimePrincipal{tenant: request.Tenant(), providerUUID: request.ProviderUUID()}
	in := inventoryInput{
		owner: inventoryOwner{
			lease: lease, providerUUID: request.ProviderUUID(), exists: true, hasCapability: true,
			record:     Placement{Backend: "backend-a", Attempt: "backend-b", attemptOperationID: id, attemptRequestSnapshot: request, revision: 19},
			capability: lifecycleCapability{backend: "backend-a", id: oldID, principal: principal, attemptBackend: "backend-b", attemptID: nextID},
		},
		protection: inventoryOperationActive, observed: true, complete: true,
	}
	in.report = inventoryReport{kind: provisionReport, name: "backend-b", reporters: []string{"backend-b"}, principal: principal,
		generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: nextID}}
	in.only = inventoryPositiveObservation{backendName: "backend-b", class: inventoryPositiveProvision}
	require.Equal(t, inventoryUnresolved{barrier: unaccountedPositive}, in.decide())
	in.report.name, in.report.reporters, in.only.backendName = "backend-a", []string{"backend-a"}, "backend-a"
	in.report.generation.ID = oldID
	require.Equal(t, inventoryFenced{}, in.decide())
	in.report.name, in.report.reporters, in.only.backendName = "backend-c", []string{"backend-c"}, "backend-c"
	change, ok := in.decide().(*inventoryChange)
	require.True(t, ok)
	require.Equal(t, []string{"backend-a", "backend-b", "backend-c"}, change.placement.ConflictBackends)
}

func TestPartialAttemptProviderChecksBothDurableIdentities(t *testing.T) {
	op := requireOperationID(t, "8121")
	id := lifecycleIDFromOperation(t, op)
	request := testBackendRequestSnapshot(t)
	owner := inventoryOwner{
		providerUUID: request.ProviderUUID(), exists: true, hasCapability: true,
		record:     Placement{Attempt: "backend-a", attemptOperationID: op, attemptRequestSnapshot: request},
		capability: lifecycleCapability{attemptBackend: "backend-a", attemptID: id},
	}
	report := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"},
		generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id}}
	require.Equal(t, ownerMatching, owner.assess(report, "").identity)
	report.principal.providerUUID = request.ProviderUUID()
	require.Equal(t, ownerRejected, owner.assess(report, "").identity)
	report.principal.providerUUID = "other-provider"
	require.Equal(t, ownerContradiction, owner.assess(report, "").identity)
	// OpenStore refuses a provider mismatch. Even a synthetic mismatched
	// request must not hide a contradiction behind an omitted tenant.
	owner.providerUUID = report.principal.providerUUID
	require.Equal(t, ownerContradiction, owner.assess(report, "").identity)
}

func TestDetachedQuarantinedOwnerLearnsTenantRestriction(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	pA := runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID}
	for _, tc := range []struct {
		name string
		cap  lifecycleCapability
	}{
		{"storage-only", lifecycleCapability{quarantined: true, localStorage: pinA}},
		{"pinned-backend", lifecycleCapability{backend: "backend-a", quarantined: true, localStorage: pinA}},
		{"anchored-quarantined", lifecycleCapability{backend: "backend-a", quarantined: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, hasCapability: true, capability: tc.cap}
			// Sweep 1a: unpaired retention or provision hold learns tenant-a without dropping it.
			for _, rep := range []inventoryReport{
				{kind: unpairedRetentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: runtimePrincipal{tenant: "tenant-a"}},
				{kind: unpairedProvisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}, principal: pA},
			} {
				ch := (inventoryInput{owner: o, report: rep, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
				require.True(t, ch.placement.untrustedPositive)
				require.NotNil(t, ch.lifecycle)
				require.Equal(t, "tenant-a", ch.lifecycle.localTenant)
				// Sweep 2: contradictory tenant raises hard conflict; omitted tenant preserves tenant-a.
				o2 := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true, record: ch.placement, capability: *ch.lifecycle}
				o2.record.revision = 2
				bad := (inventoryInput{owner: o2, observed: true, protection: inventoryWritable, complete: true, now: now,
					report: inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: runtimePrincipal{tenant: "tenant-b"}}}).decide().(*inventoryChange)
				require.True(t, bad.placement.ConflictOwnersUnknown)
				if tc.cap.localStorage.Valid() {
					same := (inventoryInput{owner: o2, observed: true, protection: inventoryWritable, complete: true, now: now,
						report: inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA}}).decide().(*inventoryChange)
					require.Equal(t, "tenant-a", same.lifecycle.localTenant)
				}
			}
			// Sweep 1b: maintenance-pending retention records valid RestrictTenant dispute with non-empty backend.
			unres, ok := (inventoryInput{owner: o, observed: true, protection: inventoryMaintenancePending, complete: true, now: now,
				report: inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: runtimePrincipal{tenant: "tenant-a"}}}).decide().(inventoryUnresolved)
			require.True(t, ok)
			require.Equal(t, inventoryDispute{Absent: true, Backends: []string{"backend-a"}, RestrictTenant: "tenant-a"}, unres.dispute)
			require.NoError(t, validateInventoryDisputes(topologyMetadata{Topology: []string{"backend-a"}, InventoryDisputes: map[string]inventoryDispute{lease: unres.dispute}}))
			// Sweep 2 from deferred dispute: contradictory tenant conflicts, omitted tenant preserves tenant-a.
			bad := (inventoryInput{owner: o, prior: unres.dispute, observed: true, protection: inventoryWritable, complete: true, now: now,
				report: inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: runtimePrincipal{tenant: "tenant-b"}}}).decide().(*inventoryChange)
			require.True(t, bad.placement.ConflictOwnersUnknown)
			same := (inventoryInput{owner: o, prior: unres.dispute, observed: true, protection: inventoryWritable, complete: true, now: now,
				report: inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA}}).decide().(*inventoryChange)
			require.Equal(t, "tenant-a", same.lifecycle.localTenant)
		})
	}
}
