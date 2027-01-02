package placement

import (
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/provisioner/lifecycle"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

func TestRestoreSourceAuthorityConstructors(t *testing.T) {
	for _, violation := range literalsMintedOutside(t, map[string]string{
		"restoreDelivery":           "attestRestore",
		"restoreSourceIdentity":     "sourceIdentityLocked",
		"restoreSourceReservation":  "reserveRestoreSourceLocked",
		"inventoryProjectionMarker": "committedProjectionLocked",
		"inventoryDispute":          "reconcileDispute",
		"inventoryInput":            "inventoryInputLocked",
		"inventoryReport":           "inspectInventoryLocked",
		"assessedReport":            "assess",
		"terminalRecovery":          "finishRefusedRecoveryCallback",
		"earlierProvision":          "installUnprojectedPositivesLocked",
	}) {
		t.Error(violation)
	}
}

// Use the real collector. A provision-to-retention overlap is moved out
// of both trusted classes at seal, before reconciliation chooses a policy.
func retiredSweep(t *testing.T, f quarantineReaffirmationFixture, owner string, row *backend.ProvisionInfo, retained, partial bool) *ReconciliationSweep {
	t.Helper()
	sweep, err := f.reconciliation.BeginSweep()
	require.NoError(t, err)
	t.Cleanup(sweep.End)
	for _, name := range []string{"backend-a", "backend-b"} {
		if partial && name != owner {
			continue
		}
		var rows []backend.ProvisionInfo
		var retentions []string
		if name == owner {
			if row != nil {
				current := *row
				current.BackendName = owner
				rows = []backend.ProvisionInfo{current}
			}
			if retained {
				retentions = []string{reconciliationSweepLease}
			}
		}
		id := testBackendStorageID(name)
		require.NoError(t, sweep.RecordProvision(name, id, rows))
		require.NoError(t, sweep.RecordRetention(name, id, retentions))
	}
	require.NoError(t, sweep.SealInventory())
	return sweep
}

func projectRetiredRow(t *testing.T, f quarantineReaffirmationFixture, owner string, row backend.ProvisionInfo) {
	t.Helper()
	sweep := retiredSweep(t, f, owner, &row, false, false)
	defer sweep.End()
	_, err := sweep.Project()
	require.NoError(t, err)
}

func TestIdleRetiredOverlapCannotMasqueradeAsRetention(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, tc := range []struct {
		name           string
		exact, partial bool
	}{
		{"partial exact", true, true}, {"partial contradiction", false, true},
		{"complete exact", true, false}, {"complete contradiction", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, saved := idleRetiredOwner(t)
			row := f.row
			if !tc.exact {
				row.Tenant = "different-tenant"
			}
			sweep := retiredSweep(t, f, "backend-a", &row, true, tc.partial)
			_, err := sweep.Project()
			require.NoError(t, err)
			sweep.End()
			f = f.reopen(t)
			requireRetiredSource(t, f.store, tc.exact)
			sweep = retiredSweep(t, f, "backend-a", &row, true, tc.partial)
			_, err = sweep.Project()
			require.NoError(t, err)
			sweep.End()
			f = f.reopen(t)
			want := saved
			if !tc.exact {
				want = saved.withoutRestoreLineage()
			}
			require.Equal(t, want, f.store.lifecycleCache[lease])
			requireRetiredSource(t, f.store, tc.exact)
			if !tc.exact {
				// A later report from this same node cannot resolve the
				// contradictory principal observed in an identity-pinned pair.
				projectIdleOwner(t, f, "exact")
				requireRetiredSource(t, f.store, false)
				require.True(t, f.store.Lookup(lease).ConflictOwnersUnknown)
				require.False(t, f.store.Lookup(lease).untrustedPositive)
			}
		})
	}
}

func TestRestoreSourceRetentionCannotResolveDispute(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"wrong generation", "wrong tenant", "wrong provider", "legacy generation", "unusable generation"} {
		for _, prior := range []string{"live", "retention only"} {
			t.Run(scenario+"/"+prior, func(t *testing.T) {
				f := newReaffirmationFixture(t, true, operation.KindRestore).reopen(t)
				original := f.store.lifecycleCache[lease]
				if prior == "retention only" {
					projectIdleOwner(t, f, prior)
					requireRetiredSource(t, f.store, true)
					f = f.reopen(t)
				}
				projectIdleOwner(t, f, scenario)
				// One known endpoint still owns teardown. A generation
				// dispute there must not become an unknown-owner conflict.
				require.Equal(t, StateConfirmed, f.store.Lookup(lease).State())
				require.True(t, f.store.lifecycleCache[lease].quarantined)
				require.Equal(t, original.id, f.store.lifecycleCache[lease].id)
				require.Equal(t, original.principal, f.store.lifecycleCache[lease].principal)
				requireRetiredSource(t, f.store, false)
				for _, later := range []string{"retention only", "exact", "retention only"} {
					f = f.reopen(t)
					projectIdleOwner(t, f, later)
					requireRetiredSource(t, f.store, false)
					require.False(t, f.store.CurrentLifecycle(lease).Authorized())
					require.NotContains(t, f.store.restoreClaims, lease)
				}
			})
		}
	}
}

func TestLiveOwnerPartialContradictionSurvivesRetention(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newReaffirmationFixture(t, true).reopen(t)
	row := f.row
	row.Tenant = "foreign-tenant"
	sweep := retiredSweep(t, f, "backend-a", &row, false, true)
	_, err := sweep.Project()
	require.NoError(t, err)
	sweep.End()
	requireRetiredSource(t, f.store, false)
	f = f.reopen(t)
	projectIdleOwner(t, f, "retention only")
	requireRetiredSource(t, f.store, false)
	require.False(t, f.store.CurrentLifecycle(lease).Authorized())
}

func TestIdleRetiredBrokenBindingNeverRoutes(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, fault := range []string{"owner", "bytes", "generation", "quarantine", "tenant", "missing"} {
		t.Run(fault, func(t *testing.T) {
			f, saved := idleRetiredOwner(t)
			changed := saved
			switch fault {
			case "owner":
				changed.backend = "backend-b"
			case "generation":
				changed.id = lifecycleIDFromOperation(t, requireOperationID(t, "8991"))
			case "quarantine":
				changed.quarantined = true
			case "tenant":
				changed.principal.tenant = "foreign"
			}
			encoded, err := encodeLifecycleCapability(changed)
			require.NoError(t, err)
			if fault == "bytes" {
				encoded = []byte("{")
			}
			require.NoError(t, f.store.db.Update(func(tx *bolt.Tx) error {
				bucket := tx.Bucket(lifecycleCapabilityBucketName)
				if fault == "missing" {
					return bucket.Delete([]byte(lease))
				}
				return bucket.Put([]byte(lease), encoded)
			}))
			f = f.reopen(t)
			require.False(t, f.store.lifecycleCache[lease].usable())
			requireRetiredSource(t, f.store, false)
			projectRetiredRow(t, f, "backend-a", f.row)
			requireRetiredSource(t, f.store, false)
			f = f.reopen(t)
			requireRetiredSource(t, f.store, false)
			projectRetiredRow(t, f, "backend-b", f.row)
			f = f.reopen(t)
			requireRetiredSource(t, f.store, false)
			require.False(t, f.store.lifecycleCache[lease].usable())
		})
	}
}

func TestIdleRetiredTypedRestoreAndForeignOwner(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newReaffirmationFixture(t, true, operation.KindRestore)
	retired, err := f.store.retireLifecycle(lease, lifecycleIDFromOperation(t, f.initiation.ID()))
	require.NoError(t, err)
	require.True(t, retired.RetiredNow())
	f = f.reopen(t)
	requireRetiredSource(t, f.store, true)
	projectRetiredRow(t, f, "backend-b", f.row)
	f = f.reopen(t)
	p := f.store.Lookup(lease)
	require.Equal(t, []string{"backend-a", "backend-b"}, p.ConflictBackends)
	require.False(t, p.untrustedPositive)
	requireRetiredSource(t, f.store, false)
	projectRetiredRow(t, f, "backend-a", f.row)
	requireRetiredSource(t, f.store, false)
}

func TestIdleRetiredReservationCannotOutliveItsAuthority(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newReaffirmationFixture(t, true)
	op := f.initiation.ID()
	f = f.reopen(t)
	held, err := f.store.reserveRestoreSource(lease)
	require.NoError(t, err)
	retired, err := f.store.retireLifecycle(lease, lifecycleIDFromOperation(t, op))
	require.NoError(t, err)
	require.True(t, retired.RetiredNow())
	f.store.mu.RLock()
	_, err = f.store.reservedSourceLocked(held)
	f.store.mu.RUnlock()
	require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
	f.store.releaseRestoreSource(held)
	requireRetiredSource(t, f.store, true)
}

func TestIdleRetiredPrincipalEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, tenant, provider string
		available              bool
	}{
		{"empty", "", "", true},
		{"whitespace", " ", " ", false},
		{"partial", "", freshTestProviderUUID, false},
		{"opposite", "tenant-test", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := idleRetiredOwner(t)
			row := f.row
			row.Tenant = tc.tenant
			row.ProviderUUID = tc.provider
			projectRetiredRow(t, f, "backend-a", row)
			f = f.reopen(t)
			requireRetiredSource(t, f.store, tc.available)
		})
	}
}

func TestIdleRetiredInventoryOwnerCanRecoverTransientHold(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, tc := range []struct {
		name                     string
		legacy, unknownPrincipal bool
		recovery                 string
	}{
		{"legacy/exact", true, false, "exact"},
		{"legacy/retention", true, false, "retention only"},
		{"unrecorded principal/exact", false, true, "exact"},
		{"unrecorded principal/retention", false, true, "retention only"},
		{"legacy unrecorded principal/exact", true, true, "exact"},
		{"legacy unrecorded principal/retention", true, true, "retention only"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := idleRetiredOwner(t)
			requireDeleteRecord(t, f.store, lease)
			require.NotContains(t, f.store.lifecycleCache, lease)
			if tc.legacy {
				f.row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
			}
			row := f.row
			if tc.unknownPrincipal {
				row.Tenant = ""
				row.ProviderUUID = ""
			}
			projectRetiredRow(t, f, "backend-a", row)
			current := f.store.lifecycleCache[lease]
			require.True(t, current.usable())
			require.Equal(t, tc.legacy, !current.id.Valid())
			require.Equal(t, tc.unknownPrincipal, !current.principal.valid())
			retired, err := f.store.retireLifecycle(lease, current.id)
			require.NoError(t, err)
			require.True(t, retired.RetiredNow())
			saved := f.store.lifecycleCache[lease]
			requireRetiredSource(t, f.store, true)
			sweep, err := f.reconciliation.BeginSweep()
			require.NoError(t, err)
			require.NoError(t, sweep.collection.RecordUntrusted("backend-a", []string{lease}))
			require.NoError(t, sweep.SealInventory())
			_, err = sweep.Project()
			require.NoError(t, err)
			sweep.End()
			f = f.reopen(t)
			requireRetiredSource(t, f.store, false)
			projectIdleOwner(t, f, "missing peer")
			requireRetiredSource(t, f.store, false)
			projectIdleOwner(t, f, "unknown generation")
			requireRetiredSource(t, f.store, false)
			projectIdleOwner(t, f, tc.recovery)
			f = f.reopen(t)
			requireRetiredSource(t, f.store, true)
			if tc.unknownPrincipal {
				// Reaffirmation narrows the existing route without
				// filling in either field of the retired principal.
				saved.localTenant = f.row.Tenant
				require.NotEmpty(t, saved.localTenant)
			}
			require.Equal(t, saved, f.store.lifecycleCache[lease])
			require.True(t, f.store.CurrentLifecycle(lease).Retired())
		})
	}
}

func TestRetiredDetachedGenerationIsConsumed(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, first := range []string{"placement", "lifecycle"} {
		t.Run(first, func(t *testing.T) {
			f := newReaffirmationFixture(t, true)
			id := lifecycleIDFromOperation(t, f.initiation.ID())
			f = f.reopen(t)
			if first == "placement" {
				requireDeleteRecord(t, f.store, lease)
			}
			retired, err := f.store.retireLifecycle(lease, id)
			require.NoError(t, err)
			require.True(t, retired.RetiredNow())
			if first == "lifecycle" {
				requireDeleteRecord(t, f.store, lease)
			}
			for i := 0; i < 2; i++ {
				require.NotContains(t, f.store.lifecycleCache, lease)
				require.Equal(t, StateAbsent, f.store.Lookup(lease).State())
				requireLifecycleVerdict(t, f.store, lease, lifecycle.ID{}, LifecycleVerdictMissing)
				if i == 0 {
					f = f.reopen(t)
				}
			}
		})
	}
}

func TestRestoreSourceLocalRetention(t *testing.T) {
	const lease = reconciliationSweepLease
	f, _ := idleRetiredOwner(t)
	requireDeleteRecord(t, f.store, lease)
	projectIdleOwner(t, f, "retention only")
	f = f.reopen(t)
	require.Equal(t, lifecycleCapability{quarantined: true, localStorage: testBackendStorageID("backend-a")},
		f.store.lifecycleCache[lease])
	requireRetiredSource(t, f.store, true)
	requireAdmissionBaseline(t, f.store, "backend-a", "backend-b")
	claim, err := beginTestRestore(t, f.store, f.store.CurrentAdmissionBaseline(), lease, "target", requireOperationID(t, "8997"))
	require.NoError(t, err)
	require.True(t, claim.Valid())
	consumed, err := f.store.abandonRestore(claim)
	require.NoError(t, err)
	require.True(t, consumed)
	require.False(t, f.store.lifecycleCache[lease].usable())
}

func TestRestoreSourceQuarantinedRetentionNeedsCurrentEvidence(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newReaffirmationFixture(t, true, operation.KindRestore).reopen(t)
	projectIdleOwner(t, f, "retention only")
	saved := f.store.lifecycleCache[lease]
	require.Equal(t, testBackendStorageID("backend-a"), saved.localStorage)
	require.True(t, saved.quarantined)
	require.False(t, saved.retired)
	require.True(t, saved.principal.valid())
	requireRetiredSource(t, f.store, true)

	// The quarantine is durable. Its local exception is a fact from this
	// projection alone, even if the placement revision never changes.
	f = f.reopen(t)
	require.Equal(t, saved, f.store.lifecycleCache[lease])
	requireRetiredSource(t, f.store, false)
	sweep := retiredSweep(t, f, "backend-a", nil, true, true)
	_, err := sweep.Project()
	require.NoError(t, err)
	sweep.End()
	requireRetiredSource(t, f.store, false)
	projectIdleOwner(t, f, "exact")
	requireRetiredSource(t, f.store, false)
	projectIdleOwner(t, f, "retention only")
	held, err := f.store.reserveRestoreSource(lease)
	require.NoError(t, err)
	defer f.store.releaseRestoreSource(held)
	op := requireOperationID(t, "8993")
	request := testBackendRequestSnapshot(t)
	wrongTenant, err := newBackendRequestSnapshot("wrong", request.ProviderUUID(), request.Items())
	require.NoError(t, err)
	attempt := func(request BackendRequestSnapshot) error {
		t.Helper()
		claim, err := f.store.beginReservedRestore(f.store.CurrentAdmissionBaseline(),
			held, "target", op, request, testCallbackPair(op))
		require.False(t, claim.Valid())
		require.Equal(t, StateAbsent, f.store.Lookup("target").State())
		return err
	}
	require.ErrorIs(t, attempt(wrongTenant), ErrRestoreSourceUnavailable)
	// A newer sweep during the target RPC withdraws this narrow route.
	sweep, err = f.reconciliation.BeginSweep()
	require.NoError(t, err)
	defer sweep.End()
	require.ErrorIs(t, attempt(request), ErrRestoreSourceUnavailable)
	require.Equal(t, saved, f.store.lifecycleCache[lease])
	require.False(t, f.store.CurrentLifecycle(lease).Authorized())
}

func TestRestoreSourceRetentionRejectsMismatchedStorage(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newReaffirmationFixture(t, true).reopen(t)
	projectIdleOwner(t, f, "retention only")
	requireRetiredSource(t, f.store, true)
	saved := f.store.lifecycleCache[lease]
	saved.localStorage = testBackendStorageID("replacement")
	data, err := encodeLifecycleCapability(saved)
	require.NoError(t, err)
	require.NoError(t, f.store.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(lifecycleCapabilityBucketName).Put([]byte(lease), data)
	}))
	f = f.reopen(t)
	projectIdleOwner(t, f, "retention only")
	require.True(t, f.store.Lookup(lease).ConflictOwnersUnknown)
	require.Equal(t, saved.withoutRestoreLineage(), f.store.lifecycleCache[lease])
	require.False(t, f.store.lifecycleCache[lease].localStorage.Valid())
	requireRetiredSource(t, f.store, false)
	require.False(t, f.store.CurrentLifecycle(lease).Authorized())
	_, err = decodeLifecycleCapability([]byte(`{"schema":1,"unusable":true,"local_restore_on":"foreign"}`))
	require.ErrorIs(t, err, backendidentity.ErrInvalidID)
}

func TestRestoreSourceRetentionClearsOnlyAnObservationHold(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newQuarantineReaffirmationFixture(t, true, operation.KindRestore).reopen(t)
	require.True(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
	requireRetiredSource(t, f.store, false)
	projectIdleOwner(t, f, "retention only")
	requireRetiredSource(t, f.store, true)
	require.False(t, f.store.CurrentLifecycle(lease).Authorized())
	f = f.reopen(t)
	requireRetiredSource(t, f.store, false)
	projectIdleOwner(t, f, "retention only")
	requireRetiredSource(t, f.store, true)
}

func TestRestoreSourceQuarantinedRetentionRefusesBrokenLineage(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, fault := range []string{"unknown cause", "retired", "tenant", "generation", "missing principal", "attempt", "backend"} {
		t.Run(fault, func(t *testing.T) {
			f := newReaffirmationFixture(t, true).reopen(t)
			c := f.store.lifecycleCache[lease]
			c.quarantined = true
			switch fault {
			case "retired":
				c.retired = true
			case "tenant":
				c.principal.tenant = "foreign"
			case "generation":
				c.id = requireLifecycleID(t, "8994")
			case "missing principal":
				c.principal = runtimePrincipal{}
			case "attempt":
				c.attemptBackend, c.attemptID = "backend-a", requireLifecycleID(t, "8995")
			case "backend":
				c.backend = "backend-b"
			}
			encoded, err := encodeLifecycleCapability(c)
			require.NoError(t, err)
			require.NoError(t, f.store.db.Update(func(tx *bolt.Tx) error {
				return tx.Bucket(lifecycleCapabilityBucketName).Put([]byte(lease), encoded)
			}))
			f = f.reopen(t)
			projectIdleOwner(t, f, "retention only")
			requireRetiredSource(t, f.store, false)
			require.False(t, f.store.CurrentLifecycle(lease).Authorized())
		})
	}
}

func TestRestoreSourceRetiredRequestMustMatch(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, missing := range []bool{false, true} {
		f, saved := idleRetiredOwner(t)
		if missing {
			// An old typed record can lack a runtime principal. It still has a
			// confirmed request, so it must never be treated as anonymous.
			saved.principal = runtimePrincipal{}
			data, err := encodeLifecycleCapability(saved)
			require.NoError(t, err)
			require.NoError(t, f.store.db.Update(func(tx *bolt.Tx) error {
				return tx.Bucket(lifecycleCapabilityBucketName).Put([]byte(lease), data)
			}))
			f = f.reopen(t)
		}
		requireAdmissionBaseline(t, f.store, "backend-a", "backend-b")
		held, err := f.store.reserveRestoreSource(lease)
		require.NoError(t, err)
		op := requireOperationID(t, "8998")
		original := testBackendRequestSnapshot(t)
		for _, who := range []runtimePrincipal{{"foreign", original.ProviderUUID()}, {original.Tenant(), "other-provider"}} {
			request, err := newBackendRequestSnapshot(who.tenant, who.providerUUID, original.Items())
			require.NoError(t, err)
			claim, err := f.store.beginReservedRestore(f.store.CurrentAdmissionBaseline(), held, "target", op, request, testCallbackPair(op))
			require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
			require.False(t, claim.Valid())
			require.Equal(t, StateAbsent, f.store.Lookup("target").State())
		}
		f.store.releaseRestoreSource(held)
		projectIdleOwner(t, f, "wrong tenant")
		requireRetiredSource(t, f.store, false)
	}
}
