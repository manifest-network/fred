package placement

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

func TestAttemptInventoryRejectsTruncatedOwner(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, marker := range []string{"intact", "missing"} {
		for _, generation := range []string{"earlier", "legacy"} {
			for _, fields := range []string{"tenant only", "provider only", "blank tenant", "blank provider", "omitted", "complete"} {
				t.Run(marker+"/"+generation+"/"+fields, func(t *testing.T) {
					f := newReaffirmationFixture(t, false).reopen(t)
					pending := f.store.Lookup(lease).AttemptMetadata().OperationID()
					require.True(t, pending.Valid())
					if marker == "missing" {
						f = reopenWithLifecycleRow(t, f, nil)
					}
					row := f.row
					row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
					if generation == "earlier" {
						row.LifecycleGeneration = &backend.LifecycleGenerationObservation{
							Kind: backend.LifecycleGenerationTyped,
							ID:   requireLifecycleID(t, "8611").String(),
						}
					}
					switch fields {
					case "tenant only":
						row.ProviderUUID = ""
					case "provider only":
						row.Tenant = ""
					case "blank tenant":
						row.Tenant = " "
					case "blank provider":
						row.ProviderUUID = " "
					case "omitted":
						row.Tenant, row.ProviderUUID = "", ""
					}
					projectRetiredRow(t, f, "backend-a", row)
					f = f.reopen(t)
					p := f.store.Lookup(lease)
					require.Equal(t, "backend-a", p.Attempt)
					if fields == "complete" || fields == "omitted" {
						require.Equal(t, StateConfirmed, p.State())
						require.Equal(t, "backend-a", p.Backend)
						require.Equal(t, pending, p.AttemptMetadata().OperationID())
						return
					}
					require.Equal(t, StateUnusable, p.State())
					require.True(t, p.CanResolveUntrustedPositive("backend-a"))
					require.Empty(t, p.Backend)
					require.False(t, f.store.CurrentLifecycle(lease).Authorized())
					requireRetiredSource(t, f.store, false)
					if marker == "intact" {
						projectRetiredRow(t, f, "backend-a", f.row)
						require.Empty(t, f.store.Lookup(lease).Attempt)
						require.Equal(t, lifecycleIDFromOperation(t, pending), f.store.CurrentLifecycle(lease).ID())
					}
				})
			}
		}
	}
}

func TestAttemptInventoryDamagedMarker(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"unusable observation", "detached owner", "detached owner with partial principal"} {
		t.Run(scenario, func(t *testing.T) {
			f := newReaffirmationFixture(t, false)
			row := f.row
			if scenario == "unusable observation" {
				f = reopenWithLifecycleRow(t, f, nil)
				row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationUnusable}
			} else {
				data, err := encodeLifecycleCapability(lifecycleCapability{
					backend: "backend-b",
					id:      requireLifecycleID(t, "8612"),
				})
				require.NoError(t, err)
				f = reopenWithLifecycleRow(t, f, data)
				if scenario == "detached owner with partial principal" {
					row.Tenant = ""
				}
			}
			projectRetiredRow(t, f, "backend-a", row)
			f = f.reopen(t)
			p := f.store.Lookup(lease)
			require.Equal(t, StateUnusable, p.State())
			require.Empty(t, p.Backend)
			require.Equal(t, "backend-a", p.Attempt)
			if scenario == "unusable observation" {
				require.True(t, p.CanResolveUntrustedPositive("backend-a"))
			} else {
				require.Equal(t, []string{"backend-a", "backend-b"}, p.ConflictBackends)
				require.False(t, p.CanResolveUntrustedPositive("backend-a"))
			}
			requireRetiredSource(t, f.store, false)
		})
	}
}

// A refused attempt must not expose bytes belonging to an unverified incumbent.
func TestAttemptInventoryPartialOwnerCannotSurviveRefusal(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newReaffirmationFixture(t, false).reopen(t)
	id := f.store.Lookup(lease).AttemptMetadata().OperationID()
	row := f.row
	row.Tenant = ""
	row.LifecycleGeneration = &backend.LifecycleGenerationObservation{
		Kind: backend.LifecycleGenerationTyped,
		ID:   requireLifecycleID(t, "8613").String(),
	}
	projectRetiredRow(t, f, "backend-a", row)
	_, err := refuseOperationForTest(f.store, lease, "backend-a", id)
	require.NoError(t, err)
	f = f.reopen(t)
	requireRetiredSource(t, f.store, false)
	require.False(t, f.store.CurrentLifecycle(lease).Authorized())
}
