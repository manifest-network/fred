//go:build integration

package chain

import (
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/test/e2e"
)

// The tests in this file restore data from a lease that ended without ever
// becoming active. A workload can be running, and have written to its volume,
// while its lease is still pending: the provider acknowledges a lease only
// once the workload is healthy. If the lease ends first, because the tenant
// withdrew it or the chain expired it, the backend keeps the volume as it
// does for a closed lease, and the tenant must be able to restore it
// (ENG-2130). The other tests of this suite restore from closed leases.
//
// The two endings reach the provider differently. The chain announces an
// expiry, and the provider has the backend remove the workload at once. It
// announces nothing the provider listens to for a withdrawal, so the workload
// runs on until it turns healthy with no lease to serve.
//
// Each test also interrupts the restore: providerd's request to the backend
// is lost on the way, and providerd is killed. The restarted providerd finds
// a restore it recorded and cannot know the fate of, and reads the source
// lease again before it sends the restore a second time. So the tests cover
// both places where a source that was never active used to be turned away:
// when the restore is asked for, and when it is taken up again.
//
// It has to be the request that is lost. Once the backend reports the lease
// being restored, providerd has nothing to take up: it waits for the backend
// to finish. And it has to be every request until providerd is dead: a
// running providerd sends a restore it got no answer to again on its next
// pass, a few seconds later, which would leave nothing for the restarted one.

// retainUnacknowledged runs a gated workload with a volume, writes to the
// volume, and lets end finish the lease on the chain while it is still
// pending and its workload held. end returns once the provider is about to
// have the backend remove the workload, which retains its data.
func retainUnacknowledged(
	t *testing.T, p *Provider, tenant *Tenant, end func(leaseUUID string, held container.InspectResponse),
) restoreSource {
	t.Helper()
	backend := p.Backends[0]
	source := restoreSource{manifest: map[string]any{"image": e2e.RedisImage, "command": []string{"sleep", "3600"}}}
	var held container.InspectResponse
	source.leaseUUID, held = holdCreate(t, p, tenant, p.SKUs.Stateful, source.manifest)
	backend.Exec(t, held.ID, "sh", "-c", "echo kept > /data/sentinel")
	source.inode, source.project = inode(t, dataDir(t, held)), e2e.ProjectID(t, dataDir(t, held))
	require.NotZero(t, source.project, "a volume belongs to a project")

	end(source.leaseUUID, held)
	requireStatus(t, backend, source.leaseUUID, "retained")
	return source
}

// requireRestoredAcrossAnInterruption restores the source into a new lease,
// loses every restore providerd sends the backend, and kills providerd. The
// restarted providerd must send the restore again, and the new lease must
// become active on the source's data in one container, started once.
func requireRestoredAcrossAnInterruption(t *testing.T, p *Provider, tenant *Tenant, source restoreSource) {
	t.Helper()
	backend, link := p.Backends[0], p.Links[0]
	lost := link.LoseRequests("restore")
	asked := time.Now()
	target := tenant.RestoreUnanswered(t, p.SKUs.Stateful, source.leaseUUID, source.manifest, lost)
	_, err := backend.Client.Get(t.Context(), target)
	require.ErrorIs(t, err, e2e.ErrNotFound, "the backend must not have received the restore")
	requireStatus(t, backend, source.leaseUUID, "retained")
	require.Equal(t, LeasePending, p.Chain.Lease(t, target).State)

	p.Kill()
	lost.Deliver()
	p.Start()
	held := requireHeld(t, backend, target, "restarting")
	require.Equal(t, LeasePending, p.Chain.Lease(t, target).State, "a lease whose workload is not healthy is not acknowledged")
	openGate(t, backend, held)
	requireRestored(t, backend, source, requireSettled(t, p, backend, target, held))
	require.Equal(t, []string{held.ID}, backend.Started(t, target, asked), "the restore must have started one container, once")
}

// TestRestore_FromALeaseTheTenantWithdrew restores the data of a lease its
// tenant cancelled before the provider acknowledged it. The chain records
// such a lease as rejected. The provider is not told: the workload stays held,
// turns healthy with no lease to serve, and only then is removed.
func TestRestore_FromALeaseTheTenantWithdrew(t *testing.T) {
	options := heldSettings(nil)
	options.Links = true
	p := StartProviderWith(t, 1, options)
	tenant := p.NewTenant(t)

	source := retainUnacknowledged(t, p, tenant, func(leaseUUID string, held container.InspectResponse) {
		tenant.Cancel(t, leaseUUID)
		require.Equal(t, LeaseRejected, p.Chain.Lease(t, leaseUUID).State)
		requireStillHeld(t, p.Backends[0], leaseUUID, held)
		openGate(t, p.Backends[0], held)
	})
	requireRestoredAcrossAnInterruption(t, p, tenant, source)
}

// TestRestore_FromALeaseThatExpired restores the data of a lease the chain
// expired because the provider did not acknowledge it in time.
//
// The gate of the expired lease's workload is never opened, so the workload
// never turns healthy, and the backend would wait ten minutes for it. Only the
// chain's lease_expired event has the provider remove it within the test's
// patience: the chain emits that event from its EndBlocker, outside any
// transaction, and a provider subscribed to transaction events never received
// it (ENG-450). The backend records a workload removed before it was healthy
// as a failed start, which is all it knows of the lease once the data has
// been restored.
func TestRestore_FromALeaseThatExpired(t *testing.T) {
	options := heldSettings(nil)
	options.Links = true
	// The chain's minimum. The restored lease is pending while its workload
	// is held, and must be acknowledged within the same minute.
	options.PendingTimeout = time.Minute
	p := StartProviderWith(t, 1, options)
	tenant := p.NewTenant(t)

	source := retainUnacknowledged(t, p, tenant, func(leaseUUID string, _ container.InspectResponse) {
		eventually(t, "the chain expires lease "+leaseUUID, func() bool {
			onChain := p.Chain.Lease(t, leaseUUID)
			if onChain.State == LeaseExpired {
				return true
			}
			require.Equal(t, LeasePending, onChain.State, "the lease left pending without expiring: %+v", onChain)
			return false
		})
	})
	source.startFailed = true
	requireRestoredAcrossAnInterruption(t, p, tenant, source)
}
