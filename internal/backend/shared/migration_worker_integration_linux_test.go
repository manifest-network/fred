//go:build integration

package shared

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

// Borrow a freshly opened domain for every operation, including after
// reopening the owner. No test hooks in claim or drain, no live tenant.
func liveWorkerPolicy(t *testing.T) worker.Policy {
	t.Helper()
	group := testutil.ConfigureWorkerGroup(t)
	return worker.Policy{Group: group.Name, Device: worker.Device{Major: group.Major, Minor: group.Minor},
		MilliCPU: 250, MemoryBytes: 128 << 20, Tasks: 12,
		ReadBytesPerSecond: 500, WriteBytesPerSecond: 400, ReadIOPS: 300, WriteIOPS: 200}
}

func liveWorker(t *testing.T, local migration.Peer) func(func(workerGuard) error) error {
	t.Helper()
	return liveWorkerContext(t, t.Context(), local)
}

func liveWorkerContext(t *testing.T, ctx context.Context, local migration.Peer) func(func(workerGuard) error) error {
	t.Helper()
	policy := liveWorkerPolicy(t)
	return func(fn func(workerGuard) error) error {
		t.Helper()
		d, err := worker.Open(local, policy)
		require.NoError(t, err)
		return withinWorkerDomain(ctx, d, local, policy.Device, fn)
	}
}

func TestIntegration_WorkerClaimAndDrain(t *testing.T) {
	p := newAdmissionPair(t)
	local := p.scope.Source.Intent
	a, b := liveWorker(t, local.Source), liveWorker(t, local.Destination)
	replacement := liveWorker(t, local.Destination)
	x, y := p.paired(t)
	held := p.b.pool.destinations.total
	check := p.unchanged(t)
	require.ErrorIs(t, b(func(g workerGuard) error { _, err := g.claimExport(x); return err }), worker.ErrDomain)
	require.ErrorIs(t, a(func(g workerGuard) error { _, err := g.claimImport(y); return err }), worker.ErrDomain)
	check()
	var send exportLaunch
	var receive importLaunch
	require.NoError(t, a(func(g workerGuard) error {
		var err error
		send, err = g.claimExport(x)
		return err
	}))
	require.NoError(t, b(func(g workerGuard) error {
		var err error
		receive, err = g.claimImport(y)
		return err
	}))
	require.Equal(t, p.scope, send.transfer)
	require.Equal(t, p.scope, receive.transfer)
	_, err := send.launchGuard.checkWorker(local.Source)
	require.ErrorIs(t, err, worker.ErrDomain)
	_, err = receive.launchGuard.checkWorker(local.Destination)
	require.ErrorIs(t, err, worker.ErrDomain)
	check = p.unchanged(t)
	require.Error(t, a(func(g workerGuard) error { _, err := g.claimExport(x); return err }))
	require.Error(t, b(func(g workerGuard) error { _, err := g.claimImport(y); return err }))
	check()
	p = p.reopen(t)
	drainA := func(g workerGuard) error {
		return g.drainExport(p.a.settlement, p.pin, p.booking.Target, p.signer().drain(t, p.scope))
	}
	drainB := func(g workerGuard) error {
		return g.drainRetainedImport(p.b.store, p.reservation, p.b.drain(t, p.scope))
	}
	check = p.unchanged(t)
	require.ErrorIs(t, replacement(drainB), ErrTransferBusy)
	require.ErrorIs(t, drainA(send.launchGuard), ErrTransferBusy)
	require.ErrorIs(t, drainB(receive.launchGuard), ErrTransferBusy)
	check()
	require.NoError(t, a(drainA))
	require.NoError(t, b(drainB))
	p = p.reopen(t)
	check = p.unchanged(t)
	require.NoError(t, drainA(workerGuard{}))
	require.NoError(t, drainB(workerGuard{}))
	require.NoError(t, p.a.settlement.RetireExport(p.pin, p.booking.Target, p.signer().retire(t, p.scope)))
	require.ErrorIs(t, p.b.store.RetireRetainedImport(p.reservation, p.b.retire(t, p.scope)), ErrTransferBusy)
	_, refund := p.b.commands(t, p.booking)
	require.ErrorIs(t, p.b.store.AbortDestination(refund), ErrTransferBusy)
	require.Equal(t, held, p.b.pool.destinations.total)
	check()
}
