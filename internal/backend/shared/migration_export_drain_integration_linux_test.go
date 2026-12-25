//go:build integration

package shared

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

func drainTestPolicy(t *testing.T) worker.Policy {
	t.Helper()
	g := testutil.ConfigureWorkerGroup(t)
	return worker.Policy{Group: g.Name, Device: worker.Device{Major: g.Major, Minor: g.Minor}, MilliCPU: 250, MemoryBytes: 128 << 20, Tasks: 12,
		ReadBytesPerSecond: 500, WriteBytesPerSecond: 400, ReadIOPS: 300, WriteIOPS: 200}
}

// Reopen both the assignment and the actual journals. Neither the old
// Go claim nor success from the sender is needed to prove vacancy.
func TestIntegration_WorkerReconcileExport(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	p := newAdmissionPair(t)
	x, _ := p.paired(t)
	local := p.scope.Source.Intent.Source
	assigned, replacement := drainTestPolicy(t), drainTestPolicy(t)
	open := func(v worker.Policy) worker.Domain {
		t.Helper()
		group, err := worker.Open(local, v)
		require.NoError(t, err)
		return group
	}
	drain := func(v worker.Policy, scope migration.Transfer) error {
		t.Helper()
		return p.a.settlement.ReconcileExportWorker(ctx, p.pin, p.booking.Target, p.signer().drain(t, scope), open(v), v.Device)
	}
	check := p.unchanged(t)
	require.ErrorIs(t, drain(assigned, p.scope), ErrTransferConflict)
	check()
	require.NoError(t, withinWorkerDomain(ctx, open(assigned), local, assigned.Device, func(g workerGuard) error {
		_, err := g.claimExport(x)
		if err != nil {
			return err
		}
		require.ErrorIs(t, drain(assigned, p.scope), worker.ErrOccupied)
		return nil
	}))
	old := p.pin
	p = p.reopen(t)
	check = p.unchanged(t)
	cmd := p.signer().drain(t, p.scope)
	s := p.a.settlement
	require.ErrorIs(t, s.DrainExport(p.pin, p.booking.Target, cmd), ErrTransferBusy)
	require.ErrorIs(t, s.ReconcileExportWorker(ctx, old, p.booking.Target, cmd, open(assigned), assigned.Device), ErrTransferConflict)
	require.ErrorIs(t, s.ReconcileExportWorker(ctx, p.pin, p.booking.Target, cmd, open(assigned), worker.Device{}), worker.ErrDomain)
	require.ErrorIs(t, drain(replacement, p.scope), ErrTransferBusy)
	badTarget := p.booking.Target
	badTarget.PolicyRevision++
	require.ErrorIs(t, s.ReconcileExportWorker(ctx, p.pin, badTarget, cmd, open(assigned), assigned.Device), ErrTransferConflict)
	// Occupancy can outlive the original supervisor and its flock.
	withExportOccupant(t, ctx, assigned, func() {
		require.ErrorIs(t, drain(assigned, p.scope), worker.ErrOccupied)
		check()
	})
	wrong := p.scope
	wrong.DestinationFence++
	require.ErrorIs(t, drain(assigned, wrong), ErrTransferConflict)
	next := p.scope
	next.Epoch++
	require.ErrorIs(t, drain(assigned, next), ErrTransferConflict)
	_, err := s.InspectExport(p.pin, p.booking.Target, p.signer().export(t, next))
	require.ErrorIs(t, err, ErrTransferBusy)
	check()

	require.NoError(t, drain(assigned, p.scope))
	p = p.reopen(t)
	check = p.unchanged(t)
	require.ErrorIs(t, drain(replacement, p.scope), ErrTransferBusy)
	require.NoError(t, drain(assigned, p.scope))
	require.NoError(t, p.a.settlement.DrainExport(p.pin, p.booking.Target, p.signer().drain(t, p.scope)))
	got, err := p.a.settlement.InspectExport(p.pin, p.booking.Target, p.signer().export(t, next))
	require.NoError(t, err)
	require.Equal(t, next, got)
	_, err = p.a.stores.retentions.PinnedSource(p.pin)
	require.NoError(t, err)
	check()
	require.NoError(t, p.a.settlement.RetireExport(p.pin, p.booking.Target, p.signer().retire(t, next)))
	check = p.unchanged(t)
	require.ErrorIs(t, drain(assigned, p.scope), ErrTransferConflict)
	check()

	// Revoking an unspent admission is distinct from draining a
	// claimed sender, even when the worker is demonstrably idle.
	p = newAdmissionPair(t)
	p.paired(t)
	local = p.scope.Source.Intent.Source
	require.NoError(t, p.a.settlement.DrainExport(p.pin, p.booking.Target, p.signer().drain(t, p.scope)))
	check = p.unchanged(t)
	require.ErrorIs(t, drain(assigned, p.scope), ErrTransferConflict)
	check()
}

func withExportOccupant(t *testing.T, ctx context.Context, policy worker.Policy, check func()) {
	t.Helper()
	dir, err := os.Open(filepath.Join("/sys/fs/cgroup", policy.Group))
	require.NoError(t, err)
	defer func() { _ = dir.Close() }()
	cmd := exec.CommandContext(ctx, "/bin/cat")
	cmd.SysProcAttr = &syscall.SysProcAttr{UseCgroupFD: true, CgroupFD: int(dir.Fd())}
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	defer func() {
		_ = in.Close()
		require.NoError(t, cmd.Wait())
		require.Eventually(t, func() bool {
			data, err := os.ReadFile(filepath.Join(dir.Name(), "cgroup.events"))
			return err == nil && strings.Contains("\n"+string(data), "\npopulated 0\n")
		}, 3*time.Second, time.Millisecond)
	}()
	check()
}

// The idle guard checks its context under the source lock when it
// re-reads the kernel group. Advance the synthetic clock there or at
// the first lifetime check after unlocking. No journal hooks.
type exportDrainWindow struct {
	context.Context
	store          *RetentionStore
	after          bool
	entered, fired atomic.Bool
	expire         func()
}

func (w *exportDrainWindow) Err() error {
	if !w.fired.Load() {
		locked := !w.store.sourceCommands.TryLock()
		if locked {
			w.entered.Store(true)
		} else {
			w.store.sourceCommands.Unlock()
		}
		if w.entered.Load() && locked != w.after && w.fired.CompareAndSwap(false, true) {
			w.expire()
		}
	}
	return w.Context.Err()
}

func TestIntegration_WorkerExportDrainExpiry(t *testing.T) {
	assigned := drainTestPolicy(t)
	for _, tc := range []struct {
		name          string
		after, caller bool
	}{
		{"writer-grant", false, false}, {"reply-grant", true, false},
		{"writer-caller", false, true}, {"reply-caller", true, true},
	} {
		for _, replay := range []bool{false, true} {
			name := tc.name
			if replay {
				name += "-replay"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					p := newAdmissionPair(t)
					x, _ := p.paired(t)
					local := p.scope.Source.Intent.Source
					group, err := worker.Open(local, assigned)
					require.NoError(t, err)
					ctx, stop := context.WithTimeout(t.Context(), time.Minute)
					defer stop()
					require.NoError(t, withinWorkerDomain(ctx, group, local, assigned.Device, func(g workerGuard) error {
						_, err := g.claimExport(x)
						return err
					}))
					s := p.a.settlement
					r, body := p.signer().signed(t, p.scope, migration.DrainExportPath)
					stamp := time.Now().Add(-4*time.Minute - 50*time.Second)
					r.Header.Set(hmacauth.SignatureHeader, hmacauth.SignWithTime(migrationSecret, r.Method, r.URL.RequestURI(), body, stamp))
					cmd, err := p.a.verifier.VerifyDrainExport(r, body)
					require.NoError(t, err)
					if replay {
						require.NoError(t, s.ReconcileExportWorker(ctx, p.pin, p.booking.Target, cmd, group, assigned.Device))
					}
					caller, cancel := context.WithCancel(ctx)
					defer cancel()
					clock := &exportDrainWindow{Context: caller, store: p.a.stores.retentions, after: tc.after, expire: func() { time.Sleep(11 * time.Second) }}
					if tc.caller {
						clock.expire = cancel
					}
					before := p.unchanged(t)
					err = s.ReconcileExportWorker(clock, p.pin, p.booking.Target, cmd, group, assigned.Device)
					require.True(t, clock.entered.Load())
					require.True(t, clock.fired.Load())
					require.NoError(t, ctx.Err())
					require.Error(t, err)
					if tc.caller {
						require.ErrorIs(t, err, context.Canceled)
					} else {
						require.NoError(t, caller.Err())
						_, err = s.retentions.migrationAuthority.DrainExport(cmd)
						require.Error(t, err)
					}
					fresh := p.signer().drain(t, p.scope)
					err = s.DrainExport(p.pin, p.booking.Target, fresh)
					if replay {
						before()
					}
					if tc.after || replay {
						require.NoError(t, err, "the exact drain already committed")
					} else {
						require.ErrorIs(t, err, ErrTransferBusy)
						before()
					}
					require.NoError(t, s.ReconcileExportWorker(ctx, p.pin, p.booking.Target, fresh, group, assigned.Device))
				})
			})
		}
	}
}
