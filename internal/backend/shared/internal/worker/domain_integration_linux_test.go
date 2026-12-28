//go:build integration

package worker

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

// Use an inert child in a fresh group. This fixture does not write
// controller settings or move existing processes.
func TestIntegration_WorkerDomainSurvivingDescendant(t *testing.T) {
	root := testutil.PrivateWorkerGroup(t)
	child := filepath.Join(root, "child")
	require.NoError(t, os.Mkdir(child, 0755))
	defer func() { require.NoError(t, os.Remove(child)) }()
	name, err := filepath.Rel(groupRoot, root)
	require.NoError(t, err)
	parent, err := openGroup(name)
	require.NoError(t, err)
	defer parent.Close()
	leaf, err := openGroup(name + "/child")
	require.NoError(t, err)
	defer leaf.Close()
	other, err := openGroup(name)
	require.NoError(t, err)
	defer other.Close()
	local := migration.Peer{Backend: "test", StorageID: uuid.NewString()}
	first, err := identify(parent, local)
	require.NoError(t, err)
	same, err := identify(other, local)
	require.NoError(t, err)
	require.Equal(t, first, same)
	different, err := identify(leaf, local)
	require.NoError(t, err)
	require.NotEqual(t, first, different)
	require.NoError(t, lockGroup(parent))
	require.ErrorIs(t, lockGroup(other), ErrOccupied)
	require.NoError(t, emptyDomain(readControl(parent, "cgroup.events")))

	// A real empty group is still insufficient without the local limits.
	policy := testPolicy()
	policy.Group = name
	_, err = Open(local, policy)
	require.ErrorIs(t, err, ErrDomain)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/cat")
	cmd.SysProcAttr = &syscall.SysProcAttr{UseCgroupFD: true, CgroupFD: int(leaf.Fd())}
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			_ = in.Close()
			_ = cmd.Wait()
		}
	}()
	// Nothing lives in the group itself. A check of only the immediate
	// cgroup.procs would incorrectly release the hold here.
	procs, err := os.ReadFile(filepath.Join(root, "cgroup.procs"))
	require.NoError(t, err)
	require.Empty(t, procs)
	require.ErrorIs(t, emptyDomain(readControl(parent, "cgroup.events")), ErrOccupied)
	require.NoError(t, parent.Close())
	require.NoError(t, lockGroup(other))
	require.ErrorIs(t, emptyDomain(readControl(other, "cgroup.events")), ErrOccupied)
	require.NoError(t, in.Close())
	require.NoError(t, cmd.Wait())
	require.Eventually(t, func() bool { return emptyDomain(readControl(other, "cgroup.events")) == nil }, time.Second, time.Millisecond)
}

func TestIntegration_WorkerConfiguredDomain(t *testing.T) {
	fixture := testutil.ConfigureWorkerGroup(t)
	root := filepath.Join(groupRoot, fixture.Name)
	local := migration.Peer{Backend: "test", StorageID: uuid.NewString()}
	p := testPolicy()
	p.Group, p.Device = fixture.Name, Device{Major: fixture.Major, Minor: fixture.Minor}
	d, err := Open(local, p)
	require.NoError(t, err)
	another, err := Open(local, p)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var escaped Idle
	var identity string
	refuse := func(Idle) error { t.Fatal("entered occupied or replaced group"); return nil }
	require.ErrorIs(t, d.WithIdle(elapsedReleaseContext{ctx}, local, p.Device, refuse), context.DeadlineExceeded)
	require.NoError(t, d.WithIdle(ctx, local, p.Device, func(idle Idle) error {
		before, err := idle.Check(local, p.Device)
		require.NoError(t, err)
		require.NotEmpty(t, before)
		identity = before
		require.ErrorIs(t, another.WithIdle(ctx, local, p.Device, refuse), ErrOccupied)
		fixture.ChangePIDs("13")
		_, err = idle.Check(local, p.Device)
		require.ErrorIs(t, err, ErrDomain)
		fixture.ChangePIDs("12")
		_, err = idle.Check(local, p.Device)
		require.NoError(t, err)
		cancel()
		_, err = idle.Check(local, p.Device)
		require.ErrorIs(t, err, context.Canceled)
		return nil
	}))
	// Revoke a previously working, uncanceled lease as well.
	require.NoError(t, another.WithIdle(t.Context(), local, p.Device, func(idle Idle) error {
		escaped = idle
		got, err := escaped.Check(local, p.Device)
		require.NoError(t, err)
		require.Equal(t, identity, got)
		return nil
	}))
	_, err = escaped.Check(local, p.Device)
	require.ErrorIs(t, err, ErrDomain)

	require.NoError(t, d.WithIdle(t.Context(), local, p.Device, func(idle Idle) error {
		// Linux disallows renaming a v2 group. Model a live, distinct
		// path while the real held directory still passes every check.
		// Keep the actual assignment immutable.
		differentPath, err := filepath.Rel(groupRoot, testutil.PrivateWorkerGroup(t))
		require.NoError(t, err)
		a := *d.assigned
		a.policy.Group = differentPath
		probe := &lease{directory: idle.idleLease.directory, owner: &a, ctx: t.Context()}
		require.NoError(t, idle.idleLease.checkLocked(local, p.Device, nil))
		require.ErrorIs(t, probe.checkLocked(local, p.Device, nil), ErrDomain)

		// cgroup v2 permits removing this empty group while an observer
		// still holds its directory FD. Recreate the same path and policy.
		require.NoError(t, os.Remove(root))
		require.NoError(t, os.Mkdir(root, 0755))
		fixture.Restore()
		_, err = idle.Check(local, p.Device)
		require.ErrorIs(t, err, ErrDomain, "a live FD is insufficient after replacement")
		return nil
	}))
	require.ErrorIs(t, d.WithIdle(t.Context(), local, p.Device, refuse), ErrDomain)
	reopened, err := Open(local, p)
	require.NoError(t, err)
	require.NoError(t, reopened.WithIdle(t.Context(), local, p.Device, func(idle Idle) error {
		got, err := idle.Check(local, p.Device)
		require.NoError(t, err)
		require.NotEqual(t, identity, got)
		require.ErrorIs(t, d.WithIdle(t.Context(), local, p.Device, refuse), ErrDomain,
			"stale assignment should fail identity before competing for the new lock")
		return nil
	}))
}
