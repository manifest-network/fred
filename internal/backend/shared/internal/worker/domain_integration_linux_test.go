//go:build integration

package worker

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
)

func privateWorkerGroup(t *testing.T) string {
	t.Helper()
	parentPath := groupRoot
	if uid := os.Geteuid(); uid != 0 {
		// Non-root developer runs may use their own systemd delegation.
		delegated := fmt.Sprintf("user.slice/user-%d.slice/user@%d.service", uid, uid)
		current, err := os.ReadFile("/proc/self/cgroup")
		require.NoError(t, err)
		if !strings.HasPrefix(string(current), "0::/"+delegated+"/") {
			t.Skip("requires cgroup delegation or the root integration runner")
		}
		parentPath = filepath.Join(groupRoot, delegated)
	}
	root, err := os.MkdirTemp(parentPath, "fred-test-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.Remove(root)) })
	return root
}

// Use an inert child in a fresh group. This fixture does not write
// controller settings or move existing processes.
func TestIntegration_WorkerDomainSurvivingDescendant(t *testing.T) {
	root := privateWorkerGroup(t)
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

// tmpfs and overlayfs use a synthetic device number. Prefer a real
// whole disk on such builders. The test sets a ceiling on an empty
// cgroup and never opens, reads or writes any block device.
func workerTestDevice(t *testing.T, dev Device) Device {
	t.Helper()
	var path string
	if dev.Major == 0 {
		disks, err := os.ReadDir("/sys/block")
		require.NoError(t, err)
		for _, disk := range disks {
			p := filepath.Join("/sys/block", disk.Name())
			size, err := os.ReadFile(filepath.Join(p, "size"))
			if err != nil {
				continue
			}
			sectors, err := strconv.ParseUint(strings.TrimSpace(string(size)), 10, 64)
			if err == nil && sectors != 0 {
				path = p
				if _, err := os.Stat(filepath.Join(p, "device")); err == nil {
					break
				}
			}
		}
		require.NotEmpty(t, path, "a whole disk is needed for io.max")
	} else {
		var err error
		path, err = filepath.EvalSymlinks(filepath.Join("/sys/dev/block", dev.name()))
		require.NoError(t, err)
		if _, err := os.Stat(filepath.Join(path, "partition")); err == nil {
			path = filepath.Dir(path)
		} else {
			require.ErrorIs(t, err, os.ErrNotExist)
		}
	}
	data, err := os.ReadFile(filepath.Join(path, "dev"))
	require.NoError(t, err)
	var result Device
	_, err = fmt.Sscanf(string(data), "%d:%d", &result.Major, &result.Minor)
	require.NoError(t, err)
	require.NotZero(t, result.Major)
	return result
}

// Exercise a fully configured domain. Only write cgroup controls in
// this test's fresh private directory. Never change an ancestor, move
// a task or touch the backing device. The privileged CI runner must
// support every required controller.
func TestIntegration_WorkerConfiguredDomain(t *testing.T) {
	root := privateWorkerGroup(t)
	if os.Geteuid() != 0 {
		if _, err := os.Stat(filepath.Join(root, "io.max")); os.IsNotExist(err) {
			t.Skip("local user needs a delegation with the io controller")
		}
	}
	name, err := filepath.Rel(groupRoot, root)
	require.NoError(t, err)
	local := migration.Peer{Backend: "test", StorageID: uuid.NewString()}
	p := testPolicy()
	p.Group = name
	// io.max requires a whole block device. Resolve the filesystem
	// carrying the temporary test files, including a partitioned runner.
	var st unix.Stat_t
	require.NoError(t, unix.Stat(t.TempDir(), &st))
	dev := Device{Major: unix.Major(st.Dev), Minor: unix.Minor(st.Dev)}
	p.Device = workerTestDevice(t, dev)
	_ = workerTestDevice(t, Device{}) // exercise the synthetic-device path too
	set := func(control, setting string) {
		t.Helper()
		f, err := os.OpenFile(filepath.Join(root, control), os.O_WRONLY, 0)
		require.NoError(t, err)
		_, writeErr := f.WriteString(setting + "\n")
		require.NoError(t, f.Close())
		require.NoError(t, writeErr)
	}
	configure := func() {
		set("cpu.max", "25000 100000")
		set("memory.max", "134217728")
		set("memory.swap.max", "0")
		set("pids.max", "12")
		set("io.max", p.Device.name()+" rbps=500 wbps=400 riops=300 wiops=200")
	}
	configure()
	d, err := Open(local, p)
	require.NoError(t, err)
	another, err := Open(local, p)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var escaped Idle
	var identity string
	refuse := func(Idle) error { t.Fatal("entered occupied or replaced group"); return nil }
	require.NoError(t, d.WithIdle(ctx, local, p.Device, func(idle Idle) error {
		before, err := idle.Check(local, p.Device)
		require.NoError(t, err)
		require.NotEmpty(t, before)
		identity = before
		require.ErrorIs(t, another.WithIdle(ctx, local, p.Device, refuse), ErrOccupied)
		set("pids.max", "13")
		_, err = idle.Check(local, p.Device)
		require.ErrorIs(t, err, ErrDomain)
		set("pids.max", "12")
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
		differentPath, err := filepath.Rel(groupRoot, privateWorkerGroup(t))
		require.NoError(t, err)
		a := *d.assigned
		a.policy.Group = differentPath
		probe := &lease{directory: idle.idleLease.directory, owner: &a, ctx: t.Context()}
		require.NoError(t, idle.idleLease.checkLocked(local, p.Device))
		require.ErrorIs(t, probe.checkLocked(local, p.Device), ErrDomain)

		// cgroup v2 permits removing this empty group while an observer
		// still holds its directory FD. Recreate the same path and policy.
		require.NoError(t, os.Remove(root))
		require.NoError(t, os.Mkdir(root, 0755))
		configure()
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
