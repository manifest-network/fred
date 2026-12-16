//go:build integration

package testutil

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

const groupRoot = "/sys/fs/cgroup"

// PrivateWorkerGroup creates a temporary group with no processes.
func PrivateWorkerGroup(t *testing.T) string {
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

type workerDevice struct{ Major, Minor uint32 }

func (d workerDevice) name() string { return fmt.Sprintf("%d:%d", d.Major, d.Minor) }

// tmpfs and overlayfs use a synthetic device number. Prefer a real
// whole disk on such builders. The test sets a ceiling on an empty
// cgroup and never opens, reads or writes any block device.
func workerTestDevice(t *testing.T, dev workerDevice) workerDevice {
	t.Helper()
	sysfs, err := os.OpenRoot("/sys")
	require.NoError(t, err)
	defer func() { require.NoError(t, sysfs.Close()) }()
	var path string
	if dev.Major == 0 {
		disks, err := os.ReadDir("/sys/block")
		require.NoError(t, err)
		for _, disk := range disks {
			p := filepath.Join("block", disk.Name())
			size, err := sysfs.ReadFile(filepath.Join(p, "size"))
			if err != nil {
				continue
			}
			sectors, err := strconv.ParseUint(strings.TrimSpace(string(size)), 10, 64)
			if err == nil && sectors != 0 {
				path = p
				if _, err := sysfs.Stat(filepath.Join(p, "device")); err == nil {
					break
				}
			}
		}
		require.NotEmpty(t, path, "a whole disk is needed for io.max")
	} else {
		resolved, err := filepath.EvalSymlinks(filepath.Join(sysfs.Name(), "dev", "block", dev.name()))
		require.NoError(t, err)
		path, err = filepath.Rel("/sys", resolved)
		require.NoError(t, err)
		if _, err := sysfs.Stat(filepath.Join(path, "partition")); err == nil {
			path = filepath.Dir(path)
		} else {
			require.ErrorIs(t, err, os.ErrNotExist)
		}
	}
	data, err := sysfs.ReadFile(filepath.Join(path, "dev"))
	require.NoError(t, err)
	var result workerDevice
	_, err = fmt.Sscanf(string(data), "%d:%d", &result.Major, &result.Minor)
	require.NoError(t, err)
	require.NotZero(t, result.Major)
	return result
}

// WorkerGroup holds a temporary worker domain with fixed test limits.
type WorkerGroup struct {
	Name         string
	Major, Minor uint32
	Restore      func()
	ChangePIDs   func(string)
}

// ConfigureWorkerGroup creates a bounded, empty domain. Only write cgroup controls in
// this test's fresh private directory. Never change an ancestor, move
// a task or touch the backing device. The privileged CI runner must
// support every required controller.
func ConfigureWorkerGroup(t *testing.T) WorkerGroup {
	t.Helper()
	root := PrivateWorkerGroup(t)
	if os.Geteuid() != 0 {
		if _, err := os.Stat(filepath.Join(root, "io.max")); os.IsNotExist(err) {
			t.Skip("local user needs a delegation with the io controller")
		}
	}
	name, err := filepath.Rel(groupRoot, root)
	require.NoError(t, err)
	// io.max requires a whole block device. Resolve the filesystem
	// carrying the temporary test files, including a partitioned runner.
	var st unix.Stat_t
	require.NoError(t, unix.Stat(t.TempDir(), &st))
	dev := workerDevice{Major: unix.Major(st.Dev), Minor: unix.Minor(st.Dev)}
	disk := workerTestDevice(t, dev)
	_ = workerTestDevice(t, workerDevice{}) // exercise the synthetic-device path too
	cgroups, err := os.OpenRoot(groupRoot)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cgroups.Close()) })
	set := func(control, setting string) {
		t.Helper()
		f, err := cgroups.OpenFile(filepath.Join(name, control), os.O_WRONLY, 0)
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
		set("io.max", disk.name()+" rbps=500 wbps=400 riops=300 wiops=200")
	}
	configure()

	return WorkerGroup{Name: name, Major: disk.Major, Minor: disk.Minor, Restore: configure,
		ChangePIDs: func(n string) { set("pids.max", n) }}
}
