//go:build integration

package worker

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// Exercise a same-filesystem bind mount at a non-directory leaf. Nothing
// about the device number, file type or hard-link count reveals this mount.
func TestIntegration_InventoryRefusesFileMount(t *testing.T) {
	const child = "FRED_TEST_INVENTORY_MOUNT"
	if os.Getenv(child) != "1" {
		binary, err := os.Executable()
		require.NoError(t, err)
		cmd := exec.CommandContext(t.Context(), binary, "-test.run=^TestIntegration_InventoryRefusesFileMount$", "-test.v")
		before, err := os.Open("/proc/self/ns/mnt")
		require.NoError(t, err)
		defer before.Close()
		cmd.ExtraFiles = []*os.File{before}
		cmd.Env = append(os.Environ(), child+"=1")
		cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWNS}
		if os.Geteuid() != 0 {
			cmd.SysProcAttr.Cloneflags |= unix.CLONE_NEWUSER
			cmd.SysProcAttr.UidMappings = []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}}
			cmd.SysProcAttr.GidMappings = []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}}
		}
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
		require.Contains(t, string(output), "--- PASS: TestIntegration_InventoryRefusesFileMount ")
		return
	}

	// Never change propagation outside the new mount namespace.
	var parent, here unix.Stat_t
	var fs unix.Statfs_t
	require.NoError(t, unix.Fstatfs(3, &fs))
	require.EqualValues(t, unix.NSFS_MAGIC, fs.Type)
	require.NoError(t, unix.Fstat(3, &parent))
	require.NoError(t, unix.Stat("/proc/self/ns/mnt", &here))
	require.NotEqual(t, parent.Ino, here.Ino)
	require.NoError(t, unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""))
	dir := treeFixture(t)
	a := observeAnchor(t, dir)
	_, err := a.inventory(t.Context(), stoppedTree)
	require.NoError(t, err)
	other := openFixture(t, 41)
	dst := filepath.Join(dir, "var/db/x")
	require.NoError(t, unix.Mount(other.Name(), dst, "", unix.MS_BIND, ""))
	defer func() { require.NoError(t, unix.Unmount(dst, 0)) }()
	var covered unix.Stat_t
	require.NoError(t, unix.Lstat(dst, &covered))
	require.Equal(t, a.root.Dev, covered.Dev)
	require.Equal(t, fileStat(t, other).Ino, covered.Ino)
	for _, side := range []treeSide{stoppedTree, stagedTree} {
		got, err := a.inventory(t.Context(), side)
		require.ErrorIs(t, err, errTree)
		require.Zero(t, got)
	}
}
