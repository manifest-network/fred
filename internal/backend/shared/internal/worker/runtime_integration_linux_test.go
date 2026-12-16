//go:build integration && amd64

package worker

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// No volume, loan socket or transfer credentials enter these loaders.
func TestIntegration_ConfinedRsyncQualification(t *testing.T) {
	if os.Getuid() != 0 {
		t.Skip("creating the test loader requires root")
	}
	for _, scenario := range []string{
		"rotation", "changed", "library", "role", "release", "missing", "unknown", "symlink", "alias",
		"fifo", "owner", "writable", "directory", "setuid", "size", "count", "bootstrap",
	} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			for _, name := range []string{"rsync", "bridge", "ld-linux-x86-64.so.2", "libc.so.6"} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(name), 0600))
			}
			path := filepath.Join(dir, "rsync")
			id := testRuntimeDigest(t, dir, stoppedTree, "")
			switch scenario {
			case "changed":
				require.NoError(t, os.WriteFile(path, []byte("other"), 0600))
			case "library":
				require.NoError(t, os.WriteFile(filepath.Join(dir, "libc.so.6"), []byte("different"), 0600))
			case "role":
				id = testRuntimeDigest(t, dir, stagedTree, "")
			case "release":
				id = testRuntimeDigest(t, dir, stoppedTree, "-other")
			case "missing":
				require.NoError(t, os.Remove(filepath.Join(dir, "bridge")))
				id = testRuntimeDigest(t, dir, stoppedTree, "")
			case "unknown":
				require.NoError(t, os.WriteFile(filepath.Join(dir, "ld.so.preload"), []byte("wrong"), 0600))
				id = testRuntimeDigest(t, dir, stoppedTree, "")
			case "symlink":
				other := filepath.Join(t.TempDir(), "original")
				require.NoError(t, os.Rename(path, other))
				require.NoError(t, os.Symlink(other, path))
			case "alias":
				require.NoError(t, os.Link(path, filepath.Join(t.TempDir(), "outside")))
			case "fifo":
				require.NoError(t, os.Remove(path))
				require.NoError(t, unix.Mkfifo(path, 0600))
			case "owner":
				require.NoError(t, os.Chown(path, 64731, 64731))
			case "writable":
				require.NoError(t, os.Chmod(path, 0660))
			case "directory":
				require.NoError(t, os.Chmod(dir, 0770))
			case "setuid":
				require.NoError(t, os.Chmod(path, os.ModeSetuid|0700))
			case "size":
				require.NoError(t, os.Truncate(path, maxRuntimeBytes))
				id = testRuntimeDigest(t, dir, stoppedTree, "")
			case "count":
				for i := 4; i <= maxRuntimeFiles; i++ {
					require.NoError(t, os.WriteFile(filepath.Join(dir, "libtest.so."+strconv.Itoa(i)), []byte("test"), 0600))
				}
				id = testRuntimeDigest(t, dir, stoppedTree, "")
			}
			runQualification(t, dir, id, scenario)
		})
	}
}

func runQualification(t *testing.T, dir, id, scenario string) {
	t.Helper()
	root, err := os.Open(dir)
	require.NoError(t, err)
	defer root.Close()
	// An inherited directory offset at EOF must neither hide files nor
	// prevent a fresh loader from qualifying the exact same directory.
	_, err = root.Readdirnames(-1)
	require.NoError(t, err)
	exe, err := os.Open("/proc/self/exe")
	require.NoError(t, err)
	defer exe.Close()
	wait, signal, err := os.Pipe()
	require.NoError(t, err)
	defer wait.Close()
	defer signal.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/proc/self/fd/4", "-test.run=^TestRuntimeChild$")
	cmd.ExtraFiles = []*os.File{root, exe, signal}
	cmd.Env = []string{"FRED_RUNTIME_CASE=" + scenario, "FRED_RUNTIME_EXPECT=" + id, "GORACE=atexit_sleep_ms=0"}
	cmd.SysProcAttr = testServiceProcess()
	if scenario == "bootstrap" {
		cmd.SysProcAttr.AmbientCaps = cmd.SysProcAttr.AmbientCaps[:2]
	}
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	release, err := cmd.StdinPipe()
	require.NoError(t, err)
	defer release.Close()
	require.NoError(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	require.NoError(t, signal.Close())
	if scenario == "rotation" {
		var ready [1]byte
		_, err = io.ReadFull(wait, ready[:])
		require.NoError(t, err)
		require.Equal(t, byte(1), ready[0])
		require.NoError(t, os.WriteFile(filepath.Join(dir, "rsync"), []byte("other"), 0600))
		require.NoError(t, release.Close())
	}
	err = cmd.Wait()
	require.NoError(t, err, "%s", output.String())
	require.Contains(t, output.String(), "PASS")
}

func TestRuntimeChild(t *testing.T) {
	scenario := os.Getenv("FRED_RUNTIME_CASE")
	if scenario == "" {
		return
	}
	digest, err := hex.DecodeString(os.Getenv("FRED_RUNTIME_EXPECT"))
	require.NoError(t, err)
	require.Len(t, digest, 32)
	space, err := enterLoaderSpace()
	require.NoError(t, err)
	require.NoError(t, unix.Close(4))
	bundle := os.NewFile(3, "bundle")
	defer bundle.Close()
	target := runtimeTarget{imageRole: stoppedTree, imageDigest: [32]byte(digest)}
	// The builder owns every mode, even with a restrictive service umask.
	unix.Umask(0777)
	image, err := space.buildRuntime(bundle, target)
	replay, again := space.buildRuntime(bundle, target)
	require.ErrorIs(t, again, errIsolation)
	require.Zero(t, replay)
	require.True(t, space.loaderThread.imageSpent.Load())
	require.False(t, space.loaderThread.volumeSpent.Load())
	if scenario != "rotation" {
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, image)
		return
	}
	require.NoError(t, err)
	defer image.imageRoot.Close()
	require.True(t, image.belongsTo(space, stoppedTree))
	require.False(t, image.belongsTo(space, stagedTree))
	pin := int(image.imageRoot.Fd())
	for path, mode := range map[string]uint32{"lib64": 0755, "usr/lib": 0755, "volume": 0755, "empty-dir": 0755, "bridge": 0555, "rsync": 0555, "usr/lib/libc.so.6": 0444, "empty-file": 0444} {
		var st unix.Stat_t
		require.NoError(t, unix.Fstatat(pin, path, &st, unix.AT_SYMLINK_NOFOLLOW))
		require.Equal(t, mode, st.Mode&07777, path)
		require.Zero(t, st.Uid)
		require.Zero(t, st.Gid)
	}
	fd, err := unix.Openat(pin, "rsync", unix.O_WRONLY, 0)
	require.ErrorIs(t, err, unix.EROFS)
	require.Equal(t, -1, fd)
	_, err = unix.Write(5, []byte{1})
	require.NoError(t, err)
	_, err = os.Stdin.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	fd, err = unix.Openat(pin, "rsync", unix.O_RDONLY, 0)
	require.NoError(t, err)
	file := os.NewFile(uintptr(fd), "snapshot")
	defer file.Close()
	body, err := io.ReadAll(file)
	require.NoError(t, err)
	require.Equal(t, "rsync", string(body))
	require.NoError(t, image.imageRoot.Close())
	require.False(t, image.belongsTo(space, stoppedTree))
}
