//go:build integration && amd64

package testutil

import (
	"crypto/sha256"
	"debug/elf"
	"encoding/binary"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// RsyncTestRole is encoded as a big-endian uint64 in the test runtime digest.
type RsyncTestRole uint8

const (
	RsyncTestSender RsyncTestRole = iota + 1
	RsyncTestReceiver
)

// RsyncTestImage copies the trusted test runner's rsync and only its ELF dependencies.
// Resolve no executable, library or path from the volume. Production
// provisioning must independently qualify an immutable runtime.
func RsyncTestImage(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	image, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, image.Close()) }()
	copyFile := func(source, target string) {
		t.Helper()
		require.True(t, filepath.IsLocal(target))
		require.True(t, filepath.IsAbs(source))
		body, err := os.ReadFile(source) // #nosec G304 -- only test binaries and fixed system library roots
		require.NoError(t, err)
		require.NoError(t, image.WriteFile(filepath.Base(target), body, 0555))
	}
	path, err := exec.LookPath("rsync")
	require.NoError(t, err)
	copyFile(path, "rsync")
	bridge := BuildRsyncBridge(t)
	copyFile(bridge, "bridge")
	const loader = "lib64/ld-linux-x86-64.so.2"
	copyFile("/"+loader, loader)
	pending := []string{path, bridge, "/" + loader}
	included := map[string]bool{filepath.Base(loader): true}
	for len(pending) > 0 {
		sourceFile := pending[0]
		file, err := elf.Open(sourceFile)
		require.NoError(t, err)
		pending = pending[1:]
		// Qualify only the fixture's fixed system library layout. Reject
		// custom interpreter and library search paths instead of silently
		// substituting different libraries in the confined tree.
		for _, p := range file.Progs {
			// libc can itself be executable, but we only load it as a DSO.
			if (sourceFile == path || sourceFile == bridge) && p.Type == elf.PT_INTERP {
				interp, err := io.ReadAll(io.LimitReader(p.Open(), 256))
				require.NoError(t, err)
				require.Equal(t, "/"+loader+"\x00", string(interp))
			}
		}
		for _, tag := range []elf.DynTag{elf.DT_RPATH, elf.DT_RUNPATH} {
			paths, err := file.DynString(tag)
			require.NoError(t, err)
			require.Empty(t, paths)
		}
		libs, err := file.ImportedLibraries()
		require.NoError(t, err)
		require.NoError(t, file.Close())
		for _, lib := range libs {
			if included[lib] {
				continue
			}
			require.True(t, filepath.IsLocal(lib))
			require.Equal(t, filepath.Base(lib), lib)
			for _, prefix := range []string{"usr/lib/x86_64-linux-gnu", "lib/x86_64-linux-gnu", "usr/lib", "lib", "lib64"} {
				target := filepath.Join(prefix, lib)
				source := "/" + target
				if info, err := os.Stat(source); err == nil && info.Mode().IsRegular() {
					copyFile(source, target)
					included[lib] = true
					pending = append(pending, source)
					break
				}
			}
			require.True(t, included[lib], "missing test dependency %q", lib)
		}
	}
	return dir
}

// RsyncRuntimeDigest qualifies the fixture independently of the
// child's copier. This is never a production trust-on-first-use path.
func RsyncRuntimeDigest(t *testing.T, image string, role RsyncTestRole, suffix string) [sha256.Size]byte {
	t.Helper()
	require.True(t, role == RsyncTestSender || role == RsyncTestReceiver)
	var host unix.Utsname
	require.NoError(t, unix.Uname(&host))
	h := sha256.New()
	_, _ = h.Write([]byte("fred/rsync-runtime/v1\x00"))
	number := func(n int) { _, _ = h.Write(binary.BigEndian.AppendUint64(nil, uint64(n))) }
	field := func(p []byte) { number(len(p)); _, _ = h.Write(p) }
	field([]byte("amd64"))
	field([]byte(unix.ByteSliceToString(host.Release[:]) + suffix))
	number(int(role))
	root, err := os.OpenRoot(image)
	require.NoError(t, err)
	defer func() { require.NoError(t, root.Close()) }()
	list, err := fs.ReadDir(root.FS(), ".")
	require.NoError(t, err)
	number(len(list))
	for _, entry := range list {
		field([]byte(entry.Name()))
		data, err := root.ReadFile(entry.Name())
		require.NoError(t, err)
		field(data)
	}
	return [sha256.Size]byte(h.Sum(nil))
}

// NewRsyncTestRelease installs the trusted test binaries for this test
// only. The caller qualifies the image separately for each role.
func NewRsyncTestRelease(t *testing.T) (*os.File, [sha256.Size]byte) {
	t.Helper()
	dir := t.TempDir()
	release, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, release.Close()) }()
	data, err := os.ReadFile(BuildRsyncLoader(t))
	require.NoError(t, err)
	require.NoError(t, release.WriteFile("loader", data, 0555))
	require.NoError(t, os.Rename(RsyncTestImage(t), filepath.Join(dir, "runtime")))
	root, err := release.Open(".")
	require.NoError(t, err)
	t.Cleanup(func() {
		// A refusal test can deliberately close the borrowed directory.
		if err := root.Close(); err != nil {
			require.ErrorIs(t, err, os.ErrClosed)
		}
	})
	return root, sha256.Sum256(data)
}

// Keep the kernel limits and the matching worker policy together.
const (
	RsyncTestMilliCPU       = 1000
	RsyncTestMemoryBytes    = 256 << 20
	RsyncTestTasks          = 48
	RsyncTestBytesPerSecond = 16 << 20
	RsyncTestIOPS           = 1024
)

// NewRsyncTestGroup limits an empty, private group on the specified
// XFS loop device. Return its name relative to the cgroup root.
func NewRsyncTestGroup(t *testing.T, device uint64) string {
	t.Helper()
	dir := PrivateWorkerGroup(t)
	dev := workerDevice{Major: unix.Major(device), Minor: unix.Minor(device)}
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, root.Close()) }()
	const period = 100000
	for control, limit := range map[string]string{
		"cpu.max":         fmt.Sprintf("%d %d", RsyncTestMilliCPU*period/1000, period),
		"memory.max":      fmt.Sprint(RsyncTestMemoryBytes),
		"memory.swap.max": "0",
		"pids.max":        fmt.Sprint(RsyncTestTasks),
		"io.max": fmt.Sprintf("%s rbps=%d wbps=%d riops=%d wiops=%d", dev.name(),
			RsyncTestBytesPerSecond, RsyncTestBytesPerSecond, RsyncTestIOPS, RsyncTestIOPS),
	} {
		f, err := root.OpenFile(control, os.O_WRONLY, 0)
		require.NoError(t, err)
		_, err = f.WriteString(limit + "\n")
		require.NoError(t, f.Close())
		require.NoError(t, err)
	}
	name, err := filepath.Rel(groupRoot, dir)
	require.NoError(t, err)
	require.True(t, name != "." && filepath.IsLocal(name))
	return name
}
