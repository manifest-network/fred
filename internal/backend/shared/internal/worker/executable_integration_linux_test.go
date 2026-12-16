//go:build integration && amd64

package worker

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/testutil"
)

// Only the integration fixture trusts a binary it has just built.
func pinTestExecutable(t *testing.T, path string) pinnedLoader {
	t.Helper()
	require.Equal(t, "loader", filepath.Base(path))
	dir, err := os.Open(filepath.Dir(path))
	require.NoError(t, err)
	defer dir.Close()
	body, err := os.ReadFile(path)
	require.NoError(t, err)
	release := loaderRelease{loaderSHA256: sha256.Sum256(body)}
	pinned, err := release.pinLoader(t.Context(), dir)
	require.NoError(t, err)
	return pinned
}

func TestIntegration_ConfinedRsyncLoaderRotation(t *testing.T) {
	original, err := os.ReadFile(testutil.BuildRsyncLoader(t))
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "loader")
	require.NoError(t, os.WriteFile(path, original, 0600))
	pinned := pinTestExecutable(t, path)
	defer pinned.closeLoader()
	require.NoError(t, os.WriteFile(path, []byte("changed"), 0600))
	file := pinned.executableFile
	flags, err := unix.FcntlInt(file.Fd(), unix.F_GETFL, 0)
	require.NoError(t, err)
	require.Equal(t, unix.O_RDONLY, flags&unix.O_ACCMODE)
	fdFlags, err := unix.FcntlInt(file.Fd(), unix.F_GETFD, 0)
	require.NoError(t, err)
	require.Equal(t, unix.FD_CLOEXEC, fdFlags)
	seals, err := unix.FcntlInt(file.Fd(), unix.F_GET_SEALS, 0)
	require.NoError(t, err)
	const expected = unix.F_SEAL_SEAL | unix.F_SEAL_WRITE | unix.F_SEAL_GROW | unix.F_SEAL_SHRINK
	require.Equal(t, expected, seals&expected)
	// Probe independently of loaderMemory so dropping F_SEAL_EXEC
	// there cannot silently downgrade this test on newer kernels.
	probe, err := unix.MemfdCreate("exec-seal-probe", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING|unix.MFD_EXEC)
	if err == nil {
		require.NoError(t, unix.Close(probe))
		require.NotZero(t, seals&unix.F_SEAL_EXEC)
		require.ErrorIs(t, unix.Fchmod(int(file.Fd()), 0444), unix.EPERM)
	} else {
		require.ErrorIs(t, err, unix.EINVAL)
	}
	var info unix.Stat_t
	require.NoError(t, unix.Fstat(int(file.Fd()), &info))
	require.Equal(t, uint32(unix.S_IFREG|0555), info.Mode)
	require.Zero(t, info.Nlink)
	proc, err := openProcDescriptors()
	require.NoError(t, err)
	defer unix.Close(proc)
	// Even the privileged parent cannot change these bytes through a
	// separately reopened handle.
	rw, err := unix.Openat(proc, fmt.Sprint(file.Fd()), unix.O_CLOEXEC|unix.O_RDWR, 0)
	require.NoError(t, err)
	defer unix.Close(rw)
	_, err = unix.Pwrite(rw, []byte("changed"), 0)
	require.ErrorIs(t, err, unix.EPERM)
	require.ErrorIs(t, unix.Ftruncate(rw, 0), unix.EPERM)
	require.ErrorIs(t, unix.Ftruncate(rw, info.Size+1), unix.EPERM)
	got, err := io.ReadAll(file)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(original), sha256.Sum256(got))
	copyPin := pinned
	pinned.closeLoader()
	_, err = copyPin.executableFile.Stat()
	require.ErrorIs(t, err, os.ErrClosed)
}

func TestIntegration_ConfinedRsyncLoaderRefusals(t *testing.T) {
	original, err := os.ReadFile(testutil.BuildRsyncLoader(t))
	require.NoError(t, err)
	for _, tc := range []string{"digest", "extra-link", "soft-link", "fifo", "writable", "owner", "setuid", "parent", "oversize", "dynamic", "text"} {
		t.Run(tc, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "loader")
			body := original
			switch tc {
			case "dynamic":
				rsync, err := exec.LookPath("rsync")
				require.NoError(t, err)
				body, err = os.ReadFile(rsync)
				require.NoError(t, err)
			case "text":
				body = []byte("invalid ELF")
			}
			release := loaderRelease{loaderSHA256: sha256.Sum256(body)}
			require.NoError(t, os.WriteFile(path, body, 0555))
			switch tc {
			case "digest":
				release.loaderSHA256[0] ^= 1
			case "extra-link":
				require.NoError(t, os.Link(path, filepath.Join(dir, "other")))
			case "soft-link":
				other := filepath.Join(dir, "actual")
				require.NoError(t, os.Rename(path, other))
				require.NoError(t, os.Symlink(other, path))
			case "fifo":
				require.NoError(t, os.Remove(path))
				require.NoError(t, unix.Mkfifo(path, 0600))
			case "writable":
				require.NoError(t, os.Chmod(path, 0775))
			case "owner":
				require.NoError(t, os.Chown(path, 64731, 64731))
			case "setuid":
				require.NoError(t, os.Chmod(path, os.ModeSetuid|0555))
			case "parent":
				require.NoError(t, os.Chmod(dir, 0777))
			case "oversize":
				require.NoError(t, os.Truncate(path, maxRuntimeBytes+1))
			}
			root, err := os.Open(dir)
			require.NoError(t, err)
			defer root.Close()
			pinned, err := release.pinLoader(t.Context(), root)
			defer pinned.closeLoader()
			require.ErrorIs(t, err, errIsolation)
			require.Zero(t, pinned)
		})
	}
}
