//go:build integration && amd64

package worker

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"unsafe"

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

// Simulate explicit policy denials and an older kernel that does not
// recognize the flag. Only EINVAL may use the legacy call.
// The host's memfd policy and the loader's own filter stay unchanged.
func TestIntegration_WorkerLoaderPolicyDenial(t *testing.T) {
	for _, denied := range []unix.Errno{unix.EACCES, unix.EPERM, unix.EINVAL} {
		t.Run(denied.Error(), func(t *testing.T) {
			// The runtime discards the locked OS thread on goroutine exit.
			// Never return a thread with this filter to the scheduler.
			runtime.LockOSThread()
			require.NoError(t, unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0))
			const flagsOffset = 16 + 8 // seccomp_data.args[1], low word on amd64
			program := [...]unix.SockFilter{
				{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: 4}, // seccomp_data.arch
				{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, K: unix.AUDIT_ARCH_X86_64, Jf: 5},
				{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: 0},
				{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, K: unix.SYS_MEMFD_CREATE, Jf: 3},
				{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: flagsOffset},
				{Code: unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K, K: unix.MFD_EXEC, Jf: 1},
				{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_ERRNO | uint32(denied)},
				{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_ALLOW},
			}
			filter := unix.SockFprog{Len: uint16(len(program)), Filter: &program[0]}
			_, _, errno := unix.RawSyscall(unix.SYS_SECCOMP, unix.SECCOMP_SET_MODE_FILTER, 0,
				uintptr(unsafe.Pointer(&filter))) // #nosec G103 -- kernel copies this fixed test filter synchronously
			runtime.KeepAlive(program)
			require.Zero(t, errno)
			const flags = unix.MFD_CLOEXEC | unix.MFD_ALLOW_SEALING
			control, err := unix.MemfdCreate("control", flags)
			require.NoError(t, err)
			require.NoError(t, unix.Close(control))
			fd, err := unix.MemfdCreate("control", flags|unix.MFD_EXEC)
			require.Equal(t, -1, fd)
			require.ErrorIs(t, err, denied)
			file, seals, err := loaderMemory()
			if file != nil {
				defer file.Close()
			}
			if denied == unix.EINVAL {
				require.NoError(t, err)
				require.NotNil(t, file)
				require.Equal(t, unix.F_SEAL_SEAL, seals)
				return
			}
			require.ErrorIs(t, err, errIsolation)
			require.Nil(t, file)
			require.Zero(t, seals)
		})
	}
}
