package worker

import (
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
)

func TestWorkerBirthRequiresLiveOwner(t *testing.T) {
	var entered int
	err := (Exclusive{}).withBirth(migration.Peer{}, Device{}, func(birthSlot) error { entered++; return nil })
	require.ErrorIs(t, err, ErrDomain)
	require.Zero(t, entered)
	_, err = (birthSlot{}).vacantBirth()
	require.ErrorIs(t, err, ErrDomain)
	_, err = (birthSlot{}).occupiedBirth(loaderProcess{})
	require.ErrorIs(t, err, ErrDomain)
	require.False(t, (loaderProcess{}).liveLoader())
	for _, bad := range []string{"", "Pids: 10", "Pid:\t-1", "NSpid:\t10", "Pid: 10", "Pid:\t10\nPid:\t10", "Pid:\t010", "Pid:\t10\nPid:\t9"} {
		require.False(t, processNumber(bad, 10))
	}
	require.True(t, processNumber("Pid:\t10\nNSpid:\t10\t1", 10))
	require.False(t, processNumber("Pid:\t1", 1))
	for _, bad := range []string{"", "nr_descendants 1", "nr_descendants 00", "nr_dying_descendants 0", "nr_descendants 0\nnr_descendants 0"} {
		require.False(t, leafDomain(bad))
	}
	require.True(t, leafDomain("nr_descendants 0\nnr_dying_descendants 1"))
}

func liveProcessFixture(t *testing.T, group *os.File) (*exec.Cmd, loaderProcess) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "/bin/cat")
	fd := -1
	cmd.SysProcAttr = &syscall.SysProcAttr{PidFD: &fd}
	if group != nil {
		cmd.SysProcAttr.UseCgroupFD = true
		cmd.SysProcAttr.CgroupFD = int(group.Fd())
	}
	input, err := cmd.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = input.Close()
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	require.Greater(t, fd, 2)
	file := os.NewFile(uintptr(fd), "child pidfd")
	t.Cleanup(func() { _ = file.Close() })
	return cmd, loaderProcess{loaderPID: cmd.Process.Pid, loaderPIDFD: file}
}

func TestWorkerLoaderProcessIdentification(t *testing.T) {
	// The positive fixture needs clone pidfd support. Older or filtered
	// kernels must fail closed in production.
	probe, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		t.Skip("pidfds unavailable on this developer kernel")
	}
	require.NoError(t, unix.Close(probe))
	cmd, child := liveProcessFixture(t, nil)
	_, other := liveProcessFixture(t, nil)
	require.True(t, child.liveLoader())
	require.True(t, other.liveLoader())
	require.NoError(t, cmd.Process.Signal(unix.SIGSTOP))
	require.Eventually(t, func() bool { return !child.liveLoader() }, time.Second, time.Millisecond)
	require.NoError(t, cmd.Process.Signal(unix.SIGCONT))
	require.Eventually(t, child.liveLoader, time.Second, time.Millisecond)
	require.False(t, (loaderProcess{loaderPID: other.loaderPID, loaderPIDFD: child.loaderPIDFD}).liveLoader())
	require.False(t, (loaderProcess{loaderPID: child.loaderPID, loaderPIDFD: os.Stdin}).liveLoader())
	regular, err := os.CreateTemp(t.TempDir(), "ordinary")
	require.NoError(t, err)
	defer regular.Close()
	require.Greater(t, regular.Fd(), uintptr(2))
	require.False(t, (loaderProcess{loaderPID: child.loaderPID, loaderPIDFD: regular}).liveLoader())
	require.NoError(t, cmd.Process.Kill())
	require.Error(t, cmd.Wait())
	require.False(t, child.liveLoader())
	require.NoError(t, other.loaderPIDFD.Close())
	require.False(t, other.liveLoader())
}
