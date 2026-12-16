//go:build integration

package worker

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// The parent receives an exact sentinel through the original pipe or
// through the new relay slot. No test output is permitted on success.
func checkSealedStreams(t *testing.T, scenario string, view reducedView) {
	t.Helper()
	const host = 6
	before, err := unix.FcntlInt(host, unix.F_GETFD, 0)
	require.NoError(t, err)
	require.Zero(t, before)
	// Keep one CLOEXEC handle for a refusal or diagnostics after a remap.
	reply, err := unix.FcntlInt(1, unix.F_DUPFD_CLOEXEC, 32)
	require.NoError(t, err)
	defer func() {
		if t.Failed() {
			_ = unix.Dup3(reply, 1, 0)
		}
		_ = unix.Close(reply)
	}()
	switch scenario {
	case "pipes occupied output":
		require.NoError(t, unix.Dup3(host, 4, 0))
	case "pipes fifo":
		require.True(t, streamMode(0, unix.O_RDONLY))
		require.Zero(t, pipeSlot(0, unix.O_RDONLY))
	case "pipes readwrite":
		require.False(t, streamMode(0, unix.O_RDONLY))
		require.False(t, streamMode(0, unix.O_WRONLY))
	case "pipes same", "pipes swapped":
		var pair [2]int
		require.NoError(t, unix.Pipe2(pair[:], unix.O_CLOEXEC))
		if scenario == "pipes swapped" {
			pair[0], pair[1] = pair[1], pair[0]
		}
		for slot, source := range pair {
			require.NoError(t, unix.Dup3(source, slot, 0))
			require.NoError(t, unix.Close(source))
		}
		if scenario == "pipes same" {
			in, out := pipeSlot(0, unix.O_RDONLY), pipeSlot(1, unix.O_WRONLY)
			require.NotZero(t, in)
			require.Equal(t, in, out)
		} else {
			require.False(t, streamMode(0, unix.O_RDONLY))
			require.False(t, streamMode(1, unix.O_WRONLY))
		}
	case "pipes occupied":
		require.NoError(t, unix.Dup3(host, 3, 0))
	case "pipes packet":
		_, err := unix.FcntlInt(1, unix.F_SETFL, unix.O_DIRECT)
		require.NoError(t, err)
	case "pipes nonblock":
		require.NoError(t, unix.SetNonblock(0, true))
	}

	early := make(chan error, 1)
	go func() {
		_, refusal := view.sealStreams()
		early <- refusal
	}()
	require.ErrorIs(t, <-early, errIsolation)
	require.False(t, view.reducedThread.sealSpent.Load())

	// This goroutine necessarily runs on a different thread. It tries
	// to use the sealed authority and opens a fresh inheritable handle
	// AFTER the loader has made its table private.
	start := make(chan struct{})
	result := make(chan int, 1)
	go func() {
		<-start
		if _, bad := view.sealStreams(); bad != errIsolation {
			result <- -1
			return
		}
		fd, err := unix.FcntlInt(host, unix.F_DUPFD, 64)
		if err != nil {
			result <- -1
			return
		}
		result <- fd
	}()
	sealed, err := view.sealStreams()
	close(start)
	other := <-result
	require.GreaterOrEqual(t, other, 64)
	require.True(t, vacantSlot(uintptr(other)))
	_, replay := view.sealStreams()
	require.ErrorIs(t, replay, errIsolation)
	flags, check := unix.FcntlInt(host, unix.F_GETFD, 0)
	require.NoError(t, check)
	require.Equal(t, unix.FD_CLOEXEC, flags)
	if scenario != "pipes sender" && scenario != "pipes receiver" {
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, sealed)
		_, err = unix.Write(reply, []byte("refused"))
		require.NoError(t, err)
		return
	}
	require.NoError(t, err)
	require.True(t, sealed.sealedStreams())
	otherThread := make(chan bool, 1)
	go func() { otherThread <- sealed.sealedStreams() }()
	require.False(t, <-otherThread)
	filtered := checkWorkerFilter(t, sealed, scenario == "pipes receiver")
	in, out := 0, 1
	if scenario == "pipes receiver" {
		in, out = 3, 4
		var discard [1]byte
		_, err = unix.Read(0, discard[:])
		require.ErrorIs(t, err, unix.EBADF)
		_, err = unix.Write(1, []byte("silent"))
		require.NoError(t, err)
	}
	var b [1]byte
	n, err := unix.Read(in, b[:])
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, byte('x'), b[0])
	_, err = unix.Write(out, []byte("sealed"))
	require.NoError(t, err)
	// A replaced stream must fail the final pre-exec recheck.
	require.NoError(t, unix.Dup3(2, in, 0))
	require.False(t, sealed.sealedStreams())
	require.False(t, filtered.filteredOnThread())
}

func checkWorkerFilter(t *testing.T, sealed sealedView, receiver bool) filteredView {
	t.Helper()
	offThread := make(chan error, 1)
	go func() {
		_, err := sealed.restrictSyscalls()
		offThread <- err
	}()
	require.ErrorIs(t, <-offThread, errIsolation)
	require.False(t, sealed.sealedThread.filterSpent.Load())
	require.False(t, sealed.sealedThread.filterInstalled.Load())
	filtered, err := sealed.restrictSyscalls()
	if runtime.GOARCH != "amd64" {
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, filtered)
		require.False(t, sealed.sealedThread.filterInstalled.Load())
		return filtered
	}
	require.NoError(t, err)
	require.True(t, filtered.filteredOnThread())
	_, err = sealed.restrictSyscalls()
	require.ErrorIs(t, err, errIsolation)
	var limit unix.Rlimit
	require.NoError(t, unix.Prlimit(0, unix.RLIMIT_NOFILE, nil, &limit))
	require.ErrorIs(t, unix.Prlimit(0, unix.RLIMIT_NOFILE, &limit, nil), unix.EPERM)
	sealed.sealedThread.filterInstalled.Store(false)
	require.False(t, filtered.filteredOnThread())
	sealed.sealedThread.filterInstalled.Store(true)
	// Credential probes run before sealing. Even an invalid proposed
	// filesystem ID must be rejected by the installed filter.
	_, err = unix.SetfsuidRetUid(-1)
	require.ErrorIs(t, err, unix.EPERM)
	_, err = unix.SetfsgidRetGid(-1)
	require.ErrorIs(t, err, unix.EPERM)
	_, err = unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	require.ErrorIs(t, err, unix.EPERM)
	_, err = unix.MemfdCreate("refuse", unix.MFD_CLOEXEC)
	require.ErrorIs(t, err, unix.EPERM)
	require.ErrorIs(t, unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0), unix.EPERM)
	_, err = unix.Socketpair(unix.AF_UNIX, unix.SOCK_DGRAM, 0)
	require.ErrorIs(t, err, unix.EPERM)
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if receiver {
		require.NoError(t, err)
		require.NoError(t, unix.Close(pair[0]))
		require.NoError(t, unix.Close(pair[1]))
	} else {
		require.ErrorIs(t, err, unix.EPERM)
		require.ErrorIs(t, unix.Mkdir("/volume/forbidden", 0700), unix.EPERM)
	}
	require.True(t, filtered.filteredOnThread())
	return filtered
}

// O_DIRECT belongs to the writer. A loader inspecting the reader
// cannot establish byte-stream semantics without a trusted pipe creator.
func TestIntegration_WorkerInputPipeVisibility(t *testing.T) {
	var pair [2]int
	require.NoError(t, unix.Pipe2(pair[:], unix.O_DIRECT|unix.O_CLOEXEC))
	defer unix.Close(pair[0])
	defer unix.Close(pair[1])
	input, err := unix.FcntlInt(uintptr(pair[0]), unix.F_GETFL, 0)
	require.NoError(t, err)
	output, err := unix.FcntlInt(uintptr(pair[1]), unix.F_GETFL, 0)
	require.NoError(t, err)
	require.Zero(t, input&unix.O_DIRECT)
	require.NotZero(t, output&unix.O_DIRECT)
	_, err = unix.Write(pair[1], []byte("ab"))
	require.NoError(t, err)
	require.NoError(t, unix.SetNonblock(pair[0], true))
	var b [1]byte
	n, err := unix.Read(pair[0], b[:])
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, byte('a'), b[0])
	_, err = unix.Read(pair[0], b[:])
	require.ErrorIs(t, err, unix.EAGAIN)
}
