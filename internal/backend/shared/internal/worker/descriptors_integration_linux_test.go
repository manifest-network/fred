//go:build integration

package worker

import (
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
	switch scenario {
	case "pipes occupied":
		require.NoError(t, unix.Dup3(host, 3, 0))
	case "pipes packet":
		_, err := unix.FcntlInt(1, unix.F_SETFL, unix.O_DIRECT)
		require.NoError(t, err)
	case "pipes nonblock":
		require.NoError(t, unix.SetNonblock(0, true))
	}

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
		_, err = unix.Write(1, []byte("refused"))
		require.NoError(t, err)
		return
	}
	require.NoError(t, err)
	require.True(t, sealed.sealedStreams())
	in, out := 0, 1
	if scenario == "pipes receiver" {
		in, out = 3, 4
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
}
