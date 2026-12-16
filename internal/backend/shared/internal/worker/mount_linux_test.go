package worker

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestLoaderRefusesUnassignedRoots(t *testing.T) {
	var before, after unix.Stat_t
	require.NoError(t, unix.Stat("/proc/thread-self/ns/mnt", &before))
	if unix.Getpid() != 1 {
		space, err := enterLoaderSpace()
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, space)
	}
	dir, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer dir.Close()
	for _, s := range []loaderSpace{{}, {&isolatedThread{loaderTID: -1, loaderMount: before.Ino}}} {
		socket, writer, err := os.Pipe()
		require.NoError(t, err)
		v, err := s.acceptVolume(privateRuntime{}, socket, rootExpectation{}, time.Now().Add(time.Minute))
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, v)
		_, err = socket.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
		require.NoError(t, writer.Close())
		for _, loan := range []loaderVolume{{}, {&acceptedRoot{loaderAnchor: treeAnchor{volume: dir}, loaderCommitment: rootExpectation{loanRole: stagedTree}, loaderTransfer: sampleTransfer(t)}}} {
			view, err := s.mountVolume(privateRuntime{imageRoot: dir}, inspectedVolume{forMount: loan})
			require.ErrorIs(t, err, errIsolation)
			require.Zero(t, view)
		}
		mounts, err := s.unshareMounts()
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, mounts)
		require.ErrorIs(t, mounts.attachClone(-1, -1), errIsolation)
	}
	_, err = dir.Stat()
	require.NoError(t, err)
	require.NoError(t, unix.Stat("/proc/thread-self/ns/mnt", &after))
	require.Equal(t, before.Ino, after.Ino)
}
