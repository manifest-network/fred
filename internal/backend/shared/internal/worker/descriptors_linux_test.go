package worker

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestSealRefusesForeignThreadsBeforeDescriptorChanges(t *testing.T) {
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	defer reader.Close()
	defer writer.Close()
	// A close-on-exec pipe cannot be the inherited protocol.
	require.Zero(t, pipeSlot(reader.Fd(), unix.O_RDONLY))
	require.Zero(t, pipeSlot(writer.Fd(), unix.O_WRONLY))
	require.False(t, nullSlot(writer.Fd()))
	for _, v := range []reducedView{{}, {reducedThread: &isolatedThread{loaderTID: -1}}} {
		sealed, err := v.sealStreams()
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, sealed)
		require.False(t, sealed.sealedStreams())
		if v.reducedThread != nil {
			require.False(t, v.reducedThread.sealSpent.Load())
		}
	}
	_, err = writer.Write([]byte("x"))
	require.NoError(t, err)
	var b [1]byte
	_, err = reader.Read(b[:])
	require.NoError(t, err)
	require.Equal(t, byte('x'), b[0])
}
