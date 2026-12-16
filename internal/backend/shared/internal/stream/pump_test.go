package stream

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func checkReaped(t *testing.T, pipes *processPipes) {
	t.Helper()
	require.NotNil(t, pipes.pipeCommand.ProcessState)
	checkClosedPipes(t, pipes)
}

func checkClosedPipes(t *testing.T, pipes *processPipes) {
	t.Helper()
	for _, fd := range []*os.File{pipes.childInput, pipes.childOutput, pipes.feedChild, pipes.drainChild} {
		_, err := fd.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
	}
}
