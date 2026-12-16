//go:build !linux

package stream

import (
	"context"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUnsupportedMonitorAbortsAndReaps(t *testing.T) {
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	link, _ := readyLinks(t, f, a, b)
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$")
	pipes, err := link.senderPipes(a, f.a, child)
	require.NoError(t, err)
	t.Cleanup(pipes.discardPipes)
	require.NoError(t, child.Start())
	run, err := link.bindSender(a, f.a, child)
	require.NoError(t, err)
	exit, err := pipes.supervise(t.Context(), run.senderSession, child, senderData)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, exit)
	require.NotNil(t, child.ProcessState)
	require.ErrorIs(t, a.outbound.lease.ctx.Err(), context.Canceled)
}
