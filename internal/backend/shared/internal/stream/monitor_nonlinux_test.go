//go:build !linux

package stream

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestUnsupportedMonitorAbortsAndReaps(t *testing.T) {
	// A successful return here would reveal a missing Kill on the
	// unsupported monitor path. Bound the wait even under that regression.
	if os.Getenv("FRED_MONITOR_TEST_CHILD") == "1" {
		time.Sleep(3 * time.Second)
		// Returning would print PASS on the closed output pipe and
		// could turn a normal return into a SIGPIPE failure.
		os.Exit(0)
	}

	f := newPair(t)
	a, b := f.connect(t, t.Context())
	link, _ := readyLinks(t, f, a, b)
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestUnsupportedMonitorAbortsAndReaps$")
	child.Env = append(child.Environ(), "FRED_MONITOR_TEST_CHILD=1")
	pipes, err := link.senderPipes(a, f.a, child)
	require.NoError(t, err)
	t.Cleanup(pipes.discardPipes)
	require.NoError(t, child.Start())
	run, err := link.bindSender(a, f.a, child)
	require.NoError(t, err)
	exit, err := pipes.supervise(t.Context(), run.senderSession, child, senderData)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, exit)
	checkReaped(t, pipes)
	require.False(t, child.ProcessState.Success())
	require.ErrorIs(t, a.outbound.lease.ctx.Err(), context.Canceled)
}
