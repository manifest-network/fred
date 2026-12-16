//go:build integration && amd64

package worker

import (
	"context"
	"io"
	"os"
	"os/exec"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// Keep stdin open in the grandparent. Loss of the supervisor cannot
// look like normal EOF to this child. The unarmed control has to echo
// a byte after its supervisor has already exited.
func TestIntegration_WorkerSupervisorDeath(t *testing.T) {
	const pattern = "-test.run=^TestIntegration_WorkerSupervisorDeath$"
	switch os.Getenv("FRED_TEST_PARENT_DEATH") {
	case "child":
		ready := os.NewFile(3, "ready")
		if unix.Getpid() != 1 || unix.Getppid() != 0 {
			os.Exit(81)
		}
		if _, err := ready.Write([]byte{1}); err != nil {
			os.Exit(82)
		}
		_ = ready.Close()
		var b [1]byte
		if _, err := io.ReadFull(os.Stdin, b[:]); err != nil {
			os.Exit(83)
		}
		if _, err := os.Stdout.Write(b[:]); err != nil {
			os.Exit(84)
		}
		os.Exit(0)
	case "armed", "control":
		runtime.LockOSThread()
		reader, signal, err := os.Pipe()
		require.NoError(t, err)
		exe, err := os.Open("/proc/self/exe")
		require.NoError(t, err)
		cmd := exec.CommandContext(t.Context(), "/proc/self/fd/4", pattern)
		cmd.Stdin, cmd.Stdout = os.Stdin, os.Stdout
		cmd.ExtraFiles = []*os.File{signal, exe}
		cmd.Env = []string{"FRED_TEST_PARENT_DEATH=child"}
		cmd.SysProcAttr = testServiceProcess()
		if os.Getenv("FRED_TEST_PARENT_DEATH") == "armed" {
			cmd.SysProcAttr.Pdeathsig = unix.SIGKILL
		}
		require.NoError(t, cmd.Start())
		require.NoError(t, signal.Close())
		var ready [1]byte
		_, err = io.ReadFull(reader, ready[:])
		require.NoError(t, err)
		require.Equal(t, byte(1), ready[0])
		os.Exit(0)
	}

	if os.Geteuid() != 0 {
		t.Skip("requires a privileged PID namespace fixture")
	}
	for _, mode := range []string{"control", "armed"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			input, release, err := os.Pipe()
			require.NoError(t, err)
			defer release.Close()
			defer input.Close()
			output, held, err := os.Pipe()
			require.NoError(t, err)
			defer output.Close()
			defer held.Close()
			cmd := exec.CommandContext(ctx, "/proc/self/exe", pattern)
			cmd.Stdin, cmd.Stdout = input, held
			cmd.Env = []string{"FRED_TEST_PARENT_DEATH=" + mode}
			require.NoError(t, cmd.Run())
			require.NoError(t, held.Close())
			require.NoError(t, input.Close())
			require.NoError(t, output.SetReadDeadline(time.Now().Add(3*time.Second)))
			var b [1]byte
			if mode == "control" {
				_, err = release.Write([]byte{17})
				require.NoError(t, err)
				_, err = io.ReadFull(output, b[:])
				require.NoError(t, err)
				require.Equal(t, byte(17), b[0])
			}
			_, err = output.Read(b[:])
			require.ErrorIs(t, err, io.EOF)
		})
	}
}
