package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "run-bridge" {
		os.Args = os.Args[1:]
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func goodArgs() []string {
	return []string{"source", "rsync", "--server", "--sender", "-qlHogtpAXrxSe.iLsfxCIvu", "--numeric-ids", ".", "/volume/"}
}

func TestReceiverArgs(t *testing.T) {
	require.True(t, receiverArgs(goodArgs()))
	require.False(t, receiverArgs(append(goodArgs(), "--extra")))
	for i := range len(goodArgs()) {
		require.False(t, receiverArgs(goodArgs()[:i]))
		args := goodArgs()
		args[i] = "unexpected"
		require.False(t, receiverArgs(args))
	}
}

type tail struct{ data []byte }

func (r tail) Read(p []byte) (int, error) { return copy(p, r.data), io.EOF }

type shortWrite struct{}

func (shortWrite) Write(p []byte) (int, error) { return len(p) - 1, nil }

func TestBridgeLastRead(t *testing.T) {
	var data bytes.Buffer
	last := tail{[]byte{0, 1, 255}}
	require.NoError(t, forward(&data, last))
	require.Equal(t, last.data, data.Bytes())
	require.ErrorIs(t, forward(shortWrite{}, last), io.ErrShortWrite)
}

func pipe(t *testing.T) (r, w *os.File) {
	t.Helper()
	r, w, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
	return r, w
}

func command(t *testing.T, args []string) *exec.Cmd {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	exe, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, exe, append([]string{"run-bridge"}, args...)...)
	cmd.Env = []string{"GORACE=atexit_sleep_ms=0"}
	return cmd
}

func TestBridgeClientWaitsForExit(t *testing.T) {
	fromSender, send := pipe(t)
	received, toSender := pipe(t)
	fromClient, client := pipe(t)
	var toClient bytes.Buffer
	args := goodArgs()
	cmd := command(t, args)
	cmd.ExtraFiles = []*os.File{fromSender, toSender}
	cmd.Stdin, cmd.Stdout = fromClient, &toClient
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	require.NoError(t, fromSender.Close())
	require.NoError(t, toSender.Close())
	require.NoError(t, fromClient.Close())
	_, err := client.WriteString("goodbye")
	require.NoError(t, err)
	msg := make([]byte, 7)
	_, err = io.ReadFull(received, msg)
	require.NoError(t, err)
	require.Equal(t, "goodbye", string(msg))

	payload := bytes.Repeat([]byte{255, 0, 127}, 100001)
	_, err = send.Write(payload)
	require.NoError(t, err)
	require.NoError(t, send.Close())
	// Hold the client input open until after the helper has exited.
	require.NoError(t, cmd.Wait())
	require.NoError(t, client.Close())
	require.Equal(t, payload, toClient.Bytes())
}

func TestBridgeRefusalBeforeForwarding(t *testing.T) {
	for _, bad := range []string{"host", "capabilities", "options", "direction", "alias", "file", "standard"} {
		t.Run(bad, func(t *testing.T) {
			in, feed := pipe(t)
			drain, out := pipe(t)
			stdin, write := pipe(t)
			_, err := write.WriteString("private")
			require.NoError(t, err)
			_, err = feed.WriteString("secret")
			require.NoError(t, err)
			require.NoError(t, feed.Close())
			require.NoError(t, write.Close())
			args := goodArgs()
			var capture bytes.Buffer
			file, err := os.CreateTemp(t.TempDir(), "trap")
			require.NoError(t, err)
			t.Cleanup(func() { _ = file.Close() })
			trap := filepath.Join(t.TempDir(), "unexpected")
			switch bad {
			case "capabilities":
				args[4] = "-qlHogtpAXrxSe.iLsfxCIv"
			case "options":
				args[4] = "--log-file=" + trap
			case "host":
				args[0] = "other"
			case "direction":
				in = out
			case "alias":
				in = drain
			case "file":
				in = file
			case "standard":
				stdin = file
			}
			cmd := command(t, args)
			cmd.ExtraFiles = []*os.File{in, out}
			cmd.Stdin, cmd.Stdout = stdin, &capture
			var exit *exec.ExitError
			require.ErrorAs(t, cmd.Run(), &exit)
			require.Equal(t, 81, exit.ExitCode())
			require.NoFileExists(t, trap)
			require.Empty(t, capture.Bytes())
			require.NoError(t, out.Close())
			data, err := io.ReadAll(drain)
			require.NoError(t, err)
			require.Empty(t, data)
		})
	}
}
