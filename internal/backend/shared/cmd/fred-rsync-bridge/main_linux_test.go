package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/testutil"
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
	return []string{"source", "rsync", "--server", "--sender", "-q" + testutil.RsyncSenderOptions, "--numeric-ids", ".", "/volume/"}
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
	for _, bad := range []string{"host", "capabilities", "options", "alias", "file", "standard", "read0", "write1", "read3", "write4", "missing3", "missing4"} {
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
			// Exercise access independently of endpoint alias checks.
			wrongOut, wrongIn := pipe(t)
			switch bad {
			case "read0":
				cmd.Stdin = wrongIn
			case "write1":
				cmd.Stdout = wrongOut
			case "read3":
				cmd.ExtraFiles[0] = wrongIn
			case "write4":
				cmd.ExtraFiles[1] = wrongOut
			case "missing3":
				cmd.ExtraFiles[0] = nil
			case "missing4":
				cmd.ExtraFiles = cmd.ExtraFiles[:1]
			}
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

func bridgeSocket(t *testing.T, kind int) (*os.File, *os.File) {
	t.Helper()
	p, err := unix.Socketpair(unix.AF_UNIX, kind|unix.SOCK_CLOEXEC, 0)
	require.NoError(t, err)
	a, b := os.NewFile(uintptr(p[0]), "bridge"), os.NewFile(uintptr(p[1]), "client")
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	return a, b
}

func TestBridgeRejectsEndpointSubstitution(t *testing.T) {
	for _, tc := range []string{"relay socket", "datagram", "other domain", "listener", "same client pipe", "shared reader", "shared writer", "named fifo", "nonblocking", "packet", "path"} {
		t.Run(tc, func(t *testing.T) {
			in, feed := pipe(t)
			drain, out := pipe(t)
			client, send := pipe(t)
			_, stdout := pipe(t)
			switch tc {
			case "relay socket":
				in, _ = bridgeSocket(t, unix.SOCK_STREAM)
			case "datagram":
				client, _ = bridgeSocket(t, unix.SOCK_DGRAM)
			case "other domain", "listener":
				domain := unix.AF_INET
				if tc == "listener" {
					domain = unix.AF_UNIX
				}
				fd, err := unix.Socket(domain, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
				require.NoError(t, err)
				client = os.NewFile(uintptr(fd), "wrong socket")
				defer client.Close()
				if tc == "listener" {
					// Bind a private abstract UNIX address selected by the kernel.
					require.NoError(t, unix.Bind(fd, &unix.SockaddrUnix{}))
					require.NoError(t, unix.Listen(fd, 1))
				}
			case "same client pipe":
				stdout = send
			case "shared reader":
				client = in
			case "shared writer":
				stdout = out
			case "named fifo":
				name := filepath.Join(t.TempDir(), "named")
				require.NoError(t, unix.Mkfifo(name, 0o600))
				fd, err := unix.Open(name, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
				require.NoError(t, err)
				client = os.NewFile(uintptr(fd), name)
				defer client.Close()
				require.NoError(t, unix.SetNonblock(fd, false))
			case "nonblocking":
				// os.Pipe switches its own pollable FDs back to blocking
				// on Fd. Pass an independent wrapper for the raw handle.
				fd, err := unix.FcntlInt(in.Fd(), unix.F_DUPFD_CLOEXEC, 10)
				require.NoError(t, err)
				in = os.NewFile(uintptr(fd), "nonblocking input")
				defer in.Close()
				require.NoError(t, unix.SetNonblock(fd, true))
			case "packet":
				_, err := unix.FcntlInt(out.Fd(), unix.F_SETFL, unix.O_DIRECT)
				require.NoError(t, err)
			case "path":
				fd, err := unix.Open(os.DevNull, unix.O_PATH|unix.O_CLOEXEC, 0)
				require.NoError(t, err)
				client = os.NewFile(uintptr(fd), "path")
				defer client.Close()
			}
			require.NoError(t, feed.Close())
			cmd := command(t, goodArgs())
			cmd.Stdin, cmd.Stdout = client, stdout
			cmd.ExtraFiles = []*os.File{in, out}
			var exit *exec.ExitError
			require.ErrorAs(t, cmd.Run(), &exit)
			require.Equal(t, 81, exit.ExitCode(), "%s", exit)
			require.NoError(t, out.Close())
			data, err := io.ReadAll(drain)
			require.NoError(t, err)
			require.Empty(t, data)
		})
	}
}

func TestBridgeReverseEOF(t *testing.T) {
	for _, socket := range []bool{false, true} {
		t.Run(map[bool]string{false: "pipe", true: "socket"}[socket], func(t *testing.T) {
			in, feed := pipe(t)
			drain, out := pipe(t)
			input, send := pipe(t)
			read, output := pipe(t)
			if socket {
				input, send = bridgeSocket(t, unix.SOCK_STREAM)
				output, read = input, send
			}
			cmd := command(t, goodArgs())
			cmd.Stdin, cmd.Stdout = input, output
			cmd.ExtraFiles = []*os.File{in, out}
			require.NoError(t, cmd.Start())
			t.Cleanup(func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			})
			require.NoError(t, out.Close())
			_, err := send.WriteString("done")
			require.NoError(t, err)
			if socket {
				require.NoError(t, unix.Shutdown(int(send.Fd()), unix.SHUT_WR))
			} else {
				require.NoError(t, send.Close())
			}
			// Keep the sender open until reverse EOF. A helper that
			// only closes at process exit would wait until the timeout.
			got, err := io.ReadAll(drain)
			require.NoError(t, err)
			require.Equal(t, "done", string(got))
			_, err = feed.WriteString("last")
			require.NoError(t, err)
			require.NoError(t, feed.Close())
			require.NoError(t, cmd.Wait())
			var b [4]byte
			_, err = io.ReadFull(read, b[:])
			require.NoError(t, err)
			require.Equal(t, "last", string(b[:]))
		})
	}
}

func TestBridgeFailsOnBrokenStream(t *testing.T) {
	for _, failure := range []string{"client input", "client output", "sender input"} {
		t.Run(failure, func(t *testing.T) {
			in, feed := pipe(t)
			drain, out := pipe(t)
			input, send := pipe(t)
			read, output := pipe(t)
			switch failure {
			case "client input":
				fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
				require.NoError(t, err)
				input = os.NewFile(uintptr(fd), "unconnected")
				defer input.Close()
			case "client output":
				require.NoError(t, read.Close())
				_, err := feed.WriteString("last")
				require.NoError(t, err)
			case "sender input":
				require.NoError(t, drain.Close())
				_, err := send.WriteString("last")
				require.NoError(t, err)
			}
			cmd := command(t, goodArgs())
			cmd.Stdin, cmd.Stdout = input, output
			cmd.ExtraFiles = []*os.File{in, out}
			var exit *exec.ExitError
			require.ErrorAs(t, cmd.Run(), &exit)
			if failure == "client output" {
				status, ok := exit.Sys().(syscall.WaitStatus)
				require.True(t, ok)
				require.True(t, exit.ExitCode() == 84 || status.Signal() == unix.SIGPIPE, "%s", exit)
			} else {
				require.Equal(t, 83, exit.ExitCode(), "%s", exit)
			}
		})
	}
}
