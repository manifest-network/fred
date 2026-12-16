// Command fred-rsync-bridge is the fixed local transport for a confined
// receiver. It cannot dial, execute a command or open a filesystem path.
package main

import (
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// Compare the entire request, including the client capability string.
// A different build or invocation must qualify before use. Never run
// this command or pass its arguments to the sender.
func receiverArgs(args []string) bool {
	return len(args) == 8 && [8]string(args) == [8]string{
		"source", "rsync", "--server", "--sender", "-qlHogtpAXrxSe.iLsfxCIvu",
		"--numeric-ids", ".", "/volume/",
	}
}

type pipeID struct {
	device uint64
	inode  uint64
	socket bool
}

// The loader sealed slots 3 and 4. rsync creates its own connection to
// this process with a pipe or local socket pair on standard streams.
func endpoint(slot uintptr, access int) (pipeID, bool) {
	var st unix.Stat_t
	var fs unix.Statfs_t
	flags, err := unix.FcntlInt(slot, unix.F_GETFL, 0)
	if err != nil || flags&(unix.O_PATH|unix.O_NONBLOCK|unix.O_DIRECT|unix.O_ASYNC) != 0 ||
		unix.Fstat(int(slot), &st) != nil || st.Dev == 0 || st.Ino == 0 {
		return pipeID{}, false
	}
	id := pipeID{device: st.Dev, inode: st.Ino}
	if slot < 2 && st.Mode&unix.S_IFMT == unix.S_IFSOCK {
		if flags&unix.O_ACCMODE != unix.O_RDWR {
			return pipeID{}, false
		}
		domain, err := unix.GetsockoptInt(int(slot), unix.SOL_SOCKET, unix.SO_DOMAIN)
		if err != nil || domain != unix.AF_UNIX {
			return pipeID{}, false
		}
		kind, err := unix.GetsockoptInt(int(slot), unix.SOL_SOCKET, unix.SO_TYPE)
		if err != nil || kind != unix.SOCK_STREAM {
			return pipeID{}, false
		}
		listening, err := unix.GetsockoptInt(int(slot), unix.SOL_SOCKET, unix.SO_ACCEPTCONN)
		id.socket = true
		return id, err == nil && listening == 0
	}
	return id, flags&unix.O_ACCMODE == access && st.Mode&unix.S_IFMT == unix.S_IFIFO &&
		unix.Fstatfs(int(slot), &fs) == nil && fs.Type == unix.PIPEFS_MAGIC
}

func connected() bool {
	fromSender, a := endpoint(3, unix.O_RDONLY)
	toSender, b := endpoint(4, unix.O_WRONLY)
	fromClient, c := endpoint(0, unix.O_RDONLY)
	toClient, d := endpoint(1, unix.O_WRONLY)
	return a && b && c && d && fromSender != toSender &&
		(fromClient.socket || fromClient != toClient) &&
		fromSender != fromClient && fromSender != toClient &&
		toSender != fromClient && toSender != toClient
}

// Hide optional file methods so the copy uses only read and write.
// CopyBuffer writes a final partial buffer even on a read returning EOF.
func forward(dst io.Writer, src io.Reader) error {
	_, err := io.CopyBuffer(struct{ io.Writer }{dst}, struct{ io.Reader }{src}, make([]byte, 32<<10))
	return err
}

func main() {
	if !receiverArgs(os.Args[1:]) || !connected() {
		os.Exit(81)
	}
	in := os.NewFile(3, "from-sender")
	out := os.NewFile(4, "to-sender")
	if in == nil || out == nil {
		os.Exit(82)
	}
	go func() {
		// Propagate a clean reverse EOF even if the sender stays open.
		if forward(out, os.Stdin) != nil || out.Close() != nil {
			os.Exit(83)
		}
	}()
	// The client waits for this process before closing its pipe. The
	// sender waits for the client's final message. Drain the sender,
	// then exit even if the reverse reader is still blocked. Only the
	// two supervisors can confirm the result of the whole exchange.
	if forward(os.Stdout, in) != nil {
		os.Exit(84)
	}
}
