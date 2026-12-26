package worker

import (
	"bytes"
	"crypto/sha256"
	"os"
	"os/exec"
	"sync/atomic"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
)

// Keep supervision independent of report size. A stopped observation
// can be much larger than a pipe. Queue only one fixed-size message
// and a sealed file. No paths, report bytes or descriptors go to rsync.
const (
	reportVersion = "fred/source-report/v1\x00"
	reportSeals   = unix.F_SEAL_SEAL | unix.F_SEAL_GROW | unix.F_SEAL_SHRINK | unix.F_SEAL_WRITE
)

type reportInbox struct{ pendingReport *reportState }
type reportState struct {
	reportCommand *exec.Cmd
	reportLoan    *loanState
	reportSocket  *os.File
	reportOutlet  *os.File
	reportSpent   atomic.Bool
}

// Only the parent can create this pair for its still pending source
// loan. Keep the reader private. Close the parent's copy of the writer
// immediately after Start and defer abandoning the inbox on all paths.
func (d rootDelivery) prepareReport(cmd *exec.Cmd) (reportInbox, *os.File, error) {
	var none reportInbox
	l := d.pendingLoan
	if l == nil || cmd == nil || cmd.Process != nil || cmd.ProcessState != nil ||
		l.loanExpected.loanRole != stoppedTree || l.loanSpent.Load() ||
		!l.reportReserved.CompareAndSwap(false, true) || l.loanSpent.Load() {
		return none, nil, errRootLoan
	}
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_CLOEXEC|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		return none, nil, errRootLoan
	}
	reader := os.NewFile(uintptr(pair[0]), "inspection reader")
	writer := os.NewFile(uintptr(pair[1]), "inspection writer")
	state := &reportState{reportCommand: cmd, reportLoan: l, reportSocket: reader, reportOutlet: writer}
	return reportInbox{pendingReport: state}, writer, nil
}

func (i reportInbox) abandonReport() {
	r := i.pendingReport
	if r != nil && r.reportSpent.CompareAndSwap(false, true) {
		_ = r.reportSocket.Close()
	}
}

// Only a locally completed inspection can create a report. Never accept
// a writable output file from the caller. No peer supplies a pathname.
func (o stoppedObservation) sealReport(scope migration.Transfer) (*os.File, error) {
	body, err := o.encodeDescription(scope)
	if err != nil {
		return nil, errRootLoan
	}
	defer clear(body)
	return freezeDescription(body)
}

// The inspector and the receiving supervisor can both freeze bounded
// comparison data. A sealed file alone carries no provenance.
func freezeDescription(body []byte) (*os.File, error) {
	if len(body) < descriptionHeader || len(body) > maxDescription {
		return nil, errRootLoan
	}
	fd, err := unix.MemfdCreate("fred-tree-description", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return nil, errRootLoan
	}
	file := os.NewFile(uintptr(fd), "tree description")
	n, err := file.Write(body)
	if err != nil || n != len(body) || unix.Fchmod(fd, 0400) != nil {
		_ = file.Close()
		return nil, errRootLoan
	}
	if _, err = unix.FcntlInt(uintptr(fd), unix.F_ADD_SEALS, reportSeals); err != nil {
		_ = file.Close()
		return nil, errRootLoan
	}
	return file, nil
}

// The endpoint is consumed even on failure. A full queue cannot block
// pivot while the supervisor waits for the child's protocol output.
func (o stoppedObservation) sendReport(port *os.File, scope migration.Transfer, want rootExpectation) error {
	if port == nil {
		return errRootLoan
	}
	defer func() { _ = port.Close() }()
	if want.loanRole != stoppedTree || want.loanDigest == [sha256.Size]byte{} {
		return errRootLoan
	}
	file, err := o.sealReport(scope)
	if err != nil {
		return errRootLoan
	}
	defer func() { _ = file.Close() }()
	packet := append([]byte(reportVersion), want.loanDigest[:]...)
	raw, err := port.SyscallConn()
	if err != nil {
		return errRootLoan
	}
	ok := false
	err = raw.Control(func(fd uintptr) {
		// The launcher supplies the private pair. Check the socket
		// family and type before submitting even the commitment.
		kind, kindErr := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_TYPE)
		family, familyErr := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_DOMAIN)
		if kindErr != nil || kind != unix.SOCK_SEQPACKET || familyErr != nil || family != unix.AF_UNIX {
			return
		}
		control := unix.UnixRights(int(file.Fd()))
		for range 4 {
			n, sendErr := unix.SendmsgN(int(fd), packet, control, nil, unix.MSG_NOSIGNAL|unix.MSG_DONTWAIT)
			if sendErr == unix.EINTR && n <= 0 {
				continue
			}
			ok = sendErr == nil && n == len(packet)
			return
		}
	})
	if err != nil || !ok {
		return errRootLoan
	}
	return nil
}

// A successful queue operation alone says nothing about exec or relay
// completion. Only the Wait owner may collect, after both pumps finish.
// Foreign runs and failed submissions cannot consume another inbox.
func (i reportInbox) collectReport(cmd *exec.Cmd, grant submittedRoot, scope migration.Transfer) ([]byte, error) {
	r := i.pendingReport
	l := grant.submittedLoan
	if r == nil || cmd == nil || cmd != r.reportCommand || l == nil || l != r.reportLoan ||
		l.loanPacket.Scope != scope || cmd.Process == nil || cmd.ProcessState == nil ||
		!cmd.ProcessState.Success() || cmd.Process.Pid <= 0 || cmd.ProcessState.Pid() != cmd.Process.Pid ||
		!r.reportSpent.CompareAndSwap(false, true) {
		return nil, errRootLoan
	}
	defer func() { _ = r.reportSocket.Close() }()
	file, err := r.receiveReport()
	if err != nil {
		return nil, errRootLoan
	}
	defer func() { _ = file.Close() }()
	return readSealedReport(file, scope)
}

func (r *reportState) receiveReport() (*os.File, error) {
	raw, err := r.reportSocket.SyscallConn()
	if err != nil {
		return nil, errRootLoan
	}
	var packet [len(reportVersion) + sha256.Size]byte
	control := make([]byte, unix.CmsgSpace(4))
	var n, length, flags int
	var readErr error
	var eof bool
	err = raw.Control(func(fd uintptr) {
		for range 4 {
			n, length, flags, _, readErr = unix.Recvmsg(int(fd), packet[:], control, unix.MSG_CMSG_CLOEXEC|unix.MSG_DONTWAIT)
			if readErr != unix.EINTR {
				break
			}
		}
		if readErr == nil {
			eof = reportEnded(int(fd))
		}
	})
	if readErr != nil {
		return nil, errRootLoan
	}
	file, rightErr := takeLoanDescriptor(control[:length])
	if rightErr != nil {
		return nil, errRootLoan
	}
	if err != nil || !eof || n != len(packet) || flags&(unix.MSG_CTRUNC|unix.MSG_TRUNC) != 0 ||
		string(packet[:len(reportVersion)]) != reportVersion ||
		!bytes.Equal(packet[len(reportVersion):], r.reportLoan.loanExpected.loanDigest[:]) {
		_ = file.Close()
		return nil, errRootLoan
	}
	return file, nil
}

// A zero-length Unix sequence packet looks like EOF, even if another
// packet follows. Require a full hangup (not just SHUT_WR), then ask
// Linux to attach credentials on the final receive. With no control
// buffer, even an empty packet sets MSG_CTRUNC. EOF has no credentials.
// Enable this only after the descriptor packet, which has its own
// strict control format. Discard any extra rights in the kernel.
func reportEnded(fd int) bool {
	if unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_PASSCRED, 1) != nil {
		return false
	}
	for range 4 {
		poll := [1]unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		n, err := unix.Poll(poll[:], 0)
		if err == unix.EINTR {
			continue
		}
		if err != nil || n != len(poll) {
			return false
		}
		for _, event := range poll {
			if event.Revents&unix.POLLHUP == 0 || event.Revents&(unix.POLLERR|unix.POLLNVAL) != 0 {
				return false
			}
		}
		var extra [1]byte
		m, _, bits, _, err := unix.Recvmsg(fd, extra[:], nil, unix.MSG_CMSG_CLOEXEC|unix.MSG_DONTWAIT)
		if err != unix.EINTR {
			return err == nil && m == 0 && bits&(unix.MSG_CTRUNC|unix.MSG_TRUNC) == 0
		}
	}
	return false
}

func readSealedReport(file *os.File, scope migration.Transfer) ([]byte, error) {
	body, err := readFrozenDescription(file)
	if err != nil {
		return nil, err
	}
	if _, err = parseDescription(scope, body); err != nil {
		clear(body)
		return nil, errRootLoan
	}
	return body, nil
}

func readFrozenDescription(file *os.File) ([]byte, error) {
	return readFrozenBytes(file, int64(descriptionHeader), int64(maxDescription))
}

func readFrozenBytes(file *os.File, minimum, maximum int64) ([]byte, error) {
	// Observe seals before size. The sender could have passed an
	// alias with a shared seek offset, so always read at zero.
	if file == nil || minimum <= 0 || maximum < minimum || maximum > int64(maxDescription) {
		return nil, errRootLoan
	}
	seals, err := unix.FcntlInt(file.Fd(), unix.F_GET_SEALS, 0)
	if err != nil || seals&reportSeals != reportSeals {
		return nil, errRootLoan
	}
	var st unix.Stat_t
	var fs unix.Statfs_t
	if unix.Fstatfs(int(file.Fd()), &fs) != nil || fs.Type != unix.TMPFS_MAGIC ||
		unix.Fstat(int(file.Fd()), &st) != nil || st.Mode != unix.S_IFREG|0400 || st.Nlink != 0 ||
		st.Size < minimum || st.Size > maximum {
		return nil, errRootLoan
	}
	body := make([]byte, st.Size)
	n, err := file.ReadAt(body, 0)
	if err != nil || n != len(body) {
		clear(body)
		return nil, errRootLoan
	}
	return body, nil
}
