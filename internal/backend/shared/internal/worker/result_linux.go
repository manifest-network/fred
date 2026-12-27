package worker

import (
	"crypto/sha256"
	"os"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker/internal/bootstrap"
)

// Smaller than PIPE_BUF. The child must finish without a simultaneous
// reader. A blocked or short write is a failed inspection.
const (
	resultVersion        = "fred/stage-result/v1\x00"
	recheckResultVersion = "fred/local-result/v1\x00"
	resultLength         = len(resultVersion) + 3*sha256.Size
)

func (m measuredTree) publishMeasurement(inv bootstrap.Verification) error {
	return writeReaderPacket(resultVersion, inv.Loan(), inv.Description(), m.localDigest)
}

func (r recheckedTree) publishRecheck(inv bootstrap.Recheck) error {
	return writeReaderPacket(recheckResultVersion, inv.Loan(), inv.Record(), r.observedRecheck)
}

// Both roles have one fixed-length, nonblocking write. Keep their wire
// tags disjoint even if every digest happens to match.
func writeReaderPacket(version string, loan, input, digest [sha256.Size]byte) error {
	if len(version) != len(resultVersion) || (version != resultVersion && version != recheckResultVersion) {
		return errRootLoan
	}
	if loan == [sha256.Size]byte{} || input == [sha256.Size]byte{} || digest == [sha256.Size]byte{} ||
		unix.SetNonblock(6, true) != nil {
		return errRootLoan
	}
	var msg [resultLength]byte
	pos := copy(msg[:], version)
	pos += copy(msg[pos:], loan[:])
	pos += copy(msg[pos:], input[:])
	copy(msg[pos:], digest[:])
	n, err := unix.Write(6, msg[:])
	if unix.Close(6) != nil || err != nil || n != len(msg) {
		return errRootLoan
	}
	return nil
}

// A private read end lives only in the supervisor. Neither rsync nor a
// peer can send results. Close the parent's write end immediately after
// starting this one reader. Never pass the result pipe through a relay.
type resultPipe struct{ resultRead *os.File }

func newResultPipe() (resultPipe, *os.File, error) {
	var fds [2]int
	if unix.Pipe2(fds[:], unix.O_CLOEXEC) != nil {
		return resultPipe{}, nil, errRootLoan
	}
	if unix.SetNonblock(fds[0], true) != nil {
		_ = unix.Close(fds[0])
		_ = unix.Close(fds[1])
		return resultPipe{}, nil, errRootLoan
	}
	return resultPipe{resultRead: os.NewFile(uintptr(fds[0]), "reader result")}, os.NewFile(uintptr(fds[1]), "reader outlet"), nil
}

func (p resultPipe) closeResult() {
	if p.resultRead != nil {
		_ = p.resultRead.Close()
	}
}

// No byte sequence can mint a Comparison. The launch owner still owes
// a successful wait, group exclusion and a final custody check.
type readerResult struct{ reportedDigest [sha256.Size]byte }

func (p resultPipe) collectResult(stage rootExpectation, input [sha256.Size]byte) (readerResult, error) {
	sum, err := p.readReaderPacket(resultVersion, stage, input)
	if err != nil {
		return readerResult{}, err
	}
	return readerResult{reportedDigest: sum}, nil
}

type recheckResult struct{ recordedDigest [sha256.Size]byte }

func (p resultPipe) collectRecheck(stage rootExpectation, input [sha256.Size]byte) (recheckResult, error) {
	sum, err := p.readReaderPacket(recheckResultVersion, stage, input)
	if err != nil {
		return recheckResult{}, err
	}
	return recheckResult{recordedDigest: sum}, nil
}

func (p resultPipe) readReaderPacket(version string, stage rootExpectation, input [sha256.Size]byte) ([sha256.Size]byte, error) {
	var none [sha256.Size]byte
	if len(version) != len(resultVersion) || (version != resultVersion && version != recheckResultVersion) {
		return none, errRootLoan
	}
	if p.resultRead == nil || stage.loanRole != stagedTree || stage.loanDigest == [sha256.Size]byte{} ||
		input == [sha256.Size]byte{} {
		return none, errRootLoan
	}
	defer p.closeResult()
	conn, err := p.resultRead.SyscallConn()
	if err != nil {
		return none, errRootLoan
	}
	var msg [resultLength + 1]byte
	complete := false
	// Bypass the Go poller. A live writer at the end gives EAGAIN,
	// which is an immediate refusal even if the packet looks complete.
	err = conn.Control(func(fd uintptr) {
		flags, err := unix.FcntlInt(fd, unix.F_GETFL, 0)
		if err != nil || flags&(unix.O_NONBLOCK|unix.O_ACCMODE) != unix.O_NONBLOCK|unix.O_RDONLY {
			return
		}
		for pos := 0; pos < len(msg); {
			n, err := unix.Read(int(fd), msg[pos:])
			if err != nil || n < 0 {
				return
			}
			if n == 0 {
				complete = pos == resultLength
				return
			}
			pos += n
		}
	})
	if err != nil || !complete || string(msg[:len(resultVersion)]) != version {
		return none, errRootLoan
	}
	raw := msg[len(resultVersion):resultLength]
	if [sha256.Size]byte(raw) != stage.loanDigest || [sha256.Size]byte(raw[sha256.Size:]) != input {
		return none, errRootLoan
	}
	sum := [sha256.Size]byte(raw[2*sha256.Size:])
	if sum == [sha256.Size]byte{} {
		return none, errRootLoan
	}
	return sum, nil
}
