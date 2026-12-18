package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/migration"
)

var errRootLoan = errors.New("migration root delivery failed")

// Private to the local loader. Neither a host path nor an executable is
// encoded. The launch owner independently fixes the commitment BEFORE
// spawn. The channel is local, one-way and exclusive to that child.
const (
	rootProtocol = "fred/root/v1"
	// The signed transfer is already canonical JSON. Each byte in a
	// volume target may expand to six bytes. Reserve 4 KiB for array
	// punctuation, protocol fields and both fixed-width inode snapshots.
	maxRootPacket = migration.MaxTransferCommandBytes + 6*volumetree.MaxVolumeBytes + (4 << 10)
	// Linux routes connected Unix seqpacket sends through the datagram
	// size check. The observed send buffer must cover this overhead.
	rootPacketOverhead = 32
)

type rootPacket struct {
	Version           string
	Role              treeSide
	Scope             migration.Transfer
	Directory, Marker inodeSnapshot
	Targets           []string
}

type rootExpectation struct {
	loanRole   treeSide
	loanDigest [sha256.Size]byte
}

func (p rootPacket) validatePacket() (volumetree.Bindings, error) {
	if p.Version != rootProtocol || (p.Role != stoppedTree && p.Role != stagedTree) ||
		p.Scope.Validate() != nil || p.Directory.Device == 0 || p.Directory.Device != p.Marker.Device ||
		p.Directory.Inode == 0 || p.Marker.Inode == 0 || p.Directory.Inode == p.Marker.Inode ||
		p.Directory.Mode&unix.S_IFMT != unix.S_IFDIR || p.Marker.Mode&unix.S_IFMT != unix.S_IFREG || p.Marker.Links != 1 {
		return volumetree.Bindings{}, errRootLoan
	}
	b, err := volumetree.Parse(p.Targets)
	if err != nil {
		return volumetree.Bindings{}, errRootLoan
	}
	return b, nil
}

// Neither a decoded packet nor a digest alone can yield a tree. Inspect
// both identities on the fixed directory handle. Do not follow names
// through symlinks or submounts, read the marker, or open tenant files.
// The volume owner still owes all XFS and custody checks before lending.
func (p rootPacket) pinPacket(f *os.File) (treeAnchor, error) {
	var none treeAnchor
	bindings, err := p.validatePacket()
	if err != nil || f == nil {
		return none, errRootLoan
	}
	raw, err := f.SyscallConn()
	if err != nil {
		return none, errRootLoan
	}
	var root, marker unix.Stat_t
	var matched bool
	err = raw.Control(func(fd uintptr) {
		if unix.Fstat(int(fd), &root) != nil || root.Mode&unix.S_IFMT != unix.S_IFDIR ||
			snapshotInode(root) != p.Directory {
			return
		}
		var err error
		marker, err = listedIdentity(int(fd), volumetree.ProjectMarker)
		matched = err == nil && marker.Mode&unix.S_IFMT == unix.S_IFREG &&
			snapshotInode(marker) == p.Marker
	})
	if err != nil || !matched {
		return none, errRootLoan
	}
	return treeAnchor{volume: f, root: root, marker: marker, bindings: bindings}, nil
}

type rootDelivery struct{ pendingLoan *loanState }
type loanState struct {
	loanSocket     *os.File
	loanEndpoint   *os.File
	relayMu        sync.Mutex
	relayReserved  bool
	loanAnchor     treeAnchor
	loanPacket     rootPacket
	loanExpected   rootExpectation
	loanSpent      atomic.Bool
	reportReserved atomic.Bool

	// Shared by all copies of the authenticated receiver result.
	verificationReserved atomic.Bool
}

func (a treeAnchor) packetFor(t migration.Transfer, role treeSide) rootPacket {
	targets := a.bindings.Targets()
	for i := range targets {
		targets[i] = "/" + targets[i]
	}
	return rootPacket{Version: rootProtocol, Role: role, Scope: t,
		Directory: snapshotInode(a.root), Marker: snapshotInode(a.marker), Targets: targets}
}

// Return only the peer socket for inheritance. Never pass the volume
// itself in ExtraFiles. The launcher owns that socket, and must defer
// abandonLoan on the sender even if Start or binding fails.
func (a treeAnchor) prepareLoan(t migration.Transfer, role treeSide) (rootDelivery, *os.File, error) {
	var none rootDelivery
	p := a.packetFor(t, role)
	if _, err := p.validatePacket(); err != nil || a.volume == nil {
		return none, nil, errRootLoan
	}
	wire, err := json.Marshal(p)
	if err != nil || len(wire) > maxRootPacket {
		return none, nil, errRootLoan
	}
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return none, nil, errRootLoan
	}
	sender, receiver := pair[0], pair[1]
	// Reserve capacity on this private socket only. Verify the effective
	// value since the kernel may clamp the request to a host limit.
	room, err := unix.GetsockoptInt(sender, unix.SOL_SOCKET, unix.SO_SNDBUF)
	if err == nil && room < len(wire)+rootPacketOverhead {
		if unix.SetsockoptInt(sender, unix.SOL_SOCKET, unix.SO_SNDBUF, maxRootPacket) == nil {
			room, err = unix.GetsockoptInt(sender, unix.SOL_SOCKET, unix.SO_SNDBUF)
		}
	}
	if err != nil || room < len(wire)+rootPacketOverhead {
		_ = unix.Close(sender)
		_ = unix.Close(receiver)
		return none, nil, errRootLoan
	}
	caller := os.NewFile(uintptr(sender), "root sender")
	loader := os.NewFile(uintptr(receiver), "root loader")
	state := &loanState{loanSocket: caller, loanEndpoint: loader, loanAnchor: a, loanPacket: p,
		loanExpected: rootExpectation{loanRole: role, loanDigest: sha256.Sum256(wire)}}
	return rootDelivery{pendingLoan: state}, loader, nil
}

func (d rootDelivery) abandonLoan() {
	l := d.pendingLoan
	if l != nil && l.loanSpent.CompareAndSwap(false, true) {
		_ = l.loanSocket.Close()
	}
}

// Evidence of kernel acceptance for one exact loan. It says nothing
// about receipt, exit status, drain, or the imported contents.
type submittedRoot struct{ submittedLoan *loanState }

// Use the same identity check before starting a child and at submission.
func (l *loanState) pinOriginal() (treeAnchor, error) {
	var none treeAnchor
	a, err := l.loanPacket.pinPacket(l.loanAnchor.volume)
	if err != nil || !sameObservation(a.root, l.loanAnchor.root) || !sameObservation(a.marker, l.loanAnchor.marker) {
		return none, errRootLoan
	}
	return a, nil
}

func (d rootDelivery) pinnedXFS() bool {
	l := d.pendingLoan
	if l == nil || l.loanSpent.Load() {
		return false
	}
	a, err := l.pinOriginal()
	if err != nil {
		return false
	}
	fd, err := duplicateMount(a.volume)
	if err != nil {
		return false
	}
	defer func() { _ = unix.Close(fd) }()
	var fs unix.Statfs_t
	return unix.Fstatfs(fd, &fs) == nil && fs.Type == unix.XFS_SUPER_MAGIC
}

// One nonblocking submission after the launch owner has checked the
// exact local authority. A foreign expectation cannot consume or close
// the real owner's loan. The first matching attempt spends it even on
// error. Recheck the original directory and marker observations.
func (d rootDelivery) submitLoan(want rootExpectation) (submittedRoot, error) {
	var none submittedRoot
	l := d.pendingLoan
	if l == nil || l.loanExpected != want || !l.loanSpent.CompareAndSwap(false, true) {
		return none, errRootLoan
	}
	defer func() { _ = l.loanSocket.Close() }()
	p := l.loanPacket
	a, err := l.pinOriginal()
	if err != nil {
		return none, errRootLoan
	}
	wire, err := json.Marshal(p)
	if err != nil || len(wire) > maxRootPacket || p.Role != want.loanRole || sha256.Sum256(wire) != want.loanDigest {
		return none, errRootLoan
	}
	socket, err := l.loanSocket.SyscallConn()
	if err != nil {
		return none, errRootLoan
	}
	root, err := a.volume.SyscallConn()
	if err != nil {
		return none, errRootLoan
	}
	sent := false
	err = root.Control(func(rootFD uintptr) {
		socketErr := socket.Control(func(fd uintptr) {
			rights := unix.UnixRights(int(rootFD))
			// EINTR means no bytes were submitted. Bound retries even
			// under a signal storm. Never repeat a short or ambiguous send.
			for range 4 {
				n, sendErr := unix.SendmsgN(int(fd), wire, rights, nil, unix.MSG_NOSIGNAL|unix.MSG_DONTWAIT)
				if sendErr == unix.EINTR && n <= 0 {
					continue
				}
				sent = sendErr == nil && n == len(wire)
				break
			}
		})
		sent = sent && socketErr == nil
	})
	if err != nil || !sent {
		return none, errRootLoan
	}
	return submittedRoot{submittedLoan: l}, nil
}

// The kernel can install multiple descriptors in a single rights message,
// even in a buffer sized with CmsgSpace(4) due to alignment padding.
// Account for every installed descriptor before checking packet data,
// truncation, or the caller's deadline. The kernel closes the excess
// rights which did not fit the control buffer.
func takeLoanDescriptor(control []byte) (*os.File, error) {
	messages, err := unix.ParseSocketControlMessage(control)
	if err != nil {
		return nil, errRootLoan
	}
	var files []int
	ok := len(messages) == 1
	for i := range messages {
		rights, err := unix.ParseUnixRights(&messages[i])
		if err != nil {
			ok = false
			continue
		}
		files = append(files, rights...)
	}
	if ok && len(files) == 1 {
		fd := files[0]
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if err == nil && flags&unix.FD_CLOEXEC != 0 {
			return os.NewFile(uintptr(fd), "loaned root"), nil
		}
	}
	for _, fd := range files {
		_ = unix.Close(fd)
	}
	return nil, errRootLoan
}

// Consume the inherited endpoint exactly once. Only an exact message on
// that endpoint can produce a local tree. A timeout or malformed packet
// never returns a partial observation or a live descriptor.
func receiveLoan(socket *os.File, want rootExpectation, by time.Time) (treeAnchor, migration.Transfer, error) {
	var none treeAnchor
	var empty migration.Transfer
	if socket == nil {
		return none, empty, errRootLoan
	}
	defer func() { _ = socket.Close() }()
	if (want.loanRole != stoppedTree && want.loanRole != stagedTree) || want.loanDigest == [sha256.Size]byte{} ||
		!time.Now().Before(by) || socket.SetReadDeadline(by) != nil {
		return none, empty, errRootLoan
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return none, empty, errRootLoan
	}
	wire := make([]byte, maxRootPacket)
	defer clear(wire)
	control := make([]byte, unix.CmsgSpace(4))
	var n, length, flags int
	var readErr error
	err = raw.Read(func(fd uintptr) bool {
		for range 4 {
			n, length, flags, _, readErr = unix.Recvmsg(int(fd), wire, control, unix.MSG_CMSG_CLOEXEC|unix.MSG_DONTWAIT)
			if readErr != unix.EINTR || !time.Now().Before(by) {
				break
			}
		}
		return readErr != unix.EAGAIN
	})
	if err != nil || readErr != nil {
		return none, empty, errRootLoan
	}
	file, err := takeLoanDescriptor(control[:length])
	if err != nil {
		return none, empty, errRootLoan
	}
	keep := false
	defer func() {
		if !keep {
			_ = file.Close()
		}
	}()
	if flags&(unix.MSG_CTRUNC|unix.MSG_TRUNC) != 0 || n <= 0 || n > len(wire) || sha256.Sum256(wire[:n]) != want.loanDigest {
		return none, empty, errRootLoan
	}
	var packet rootPacket
	if json.Unmarshal(wire[:n], &packet) != nil || packet.Role != want.loanRole {
		return none, empty, errRootLoan
	}
	canonical, err := json.Marshal(packet)
	if err != nil || !bytes.Equal(wire[:n], canonical) {
		return none, empty, errRootLoan
	}
	a, err := packet.pinPacket(file)
	if err != nil || !time.Now().Before(by) {
		return none, empty, errRootLoan
	}
	keep = true
	return a, packet.Scope, nil
}
