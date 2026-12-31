package worker

import (
	"os"
	"slices"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/migration"
)

// StageRoot records an empty stage under the original setup guard.
// The storage owner retains both files. No accessor lends a descriptor
// and the observations alone do not grant permission to use either.
type StageRoot struct{ stagedPins *pinnedStage }

type pinnedStage struct {
	pinnedScope     migration.Transfer
	initialTree     treeAnchor
	markerReference *os.File
}

func readReference(file *os.File) (unix.Stat_t, error) {
	var st unix.Stat_t
	if file == nil {
		return st, errRootLoan
	}
	raw, err := file.SyscallConn()
	if err != nil {
		return st, errRootLoan
	}
	ok := false
	err = raw.Control(func(fd uintptr) {
		flags, err := unix.FcntlInt(fd, unix.F_GETFL, 0)
		if err != nil || flags&(unix.O_ACCMODE|unix.O_PATH) != unix.O_RDONLY {
			return
		}
		flags, err = unix.FcntlInt(fd, unix.F_GETFD, 0)
		ok = err == nil && flags&unix.FD_CLOEXEC != 0 && unix.Fstat(int(fd), &st) == nil && st.Ino != 0
	})
	if err != nil || !ok {
		return unix.Stat_t{}, errRootLoan
	}
	return st, nil
}

// CaptureStage only accepts read handles before the first write. The
// Docker owner checks project assignment, quotas and allocator indexes.
// The transfer and device are independently bound to the worker lease.
func CaptureStage(t migration.Transfer, device uint64, dir, marker *os.File, paths volumetree.Bindings) (StageRoot, error) {
	var none StageRoot
	if t.Validate() != nil || device == 0 || dir == marker || len(paths.Targets()) == 0 {
		return none, errRootLoan
	}
	root, err := readReference(dir)
	if err != nil || root.Dev != device || root.Mode != unix.S_IFDIR|0o700 || root.Nlink != 2 {
		return none, errRootLoan
	}
	id, err := readReference(marker)
	if err != nil || id.Dev != device || id.Ino == root.Ino || id.Mode != unix.S_IFREG|0o600 || id.Nlink != 1 {
		return none, errRootLoan
	}
	a := treeAnchor{volume: dir, root: root, marker: id, bindings: paths}
	if !a.emptyStagePinned() {
		return none, errRootLoan
	}
	return StageRoot{stagedPins: &pinnedStage{pinnedScope: t, initialTree: a, markerReference: marker}}, nil
}

// CapturedInodes exposes only the identities from CaptureStage. It
// grants no access to either handle and makes no currentness claim.
func (p StageRoot) CapturedInodes() (root, marker uint64) {
	if p.stagedPins == nil {
		return 0, 0
	}
	tree := &p.stagedPins.initialTree
	return tree.root.Ino, tree.marker.Ino
}

func (a treeAnchor) emptyStagePinned() bool {
	fd, err := duplicateMount(a.volume)
	if err != nil {
		return false
	}
	defer func() { _ = unix.Close(fd) }()
	return a.onlyMarker(fd)
}

// The marker stays unchanged throughout. The root's timestamps and
// link count may change only between the writer and reader loans.
func (v *pinnedStage) stageHandles() (unix.Stat_t, error) {
	tree := v.initialTree
	id, err := readReference(v.markerReference)
	if err != nil || !sameObservation(tree.marker, id) {
		return unix.Stat_t{}, errRootLoan
	}
	root, err := readReference(tree.volume)
	if err != nil || !sameStageIdentity(tree.root, root) {
		return unix.Stat_t{}, errRootLoan
	}
	return root, nil
}

// The writer can populate the directory but cannot replace it, change
// its ownership or change its mode. Check the reader snapshot too.
func sameStageIdentity(initial, current unix.Stat_t) bool {
	return initial.Ino != 0 && current.Dev == initial.Dev && current.Ino == initial.Ino &&
		current.Mode == initial.Mode && current.Uid == initial.Uid && current.Gid == initial.Gid && current.Nlink >= 2
}

// The phase selects a mandatory storage check. It grants no authority.
// Only a consumed, authenticated delivery can enter verification.
type StagePhase uint8

const (
	StageEmpty StagePhase = iota + 1
	StageDelivered
)

// Match both the command's loan and its wire commitment. Another
// open file for the same inode cannot replace the captured handle.
func (tree treeAnchor) matchesAttachment(l *loanState, t migration.Transfer, role treeSide) bool {
	if l == nil || tree.volume == nil || l.loanAnchor.volume != tree.volume ||
		!sameObservation(tree.root, l.loanAnchor.root) || !sameObservation(tree.marker, l.loanAnchor.marker) ||
		!slices.Equal(tree.bindings.Targets(), l.loanAnchor.bindings.Targets()) {
		return false
	}
	want, packet := tree.packetFor(t, role), l.loanPacket
	return packet.Version == want.Version && packet.Scope == want.Scope && packet.Role == want.Role &&
		packet.Directory == want.Directory && packet.Marker == want.Marker && slices.Equal(packet.Targets, want.Targets)
}

// PhaseAt checks the command's own immutable root commitment. Merely
// closing the socket also spends a loan. Verification additionally
// requires the reservation made after reading the authenticated report.
func (p StageRoot) PhaseAt(a LaunchAttempt, t migration.Transfer) (StagePhase, error) {
	v, c := p.stagedPins, a.checkingCommand
	if v == nil || c == nil || v.pinnedScope != t || t.Validate() != nil {
		return 0, errRootLoan
	}
	l := c.commandLoan.pendingLoan
	tree := v.initialTree
	if !tree.matchesAttachment(l, t, stagedTree) {
		return 0, errRootLoan
	}
	root, err := v.stageHandles()
	if err != nil {
		return 0, err
	}
	if !l.loanSpent.Load() && !l.verificationReserved.Load() && sameObservation(tree.root, root) {
		return StageEmpty, nil
	}
	if l.loanSpent.Load() && l.verificationReserved.Load() {
		return StageDelivered, nil
	}
	return 0, errRootLoan
}
