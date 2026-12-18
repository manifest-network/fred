package worker

import (
	"os"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/migration"
)

// SourceRoot holds a stopped source observation under one storage
// reservation. Neither a copy nor an inode number conveys an open
// file to the caller. The storage owner closes both original files.
type SourceRoot struct{ sourcePins *pinnedSource }
type pinnedSource struct {
	sourceScope     migration.Transfer
	sourceAnchor    treeAnchor
	sourceReference *os.File
}

// CaptureSource reads metadata only. The XFS owner checks project,
// quota, writer exclusion and mount provenance. Inspection of tenant
// data belongs exclusively to the isolated loader.
func CaptureSource(t migration.Transfer, device uint64, dir, marker *os.File, paths volumetree.Bindings) (SourceRoot, error) {
	var none SourceRoot
	if t.Validate() != nil || device == 0 || dir == marker || len(paths.Targets()) == 0 {
		return none, errRootLoan
	}
	root, err := readReference(dir)
	if err != nil || root.Dev != device || root.Mode&unix.S_IFMT != unix.S_IFDIR || root.Nlink < 2 {
		return none, errRootLoan
	}
	id, err := readReference(marker)
	if err != nil || id.Dev != device || id.Ino == root.Ino || id.Mode != unix.S_IFREG|0600 || id.Nlink != 1 {
		return none, errRootLoan
	}
	tree := treeAnchor{volume: dir, root: root, marker: id, bindings: paths}
	if _, err := tree.packetFor(t, stoppedTree).pinPacket(dir); err != nil {
		return none, errRootLoan
	}
	return SourceRoot{sourcePins: &pinnedSource{sourceScope: t, sourceAnchor: tree, sourceReference: marker}}, nil
}

// CheckSource accepts only the original, unchanged, unspent sender
// loan. A populated receiver may change across delivery. A stopped
// source has no such transition.
func (p SourceRoot) CheckSource(a LaunchAttempt, t migration.Transfer) error {
	c := a.checkingCommand
	if c == nil {
		return errRootLoan
	}
	l := c.commandLoan.pendingLoan
	if l == nil || l.loanSpent.Load() || p.sourcePins.checkSourceLoan(l, t) != nil || l.loanSpent.Load() {
		return errRootLoan
	}
	return nil
}

// An unchanged source must still name the same files on both sides of
// dispatch. Only the phase-specific callers can admit an unspent loan
// or a successfully published one.
func (v *pinnedSource) checkSourceLoan(l *loanState, t migration.Transfer) error {
	if v == nil || l == nil || v.sourceScope != t || t.Validate() != nil ||
		!v.sourceAnchor.matchesAttachment(l, t, stoppedTree) || l.verificationReserved.Load() {
		return errRootLoan
	}
	if err := v.checkSourceHandles(); err != nil {
		return err
	}
	_, err := l.pinOriginal()
	return err
}

// Check both originals even when the root still contains an unchanged
// marker at its expected name. A closed handle ends this reservation.
func (v *pinnedSource) checkSourceHandles() error {
	tree := v.sourceAnchor
	id, err := readReference(v.sourceReference)
	if err != nil || !sameObservation(id, tree.marker) {
		return errRootLoan
	}
	dir, err := readReference(tree.volume)
	if err != nil || !sameObservation(dir, tree.root) {
		return errRootLoan
	}
	return nil
}
