package worker

import (
	"crypto/sha256"
	"encoding/json"
	"os"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
)

// The supervisor retains the original volume descriptor. Only the
// directory size, link count and timestamps can change during import.
// Keep the mode and owners across both loans. pinPacket checks the full
// original marker snapshot and target set on the retained descriptor.
func (l *loanState) populatedAnchor() (treeAnchor, error) {
	var none treeAnchor
	if l == nil || !l.loanSpent.Load() || l.loanAnchor.volume == nil ||
		l.loanPacket.Role != stagedTree || l.loanExpected.loanRole != stagedTree {
		return none, errRootLoan
	}
	p := l.loanPacket
	raw, err := json.Marshal(p)
	if err != nil || len(raw) > maxRootPacket || sha256.Sum256(raw) != l.loanExpected.loanDigest ||
		p.Directory != snapshotInode(l.loanAnchor.root) || p.Marker != snapshotInode(l.loanAnchor.marker) {
		return none, errRootLoan
	}
	fd, err := duplicateMount(l.loanAnchor.volume)
	if err != nil {
		return none, errRootLoan
	}
	defer func() { _ = unix.Close(fd) }()
	var now unix.Stat_t
	if unix.Fstat(fd, &now) != nil || now.Dev != p.Directory.Device || now.Ino != p.Directory.Inode ||
		now.Mode != p.Directory.Mode || now.Uid != p.Directory.UID || now.Gid != p.Directory.GID || now.Nlink < 2 {
		return none, errRootLoan
	}
	p.Directory = snapshotInode(now)
	return p.pinPacket(l.loanAnchor.volume)
}

// A comparison input is neither a stopped-tree observation nor proof
// that any data arrived intact. Only the retained birth can authorize
// another process, after checking current ownership and an empty group.
type verificationInput struct {
	inputAnchor treeAnchor
	inputScope  migration.Transfer
	inputFile   *os.File
	inputDigest [sha256.Size]byte
}

func (d deliveredStage) sealVerification(c *loaderCommand) (verificationInput, error) {
	var none verificationInput
	w := d.destinationRun
	l := w.receivingLoan
	if c == nil || l == nil || l != c.commandLoan.pendingLoan || w.receivingLoader != c.privateCommand ||
		!l.hasRelay() || !l.loanSpent.Load() || l.loanPacket.Role != stagedTree {
		return none, errRootLoan
	}
	scope := l.loanPacket.Scope
	raw, err := d.authenticatedReport.ReadDelivery(w.receivingLink, c.privateCommand, scope)
	if err != nil {
		return none, errRootLoan
	}
	defer clear(raw)
	// Only the actual delivery may spend this attempt. Failures after
	// reservation leave the stage charged for recovery.
	if !l.verificationReserved.CompareAndSwap(false, true) {
		return none, errRootLoan
	}
	if _, err := parseDescription(scope, raw); err != nil {
		return none, errRootLoan
	}
	a, err := l.populatedAnchor()
	if err != nil {
		return none, errRootLoan
	}
	file, err := freezeDescription(raw)
	if err != nil {
		return none, errRootLoan
	}
	return verificationInput{inputAnchor: a, inputScope: scope, inputFile: file, inputDigest: sha256.Sum256(raw)}, nil
}

// The trusted reader has its own sealed descriptor and a digest fixed
// at creation. Authenticate those bytes before parsing any sparse ranges.
type verificationExpectation struct{ requiredTree comparisonDescription }

func readExpectation(file *os.File, digest [sha256.Size]byte, scope migration.Transfer) (verificationExpectation, error) {
	var none verificationExpectation
	if digest == [sha256.Size]byte{} || scope.Validate() != nil {
		return none, errRootLoan
	}
	raw, err := readFrozenDescription(file)
	if err != nil {
		return none, errRootLoan
	}
	defer clear(raw)
	if sha256.Sum256(raw) != digest {
		return none, errRootLoan
	}
	desc, err := parseDescription(scope, raw)
	if err != nil {
		return none, errRootLoan
	}
	return verificationExpectation{requiredTree: desc}, nil
}
