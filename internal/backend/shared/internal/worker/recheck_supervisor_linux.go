package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"runtime"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/util"
)

// The durable owner must recheck its exact active checkpoint, charge
// and storage pins. No command, result or descriptor crosses this call.
type readerCustody interface {
	CheckReaderClaim(context.Context, ReaderAttempt) (CheckedReaderClaim, error)
}

type localReader struct {
	activeAttempt *readerAttempt
	readerProof   ReaderClaim
	readerOwner   readerCustody
	readerAnchor  treeAnchor
	readerMarker  *os.File
}

// CheckReaderPins refuses an impossible device or file assignment
// before the journal is changed. It issues no authority. Repeat the
// complete check against the committed member just before creation.
func (d Device) CheckReaderPins(dir, marker *os.File, paths volumetree.Bindings, rootInode, markerInode uint64) error {
	_, err := d.anchorRecheck(dir, marker, paths, rootInode, markerInode)
	return err
}

// The storage owner retains these handles through the final check.
// Inspect only the fixed references in the daemon. The disposable
// reader alone walks the recorded data.
func (d Device) anchorRecheck(dir, marker *os.File, paths volumetree.Bindings, rootInode, markerInode uint64) (treeAnchor, error) {
	root, err := readReference(dir)
	if err != nil || root.Mode != unix.S_IFDIR|0700 || root.Nlink < 2 || root.Ino != rootInode ||
		d.Major == 0 || unix.Major(root.Dev) != d.Major || unix.Minor(root.Dev) != d.Minor ||
		len(paths.Targets()) == 0 {
		return treeAnchor{}, errRootLoan
	}
	id, err := readReference(marker)
	if err != nil || id.Dev != root.Dev || id.Ino != markerInode || id.Mode != unix.S_IFREG|0600 || id.Nlink != 1 {
		return treeAnchor{}, errRootLoan
	}
	return treeAnchor{volume: dir, root: root, marker: id, bindings: paths}, nil
}

func (g localReader) readerLive(ctx context.Context) bool {
	return liveDeadline(ctx) && liveDeadline(g.activeAttempt.readerInvocation) && leaseContextError(g.activeAttempt.originalReader.readerLease.ctx) == nil
}

// An omitted check, a reply from a prior callback or an answer for a
// different claim must fail before the next worker effect. No lease
// mutex crosses the call into the journal owner.
func (g localReader) confirmReader(ctx context.Context) error {
	c := &readerCheck{checkingReader: g.activeAttempt}
	defer c.checkEnded.Store(true)
	checked, err := g.readerOwner.CheckReaderClaim(ctx, ReaderAttempt{pendingReaderCheck: c})
	if err != nil {
		return err
	}
	if checked.answeredReaderCheck != c {
		return errRootLoan
	}
	return nil
}

func (g localReader) readerCurrent(ctx context.Context) error {
	if !g.readerLive(ctx) || !g.readerProof.readerActive(g.activeAttempt) {
		return errRootLoan
	}
	if err := g.confirmReader(ctx); err != nil {
		return err
	}
	anchor := g.readerAnchor
	root, err := readReference(anchor.volume)
	if err != nil || !sameObservation(anchor.root, root) {
		return errRootLoan
	}
	marker, err := readReference(g.readerMarker)
	if err != nil || !sameObservation(anchor.marker, marker) {
		return errRootLoan
	}
	if !g.readerProof.readerActive(g.activeAttempt) || !g.readerLive(ctx) {
		return errRootLoan
	}
	return nil
}

func (g localReader) readerCreationLocked(t *birthLease, r *readerCommand) error {
	a := g.activeAttempt
	b := a.originalReader
	if a.readerBirth != t || a.issuedRecheck != r || !a.ownsReaderLocked(b) {
		return ErrDomain
	}
	stamp, err := t.vacantBirthLocked()
	if err != nil || stamp != b.readerStamp {
		return ErrDomain
	}
	return t.checkSpawnLocked(r.readerExec, &r.readerPIDFD)
}

func (g localReader) prepareRecheck(ctx context.Context, group int) error {
	a := g.activeAttempt
	b := a.originalReader
	installed, err := b.readerLease.lockedRelease(stagedTree)
	if err != nil {
		return err
	}
	raw, err := b.activeRecord.encodeReaderRecord()
	if err != nil {
		return err
	}
	defer clear(raw)
	file, err := freezeDescription(raw)
	if err != nil {
		return err
	}
	loan, endpoint, err := g.readerAnchor.prepareLoan(b.activeRecord.Scope, stagedTree)
	if err != nil {
		_ = file.Close()
		return err
	}
	r := a.issuedRecheck
	r.readerLoan = loan
	r.readerInput = sha256.Sum256(raw)
	root := loan.pendingLoan.loanExpected.loanDigest
	r.readerExec = exec.CommandContext(ctx, "/proc/self/fd/5", "recheck", hex.EncodeToString(root[:]), hex.EncodeToString(r.readerInput[:])) //nolint:gosec // G204: fixed sealed executable, constant role and two SHA-256 hex digests
	return r.configureReader(ctx, installed, group, endpoint, file)
}

func (s birthSlot) recheckMember(ctx context.Context, g localReader, group int) error {
	if err := g.prepareRecheck(ctx, group); err != nil {
		return err
	}
	a := g.activeAttempt
	b := a.originalReader
	r := a.issuedRecheck
	defer r.discardReader()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := s.runReader(ctx, r, b.readerStamp, g); err != nil {
		return err
	}
	l := r.readerLoan.pendingLoan
	got, err := r.readerOutput.collectRecheck(l.loanExpected, r.readerInput)
	if err != nil || got.recordedDigest != b.activeRecord.TreeSHA256 {
		return errRootLoan
	}
	if err := g.readerCurrent(ctx); err != nil {
		return err
	}
	if _, err := l.pinOriginal(); err != nil {
		return errRootLoan
	}
	stamp, err := s.vacantBirth()
	if err != nil || stamp != b.readerStamp || !g.readerLive(ctx) {
		return ErrDomain
	}
	return nil
}

// Recheck spends the fresh claim before touching storage. Both the
// invocation and the idle lease can cancel the child. Direct checks
// still reject a stale parent when its cancellation callback runs late.
func (v ReaderClaim) Recheck(ctx context.Context, x Exclusive, owner readerCustody, dir, marker *os.File, paths volumetree.Bindings) (LocalMatch, error) {
	var none LocalMatch
	b := v.reservation
	if b == nil || b.readerLease == nil || x.activeBorrow == nil || x.activeBorrow.slot != b.readerLease ||
		util.IsNilInterface(owner) || !liveDeadline(ctx) {
		return none, ErrDomain
	}
	parent := b.readerLease.ctx
	if leaseContextError(parent) != nil {
		return none, ErrDomain
	}
	by, _ := ctx.Deadline()
	if earlier, ok := parent.Deadline(); ok && earlier.Before(by) {
		by = earlier
	}
	work, cancel := context.WithDeadline(ctx, by)
	defer cancel()
	var match LocalMatch
	err := func() error {
		detach := context.AfterFunc(parent, cancel)
		defer detach()
		return x.withBirth(b.activeRecord.Scope.Source.Intent.Destination, b.readerDevice, func(s birthSlot) error {
			a, group, err := s.reserveRecheck(ctx, b)
			if err != nil {
				return err
			}
			tree, err := b.readerDevice.anchorRecheck(dir, marker, paths, b.activeRecord.RootInode, b.activeRecord.MarkerInode)
			if err != nil {
				return err
			}
			g := localReader{activeAttempt: a, readerProof: v, readerOwner: owner, readerAnchor: tree, readerMarker: marker}
			if err := s.recheckMember(work, g, group); err != nil {
				return err
			}
			match = LocalMatch{matchedReader: a}
			return nil
		})
	}()
	if err != nil {
		return none, err
	}
	if !liveDeadline(ctx) || !liveDeadline(work) || leaseContextError(parent) != nil {
		return none, ErrDomain
	}
	return match, nil
}
