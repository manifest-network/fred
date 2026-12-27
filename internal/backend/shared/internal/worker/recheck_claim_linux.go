package worker

import (
	"context"
	"crypto/sha256"
	"math"
	"sync/atomic"

	"github.com/manifest-network/fred/internal/migration"
)

// ReaderRecord describes an active journal checkpoint, including the
// checksum written when the original idle lock was held. It cannot
// authorize a launch. Recovery of an old checkpoint is drain-only.
type ReaderRecord struct {
	Scope                  migration.Transfer
	CheckpointSHA256       [sha256.Size]byte
	RootInode, MarkerInode uint64
	TreeSHA256             [sha256.Size]byte
}

func (v ReaderRecord) encodeReaderRecord() ([]byte, error) {
	input := recheckInput{recheckClaim: v.CheckpointSHA256, recheckRoot: v.RootInode,
		recheckMarker: v.MarkerInode, recheckTree: v.TreeSHA256}
	return input.encodeRecheck(v.Scope)
}

// ReaderClaim is local to the invocation that just committed the hold.
// All copies share one attempt, including a failed preparation. A new
// opening of the same cgroup cannot use this reservation.
type ReaderClaim struct{ reservation *readerReservation }
type readerReservation struct {
	readerLease  *lease
	readerDevice Device
	readerStamp  string
	activeRecord ReaderRecord
	spentReader  *readerAttempt // guarded by readerLease.mu
}

// ReaderAttempt identifies one custody callback. The underlying reader
// can span several checks, but its creation, submission and completion
// each need a fresh answer from the journal owner.
type ReaderAttempt struct{ pendingReaderCheck *readerCheck }
type readerCheck struct {
	checkingReader *readerAttempt
	checkEnded     atomic.Bool
}

// CheckedReaderClaim can only answer the callback that issued the
// attempt. It cannot establish vacancy or authorize a later callback.
type CheckedReaderClaim struct{ answeredReaderCheck *readerCheck }

type readerAttempt struct {
	originalReader   *readerReservation
	readerInvocation context.Context
	readerBirth      *birthLease
	issuedRecheck    *readerCommand
}

// LocalMatch is a read-only observation under this lock. It is neither
// an authenticated delivery nor authority to write a journal receipt.
type LocalMatch struct{ matchedReader *readerAttempt }

func (i Idle) ReserveRecheck(record ReaderRecord, device Device) (ReaderClaim, string, error) {
	if _, err := record.encodeReaderRecord(); err != nil {
		return ReaderClaim{}, "", err
	}
	stamp, err := i.Check(record.Scope.Source.Intent.Destination, device)
	if err != nil || stamp == "" {
		return ReaderClaim{}, "", ErrDomain
	}
	b := &readerReservation{readerLease: i.idleLease, readerDevice: device, readerStamp: stamp, activeRecord: record}
	return ReaderClaim{reservation: b}, stamp, nil
}

// Commit both sides of this binding under the same lock as vacancy.
// No loader command may precede or follow this read-only operation.
func (s birthSlot) reserveRecheck(ctx context.Context, b *readerReservation) (*readerAttempt, int, error) {
	t := s.retainedBirth
	if b == nil || b.readerLease == nil || t == nil || t.birthOwner.slot != b.readerLease ||
		t.birthPeer != b.activeRecord.Scope.Source.Intent.Destination || t.birthDevice != b.readerDevice {
		return nil, 0, ErrDomain
	}
	l := b.readerLease
	l.mu.Lock()
	defer l.mu.Unlock()
	if !liveDeadline(ctx) || b.spentReader != nil || t.issuedCommand != nil || t.issuedReader != nil {
		return nil, 0, ErrDomain
	}
	stamp, err := t.vacantBirthLocked()
	if err != nil || stamp == "" || stamp != b.readerStamp {
		return nil, 0, ErrDomain
	}
	fd := l.directory.Fd()
	if fd < 3 || fd > math.MaxInt32 {
		return nil, 0, ErrDomain
	}
	r := &readerCommand{readerPIDFD: -1}
	a := &readerAttempt{originalReader: b, readerInvocation: ctx, readerBirth: t, issuedRecheck: r}
	b.spentReader = a
	l.latestReader = a
	t.issuedReader = r
	return a, int(fd), nil
}

func (a *readerAttempt) ownsReaderLocked(b *readerReservation) bool {
	return a != nil && a.originalReader == b && b.spentReader == a && b.readerLease.latestReader == a &&
		a.readerBirth != nil &&
		a.readerBirth.birthOwner.slot == b.readerLease && a.readerBirth.issuedCommand == nil &&
		a.issuedRecheck != nil && a.readerBirth.issuedReader == a.issuedRecheck
}

// CheckReaderAttempt compares the owner's exact journal reservation,
// record, device and group with this invocation. The owner still owes its
// own live journal and storage checks. A zero answer always refuses.
func (v ReaderClaim) CheckReaderAttempt(a ReaderAttempt, record ReaderRecord, device Device, stamp string) (CheckedReaderClaim, error) {
	b, c := v.reservation, a.pendingReaderCheck
	if b == nil || c == nil || record != b.activeRecord || device != b.readerDevice || stamp != b.readerStamp ||
		c.checkEnded.Load() || !v.readerActive(c.checkingReader) || c.checkEnded.Load() {
		return CheckedReaderClaim{}, ErrDomain
	}
	return CheckedReaderClaim{answeredReaderCheck: c}, nil
}

func (v ReaderClaim) readerActive(p *readerAttempt) bool {
	b := v.reservation
	if b == nil || b.readerLease == nil {
		return false
	}
	l := b.readerLease
	l.mu.Lock()
	defer l.mu.Unlock()
	return p.ownsReaderLocked(b) && p.readerBirth.currentBirthLocked() == nil && l.owner.stamp == b.readerStamp &&
		leaseContextError(l.ctx) == nil && liveDeadline(p.readerInvocation)
}

// CheckLocalMatch is only valid after joining the borrow, before
// releasing the original idle lock and retiring the recorded hold.
func (v ReaderClaim) CheckLocalMatch(i Idle, match LocalMatch, record ReaderRecord, device Device) (string, error) {
	b := v.reservation
	if b == nil || b.readerLease == nil || i.idleLease != b.readerLease || record != b.activeRecord || device != b.readerDevice {
		return "", ErrDomain
	}
	l := b.readerLease
	l.mu.Lock()
	defer l.mu.Unlock()
	if !match.matchedReader.ownsReaderLocked(b) || l.checkLocked(record.Scope.Source.Intent.Destination, device, nil) != nil ||
		l.owner.stamp != b.readerStamp || !liveDeadline(match.matchedReader.readerInvocation) {
		return "", ErrDomain
	}
	return b.readerStamp, nil
}
