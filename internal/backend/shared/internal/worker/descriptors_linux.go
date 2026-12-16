package worker

import (
	"math"

	"golang.org/x/sys/unix"
)

// Only this thread can hand its private descriptor table to exec. These
// identities name the original anonymous pipes, independent of which
// slots each side passes across exec. There is no method to extract an FD.
type sealedView struct {
	sealedThread              *isolatedThread
	sealedInput, sealedOutput pipeIdentity
}

type pipeIdentity struct {
	pipeDevice uint64
	pipeInode  uint64
}

// Validate both the underlying object and the access mode of the actual
// descriptor. The loader receives blocking pipes and a write-only null
// diagnostic sink. A tty, file, named FIFO, socket or log won't do.
// The private launcher must create and control both byte pipes. A read
// end cannot reveal O_DIRECT on its peer's open file description.
func streamMode(slot uintptr, mode int) bool {
	flags, err := unix.FcntlInt(slot, unix.F_GETFL, 0)
	if err != nil || flags&(unix.O_PATH|unix.O_NONBLOCK|unix.O_DIRECT|unix.O_ASYNC|unix.O_ACCMODE) != mode {
		return false
	}
	fdFlags, err := unix.FcntlInt(slot, unix.F_GETFD, 0)
	return err == nil && fdFlags == 0
}

func pipeSlot(slot uintptr, mode int) pipeIdentity {
	var st unix.Stat_t
	var fs unix.Statfs_t
	if !streamMode(slot, mode) || unix.Fstat(int(slot), &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFIFO ||
		st.Dev == 0 || st.Ino == 0 || unix.Fstatfs(int(slot), &fs) != nil || fs.Type != unix.PIPEFS_MAGIC {
		return pipeIdentity{}
	}
	return pipeIdentity{pipeDevice: st.Dev, pipeInode: st.Ino}
}

func nullSlot(slot uintptr) bool { return nullDevice(slot, unix.O_WRONLY) }

func nullDevice(slot uintptr, mode int) bool {
	var st unix.Stat_t
	return streamMode(slot, mode) && unix.Fstat(int(slot), &st) == nil &&
		st.Mode&unix.S_IFMT == unix.S_IFCHR && st.Rdev == unix.Mkdev(1, 3)
}

func vacantSlot(slot uintptr) bool {
	_, err := unix.FcntlInt(slot, unix.F_GETFD, 0)
	return err == unix.EBADF
}

// Unshare the descriptor table and mark every nonstandard slot for
// closure across exec in the same syscall. A late open by another Go
// thread cannot be inherited. Never close the runtime's polling FDs in
// place. The loan and image must have been closed before sealing.
func (r reducedView) sealStreams() (sealedView, error) {
	var none sealedView
	l := r.reducedThread
	if !l.restrictedRights() || !l.sealSpent.CompareAndSwap(false, true) {
		return none, errIsolation
	}
	if unix.CloseRange(3, math.MaxUint32, unix.CLOSE_RANGE_UNSHARE|unix.CLOSE_RANGE_CLOEXEC) != nil ||
		!vacantSlot(3) || !vacantSlot(4) || !nullSlot(2) {
		return none, errIsolation
	}
	in, out := pipeSlot(0, unix.O_RDONLY), pipeSlot(1, unix.O_WRONLY)
	if in == (pipeIdentity{}) || out == (pipeIdentity{}) || in == out {
		return none, errIsolation
	}
	switch l.receivedRoot.loaderCommitment.loanRole {
	case stoppedTree:
		// The sender speaks directly on stdin and stdout.
	case stagedTree:
		// Only the client's fixed helper speaks to the relay. Keep
		// diagnostics and incidental output out of the protocol. All
		// three standard streams are write-only sinks. A read on
		// slot zero must fail, never consume relay input.
		if unix.Dup3(0, 3, 0) != nil || unix.Dup3(1, 4, 0) != nil ||
			unix.Dup3(2, 0, 0) != nil || unix.Dup3(2, 1, 0) != nil {
			return none, errIsolation
		}
	default:
		return none, errIsolation
	}
	view := sealedView{sealedThread: l, sealedInput: in, sealedOutput: out}
	if !view.sealedStreams() {
		return none, errIsolation
	}
	return view, nil
}

func (v sealedView) sealedStreams() bool {
	l := v.sealedThread
	if !l.restrictedRights() || !l.sealSpent.Load() || !nullSlot(2) ||
		v.sealedInput == (pipeIdentity{}) || v.sealedOutput == (pipeIdentity{}) || v.sealedInput == v.sealedOutput {
		return false
	}
	switch l.receivedRoot.loaderCommitment.loanRole {
	case stoppedTree:
		return vacantSlot(3) && vacantSlot(4) && pipeSlot(0, unix.O_RDONLY) == v.sealedInput && pipeSlot(1, unix.O_WRONLY) == v.sealedOutput
	case stagedTree:
		return nullSlot(0) && nullSlot(1) && pipeSlot(3, unix.O_RDONLY) == v.sealedInput && pipeSlot(4, unix.O_WRONLY) == v.sealedOutput
	default:
		return false
	}
}
