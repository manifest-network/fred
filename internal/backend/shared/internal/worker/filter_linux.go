package worker

import (
	"math"
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Only a sealed descriptor table on the original locked thread can
// reach the filter. No caller provides a program, mode, role or flags.
type filteredView struct{ filteredStreams sealedView }

func (v sealedView) restrictSyscalls() (filteredView, error) {
	var none filteredView
	l := v.sealedThread
	if !v.sealedStreams() || !l.filterSpent.CompareAndSwap(false, true) {
		return none, errIsolation
	}
	program := workerProgram(l.receivedRoot.loaderCommitment.loanRole)
	if len(program) == 0 || len(program) > math.MaxUint16 {
		return none, errIsolation
	}
	// Only the calling thread execs. Do not change any sibling's
	// credentials, descriptor table or syscall policy.
	filter := unix.SockFprog{Len: uint16(len(program)), Filter: &program[0]}
	result, _, errno := unix.RawSyscall(unix.SYS_SECCOMP, unix.SECCOMP_SET_MODE_FILTER, 0,
		uintptr(unsafe.Pointer(&filter))) // #nosec G103 -- kernel copies one bounded sock_fprog synchronously
	runtime.KeepAlive(program)
	if errno != 0 || result != 0 {
		return none, errIsolation
	}
	l.filterInstalled.Store(true)
	ready := filteredView{filteredStreams: v}
	if !ready.filteredOnThread() {
		l.filterInstalled.Store(false)
		return none, errIsolation
	}
	return ready, nil
}

// GET_SECCOMP alone could refer to a service manager's filter. A
// successful installation of our own program on this thread is also
// required. A later filter cannot relax an earlier restriction.
func (v filteredView) filteredOnThread() bool {
	s := v.filteredStreams
	if !s.sealedStreams() || !s.sealedThread.filterInstalled.Load() {
		return false
	}
	mode, err := unix.PrctlRetInt(unix.PR_GET_SECCOMP, 0, 0, 0, 0)
	return err == nil && mode == unix.SECCOMP_MODE_FILTER
}
