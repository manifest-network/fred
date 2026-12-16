package worker

import "golang.org/x/sys/unix"

// A reduced view still owes descriptor sealing and a syscall filter.
// It carries the same loader, role and transfer as the mounted view.
type reducedView struct{ reducedThread *isolatedThread }

// The v3 ABI always copies TWO 32-bit words, even though all capabilities
// used here fit in the lower one. Keep the upper word in every comparison.
type capabilitySets [2]unix.CapUserData

const (
	exportRights = 1 << unix.CAP_DAC_OVERRIDE
	importRights = exportRights | 1<<unix.CAP_CHOWN | 1<<unix.CAP_FOWNER | 1<<unix.CAP_FSETID
	loaderRights = importRights | 1<<unix.CAP_SYS_ADMIN
)

func (side treeSide) dataRights() uint32 {
	switch side {
	case stoppedTree:
		return exportRights
	case stagedTree:
		return importRights
	default:
		return 0
	}
}

func callingRights() (capabilitySets, error) {
	header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var caps capabilitySets
	if unix.Capget(&header, &caps[0]) != nil || header.Version != unix.LINUX_CAPABILITY_VERSION_3 {
		return capabilitySets{}, errIsolation
	}
	return caps, nil
}

func (c capabilitySets) bootstrapFor(side treeSide) bool {
	required := side.dataRights()
	mask := c[0].Effective
	return required != 0 && mask&^uint32(loaderRights) == 0 &&
		mask&(required|1<<unix.CAP_SYS_ADMIN) == required|1<<unix.CAP_SYS_ADMIN &&
		c == (capabilitySets{{Effective: mask, Permitted: mask, Inheritable: mask}})
}

// Only a dedicated non-root service credential can cross this boundary.
// Refuse saved root IDs and every supplementary group.
func serviceCredential() bool {
	uid, euid, suid := unix.Getresuid()
	gid, egid, sgid := unix.Getresgid()
	if uid <= 0 || uid != euid || uid != suid || gid <= 0 || gid != egid || gid != sgid {
		return false
	}
	supplementary, err := unix.Getgroups()
	return err == nil && len(supplementary) == 0
}

// Linux reserves -1 as an invalid ID. These two calls return the
// previous filesystem IDs without changing them. Probe on the locked
// thread before installing the filter, which denies both syscalls.
func matchingFilesystemIDs() bool {
	uid, uerr := unix.SetfsuidRetUid(-1)
	gid, gerr := unix.SetfsgidRetGid(-1)
	return uerr == nil && gerr == nil && uid == unix.Geteuid() && gid == unix.Getegid()
}

func (l *isolatedThread) stillMounted() bool {
	return l != nil && unix.Getpid() == 1 && unix.Gettid() == l.loaderTID &&
		l.viewSpent.Load() && l.viewMounted.Load() && l.receivedRoot != nil && l.receivedRoot.loaderTransfer.Validate() == nil
}

// Never raise a capability. Linux lowers the ambient set on losing the
// corresponding permitted or inheritable bit. Verify the exact surviving
// sets rather than assuming that the syscall succeeded or that the
// effective set describes what the next executable will receive.
func (v mountedView) reducePrivileges() (reducedView, error) {
	var none reducedView
	l := v.viewThread
	if !l.stillMounted() || !l.reductionSpent.CompareAndSwap(false, true) || !serviceCredential() || !matchingFilesystemIDs() {
		return none, errIsolation
	}
	side := l.receivedRoot.loaderCommitment.loanRole
	before, err := callingRights()
	if err != nil || !before.bootstrapFor(side) || !ambientIncludes(side.dataRights()) {
		return none, errIsolation
	}
	mask := side.dataRights()
	after := capabilitySets{{Effective: mask, Permitted: mask, Inheritable: mask}}
	header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	if unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != nil ||
		unix.Capset(&header, &after[0]) != nil || !l.readReducedRights() || !matchingFilesystemIDs() {
		return none, errIsolation
	}
	l.rightsReduced.Store(true)
	return reducedView{reducedThread: l}, nil
}

// Recheck on the executing thread. The ambient set is a subset of both
// permitted and inheritable. Once those are exact, only the required
// ambient bits can remain.
func (l *isolatedThread) restrictedRights() bool {
	return l != nil && l.rightsReduced.Load() && l.readReducedRights()
}

// The filesystem ID probes are only permitted before the filter.
// Later callers require proof of the complete successful transition.
func (l *isolatedThread) readReducedRights() bool {
	if !l.stillMounted() || !l.reductionSpent.Load() || !serviceCredential() {
		return false
	}
	locked, err := unix.PrctlRetInt(unix.PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0)
	if err != nil || locked != 1 {
		return false
	}
	mask := l.receivedRoot.loaderCommitment.loanRole.dataRights()
	actual, err := callingRights()
	if err != nil || mask == 0 || actual != (capabilitySets{{Effective: mask, Permitted: mask, Inheritable: mask}}) {
		return false
	}
	return ambientIncludes(mask)
}

func ambientIncludes(mask uint32) bool {
	for bit := range 32 {
		if mask&(1<<bit) != 0 {
			set, err := unix.PrctlRetInt(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_IS_SET, uintptr(bit), 0, 0)
			if err != nil || set != 1 {
				return false
			}
		}
	}
	return true
}
