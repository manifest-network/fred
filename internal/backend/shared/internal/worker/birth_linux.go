package worker

import (
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
)

// A birth slot retains a single borrow for one launch attempt. It
// establishes local containment only. A separate custody and session
// check must admit each effect, including submission of the root.
type birthSlot struct{ retainedBirth *birthLease }

type birthLease struct {
	birthOwner    *borrow
	birthPeer     migration.Peer
	birthDevice   Device
	returned      chan struct{}
	issuedCommand *loaderCommand
	issuedReader  *readerCommand
}

func (x Exclusive) withBirth(local migration.Peer, device Device, run func(birthSlot) error) error {
	b := x.activeBorrow
	if b == nil || run == nil {
		return ErrDomain
	}
	l := b.slot
	l.mu.Lock()
	if err := l.checkLocked(local, device, b); err != nil {
		l.mu.Unlock()
		return err
	}
	t := &birthLease{birthOwner: b, birthPeer: local, birthDevice: device, returned: make(chan struct{})}
	b.birth = t
	l.mu.Unlock()
	defer t.finishBirth()
	return run(birthSlot{retainedBirth: t})
}

func (t *birthLease) finishBirth() {
	l := t.birthOwner.slot
	l.mu.Lock()
	defer l.mu.Unlock()
	close(t.returned)
}

// A copied slot never becomes current again, even if the same idle
// lease later acquires another borrower for the same peer.
func (t *birthLease) currentBirthLocked() error {
	select {
	case <-t.returned:
		return ErrDomain
	default:
	}
	b := t.birthOwner
	l := b.slot
	if b.birth != t {
		return ErrDomain
	}
	if err := l.boundLocked(t.birthPeer, t.birthDevice, b); err != nil {
		return err
	}
	if !leafDomain(readControl(l.directory, "cgroup.stat")) {
		return ErrDomain
	}
	return nil
}

func leafDomain(report string) bool {
	found := false
	for line := range strings.SplitSeq(report, "\n") {
		if strings.HasPrefix(line, "nr_descendants") {
			if found || line != "nr_descendants 0" {
				return false
			}
			found = true
		}
	}
	return found
}

// Hold the lease mutex from this check through Start. It serializes
// finishBirth and descriptor close with the kernel's use of CgroupFD.
// A saved number can otherwise name a different group by creation time.
func (t *birthLease) checkCreationLocked(c *loaderCommand, r *readerCommand) error {
	if c == nil || c.commandBirth != t || t.issuedCommand != c || !c.creationSpent || t.issuedReader != r {
		return ErrDomain
	}
	stamp, err := t.vacantBirthLocked()
	if err != nil || stamp == "" || stamp != c.commandStamp {
		return ErrDomain
	}
	cmd, pidfd := c.privateCommand, &c.parentPIDFD
	if r != nil {
		cmd, pidfd = r.readerExec, &r.readerPIDFD
	}
	return t.checkSpawnLocked(cmd, pidfd)
}

// The caller establishes which command this birth issued. Keep the
// directory and the pidfd destination fixed until the kernel returns.
func (t *birthLease) checkSpawnLocked(cmd *exec.Cmd, pidfd *int) error {
	if cmd == nil || cmd.SysProcAttr == nil || cmd.Process != nil || cmd.ProcessState != nil {
		return ErrDomain
	}
	attr := cmd.SysProcAttr
	if !attr.UseCgroupFD || attr.CgroupFD < 3 || uintptr(attr.CgroupFD) != t.birthOwner.slot.directory.Fd() ||
		attr.PidFD != pidfd || *pidfd != -1 {
		return ErrDomain
	}
	return nil
}

func (s birthSlot) vacantBirth() (string, error) {
	t := s.retainedBirth
	if t == nil {
		return "", ErrDomain
	}
	l := t.birthOwner.slot
	l.mu.Lock()
	defer l.mu.Unlock()
	return t.vacantBirthLocked()
}

func (t *birthLease) vacantBirthLocked() (string, error) {
	if err := t.currentBirthLocked(); err != nil {
		return "", err
	}
	l := t.birthOwner.slot
	if err := emptyDomain(readControl(l.directory, "cgroup.events")); err != nil {
		return "", err
	}
	if err := leaseContextError(l.ctx); err != nil {
		return "", err
	}
	return l.owner.stamp, nil
}

// The supervisor owns the pidfd returned by clone until the command is
// handed to the sole Wait owner. Neither a PID nor a populated group
// can act as the child's identity on its own.
type loaderProcess struct {
	bornUnder   *birthLease
	loaderPID   int
	loaderPIDFD *os.File
}

// A positive observation is local to the instant before submission.
// The private socket still fixes the recipient if the child exits.
func (s birthSlot) occupiedBirth(child loaderProcess) (string, error) {
	t := s.retainedBirth
	if t == nil || child.bornUnder != t || child.loaderPID <= 1 || child.loaderPIDFD == nil {
		return "", ErrDomain
	}
	l := t.birthOwner.slot
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := t.currentBirthLocked(); err != nil {
		return "", err
	}
	if emptyDomain(readControl(l.directory, "cgroup.events")) != ErrOccupied ||
		readControl(l.directory, "cgroup.procs") != strconv.Itoa(child.loaderPID) || !child.liveLoader() {
		return "", ErrDomain
	}
	if err := leaseContextError(l.ctx); err != nil {
		return "", err
	}
	return l.owner.stamp, nil
}

// Keep a reference through fdinfo, the non-reaping child check and
// poll. Refuse PID namespace mismatches, stopped or exited children,
// ordinary files, closed descriptors and every ambiguous observation.
func (child loaderProcess) liveLoader() bool {
	if child.loaderPID <= 1 || child.loaderPIDFD == nil {
		return false
	}
	raw, err := child.loaderPIDFD.SyscallConn()
	if err != nil {
		return false
	}
	info, err := unix.Open("/proc/self/fdinfo", readDirectory, 0)
	if err != nil {
		return false
	}
	dir := os.NewFile(uintptr(info), "process identities")
	defer func() { _ = dir.Close() }()
	var fs unix.Statfs_t
	if unix.Fstatfs(info, &fs) != nil || fs.Type != unix.PROC_SUPER_MAGIC {
		return false
	}
	live := false
	err = raw.Control(func(fd uintptr) {
		if fd < 3 || fd > math.MaxInt32 || !processNumber(readControl(dir, strconv.Itoa(int(fd))), child.loaderPID) {
			return
		}
		var outcome unix.Siginfo
		if unix.Waitid(unix.P_PIDFD, int(fd), &outcome, unix.WEXITED|unix.WSTOPPED|unix.WNOHANG|unix.WNOWAIT, nil) != nil || outcome.Signo != 0 {
			return
		}
		poll := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		n, err := unix.Poll(poll, 0)
		live = err == nil && n == 0 && poll[0].Revents == 0
	})
	return err == nil && live
}

func processNumber(report string, pid int) bool {
	if pid <= 1 {
		return false
	}
	found := false
	for line := range strings.SplitSeq(report, "\n") {
		if strings.HasPrefix(line, "Pid:") {
			if found || line != "Pid:\t"+strconv.Itoa(pid) {
				return false
			}
			found = true
		}
	}
	return found
}
