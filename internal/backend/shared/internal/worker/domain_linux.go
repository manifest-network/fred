package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

var (
	ErrDomain   = errors.New("cannot verify migration worker domain")
	ErrOccupied = errors.New("migration worker domain in use")
)

// Domain pins a local administrative assignment. Only the transfer owner
// can bind it to an actual host and volume. A stamp is a comparison value,
// never proof of emptiness or authorization to launch.
type Domain struct{ assigned *assignment }
type assignment struct {
	boundRelease *domainRelease
	local        migration.Peer
	policy       Policy
	stamp        string
}

// Idle is valid only within WithIdle. All copies are revoked on return.
type Idle struct{ idleLease *lease }
type lease struct {
	mu        sync.Mutex
	owner     *assignment
	directory *os.File
	ctx       context.Context
	borrower  *borrow
	// Only the latest borrow can leave a reader observation for its
	// original idle owner. Reopening or lending again revokes it.
	latestReader *readerAttempt
	closing      bool
}

func Open(local migration.Peer, policy Policy) (Domain, error) {
	var none Domain
	if local.Validate() != nil || !policy.valid() {
		return none, ErrDomain
	}
	f, err := openGroup(policy.Group)
	if err != nil {
		return none, err
	}
	defer func() { _ = f.Close() }()
	stamp, err := identify(f, local)
	if err != nil || !policy.verifyLimits(f) {
		return none, ErrDomain
	}
	return Domain{assigned: &assignment{local: local, policy: policy, stamp: stamp}}, nil
}

// A domain also covers admission and recovery without a session
// deadline. Where a deadline is present, the clock can expire before
// the timer goroutine publishes cancellation.
func leaseContextError(ctx context.Context) error {
	if util.IsNilInterface(ctx) {
		return ErrDomain
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if by, ok := ctx.Deadline(); ok && !time.Now().Before(by) {
		return context.DeadlineExceeded
	}
	return nil
}

// WithIdle serializes admission and reconciliation across goroutines,
// independently opened stores and supervisor restart. It never waits on a
// busy domain. Do not release with LOCK_UN. A child in the fork/exec gap
// must retain the lock on its copy until the kernel has made it visible.
func (d Domain) WithIdle(ctx context.Context, local migration.Peer, device Device, inspect func(Idle) error) error {
	a := d.assigned
	if a == nil || util.IsNilInterface(ctx) || inspect == nil || a.local != local || a.policy.Device != device {
		return ErrDomain
	}
	if err := leaseContextError(ctx); err != nil {
		return err
	}
	f, err := openGroup(a.policy.Group)
	if err != nil {
		return err
	}
	l := &lease{directory: f, owner: a, ctx: ctx}
	defer l.release()
	// A stale assignment must not contend for the replacement's lock.
	// Recheck both the FD and the path under the lock as well.
	if stamp, err := identify(f, local); err != nil || stamp != a.stamp {
		return ErrDomain
	}
	if err := lockGroup(f); err != nil {
		return err
	}
	idle := Idle{idleLease: l}
	if _, err := idle.Check(local, device); err != nil {
		return err
	}
	return inspect(idle)
}

func (l *lease) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closing = true
	l.latestReader = nil
	// Revoke new checks, then wait without holding the mutex needed
	// by an outstanding borrower to finish and report its outcome.
	if b := l.borrower; b != nil {
		l.mu.Unlock()
		<-b.finished
		l.mu.Lock()
	}
	_ = l.directory.Close()
	l.directory = nil
}

func lockGroup(f *os.File) error {
	err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return ErrOccupied
	}
	if err != nil {
		return ErrDomain
	}
	return nil
}

// Check re-reads the controls on the locked directory. A renamed or
// replaced configured path cannot establish absence for a prior claim.
func (i Idle) Check(local migration.Peer, device Device) (string, error) {
	l := i.idleLease
	if l == nil {
		return "", ErrDomain
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.checkLocked(local, device, nil); err != nil {
		return "", err
	}
	return l.owner.stamp, nil
}

// Check the binding before exposing contention to the caller. A nil
// borrower requires an idle slot, a live borrower requires its own slot.
func (l *lease) checkLocked(local migration.Peer, device Device, holder *borrow) error {
	if err := l.boundLocked(local, device, holder); err != nil {
		return err
	}
	// A live borrower may only work in a leaf group. Check this before
	// admitting the callback, even if the subtree is currently empty.
	// Idle observations still cover the full subtree for drain.
	if holder != nil && !leafDomain(readControl(l.directory, "cgroup.stat")) {
		return ErrDomain
	}
	if holder != nil && holder.birth != nil {
		return ErrOccupied
	}
	if err := emptyDomain(readControl(l.directory, "cgroup.events")); err != nil {
		return err
	}
	return leaseContextError(l.ctx)
}

// Revalidate the very same assignment both before and after process
// creation. Occupancy is checked separately at each phase.
func (l *lease) boundLocked(local migration.Peer, device Device, holder *borrow) error {
	f, a := l.directory, l.owner
	if l.closing || f == nil || a == nil || l.ctx == nil || a.local != local || a.policy.Device != device {
		return ErrDomain
	}
	if holder != nil && (holder != l.borrower || holder.retiring) {
		return ErrDomain
	}
	if err := leaseContextError(l.ctx); err != nil {
		return err
	}
	if holder == nil && l.borrower != nil {
		return ErrOccupied
	}
	stamp, err := identify(f, local)
	if err != nil || stamp != a.stamp || !a.policy.verifyLimits(f) {
		return ErrDomain
	}
	// A retained descriptor keeps addressing the old group even if
	// the configured path was renamed and replaced with a new group.
	// A prior stamp alone cannot prove we still serialize that path.
	current, err := openGroup(a.policy.Group)
	if err != nil {
		return ErrDomain
	}
	defer func() { _ = current.Close() }()
	pathStamp, err := identify(current, local)
	if err != nil || pathStamp != stamp {
		return ErrDomain
	}
	return leaseContextError(l.ctx)
}

const (
	groupRoot     = "/sys/fs/cgroup"
	bootIdentity  = "/proc/sys/kernel/random/boot_id"
	resolveGroup  = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV
	readDirectory = unix.O_RDONLY | unix.O_CLOEXEC | unix.O_DIRECTORY | unix.O_NOFOLLOW
)

func openGroup(group string) (*os.File, error) {
	root, err := unix.Open(groupRoot, readDirectory, 0)
	if err != nil {
		return nil, ErrDomain
	}
	defer func() { _ = unix.Close(root) }()
	fd, err := unix.Openat2(root, group, &unix.OpenHow{Flags: readDirectory, Resolve: resolveGroup})
	if err != nil {
		return nil, ErrDomain
	}
	return os.NewFile(uintptr(fd), "migration worker group"), nil
}

func identify(f *os.File, local migration.Peer) (string, error) {
	var stat unix.Stat_t
	var fs unix.Statfs_t
	fd := int(f.Fd())
	if unix.Fstatfs(fd, &fs) != nil || fs.Type != unix.CGROUP2_SUPER_MAGIC ||
		unix.Fstat(fd, &stat) != nil || stat.Ino == 0 || stat.Mode&unix.S_IFMT != unix.S_IFDIR || stat.Mode&0022 != 0 ||
		(stat.Uid != 0 && uint64(stat.Uid) != uint64(os.Geteuid())) {
		return "", ErrDomain
	}
	boot, err := unix.Open(bootIdentity, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return "", ErrDomain
	}
	bf := os.NewFile(uintptr(boot), "kernel boot identifier")
	defer func() { _ = bf.Close() }()
	if unix.Fstatfs(boot, &fs) != nil || fs.Type != unix.PROC_SUPER_MAGIC {
		return "", ErrDomain
	}
	value := readReport(bf, 37)
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil || id.String() != value {
		return "", ErrDomain
	}
	sum := sha256.Sum256(fmt.Appendf(nil, "fred-worker-v1/%s/%s/%s/%d/%d", local.Backend, local.StorageID, value, stat.Dev, stat.Ino))
	return hex.EncodeToString(sum[:]), nil
}

func readControl(f *os.File, name string) string {
	fd, err := unix.Openat2(int(f.Fd()), name, &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW, Resolve: resolveGroup,
	})
	if err != nil {
		return ""
	}
	file := os.NewFile(uintptr(fd), "migration worker control")
	defer func() { _ = file.Close() }()
	return readReport(file, 64<<10)
}

func readReport(r io.Reader, limit int64) string {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil || int64(len(b)) > limit || len(b) == 0 || b[len(b)-1] != '\n' {
		return ""
	}
	return strings.TrimSuffix(string(b), "\n")
}

func (p Policy) verifyLimits(f *os.File) bool {
	return readControl(f, "cgroup.type") == "domain" &&
		p.cpuBounded(readControl(f, "cpu.max")) && readControl(f, "cpu.max.burst") == "0" &&
		bounded(readControl(f, "memory.max"), p.MemoryBytes) && readControl(f, "memory.swap.max") == "0" &&
		bounded(readControl(f, "pids.max"), p.Tasks) && p.ioBounded(readControl(f, "io.max"))
}
