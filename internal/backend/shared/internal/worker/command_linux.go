package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math"
	"os"
	"os/exec"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// Trusted local inputs. The release pins the static bootstrap separately
// from the per-role runtime. Neither digest is supplied by a peer.
// Provisioning must reserve an account that runs no unrelated process.
type loaderInstall struct {
	releaseDir             *os.File
	staticRelease          loaderRelease
	qualifiedImage         runtimeTarget
	serviceUID, serviceGID uint32
}

// A private plan for one retained birth. No raw command crosses the
// worker boundary. Preparation can never start the child or send a root.
type loaderCommand struct {
	commandBirth   *birthLease
	commandStamp   string
	creationSpent  bool           // protected by the borrow mutex
	boundClaim     *launchBinding // protected by the same mutex
	childHandle    *os.File
	privateCommand *exec.Cmd
	parentPIDFD    int
	commandLoan    rootDelivery
	commandInbox   reportInbox
}

func (c loaderInstall) installedFor(role treeSide) bool {
	return c.releaseDir != nil &&
		c.staticRelease.loaderSHA256 != [sha256.Size]byte{} &&
		c.qualifiedImage.imageRole == role && role.dataRights() != 0 &&
		c.qualifiedImage.imageDigest != [sha256.Size]byte{} &&
		c.serviceUID != 0 && c.serviceUID != math.MaxUint32 &&
		c.serviceGID != 0 && c.serviceGID != math.MaxUint32
}

// The bundle check here is only for the inherited slot. The loader
// independently verifies the actual bytes in its private copy.
func (c loaderInstall) inheritBundle(volume unix.Stat_t) (*os.File, error) {
	dir, err := duplicateMount(c.releaseDir)
	if err != nil {
		return nil, errIsolation
	}
	defer func() { _ = unix.Close(dir) }()
	// Check the exact parent before resolving either release member.
	// A later check by pinLoader cannot cover this earlier lookup.
	var root unix.Stat_t
	if unix.Fstat(dir, &root) != nil || !trustedReleaseRoot(root) {
		return nil, errIsolation
	}
	fd, err := unix.Openat2(dir, "runtime", &unix.OpenHow{Flags: readDirectory, Resolve: resolveVolume})
	if err != nil {
		return nil, errIsolation
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Dev != root.Dev || !trustedReleaseRoot(st) ||
		(st.Dev == volume.Dev && st.Ino == volume.Ino) {
		_ = unix.Close(fd)
		return nil, errIsolation
	}
	return os.NewFile(uintptr(fd), "runtime inputs"), nil
}

// Reserve even across copies. A later preparation error spends this
// attempt. Never retain the numeric FD as proof of a live lock. Start
// must independently check the same birth and custody immediately before
// creation and hold the callback through reaping.
func (s birthSlot) reserveCommand(local migration.Peer, dev uint64) (*loaderCommand, int, error) {
	t := s.retainedBirth
	device := Device{Major: unix.Major(dev), Minor: unix.Minor(dev)}
	if t == nil || t.birthPeer != local || t.birthDevice != device {
		return nil, 0, ErrDomain
	}
	l := t.birthOwner.slot
	l.mu.Lock()
	defer l.mu.Unlock()
	if t.issuedCommand != nil || t.issuedReader != nil {
		return nil, 0, ErrDomain
	}
	stamp, err := t.vacantBirthLocked()
	if err != nil || stamp == "" {
		return nil, 0, ErrDomain
	}
	fd := l.directory.Fd()
	if fd < 3 || fd > math.MaxInt32 {
		return nil, 0, ErrDomain
	}
	c := &loaderCommand{commandBirth: t, commandStamp: stamp, parentPIDFD: -1}
	t.issuedCommand = c
	return c, int(fd), nil
}

// Require a finite deadline even before the transport takes ownership.
// The caller must supply a context bounded by the original session.
func (s birthSlot) prepareCommand(ctx context.Context, installed loaderInstall, role treeSide, scope migration.Transfer, a treeAnchor) (*loaderCommand, error) {
	if util.IsNilInterface(ctx) || ctx.Err() != nil || !installed.installedFor(role) || scope.Validate() != nil || a.volume == nil {
		return nil, errIsolation
	}
	by, ok := ctx.Deadline()
	if !ok || !time.Now().Before(by) {
		return nil, errIsolation
	}
	local, side := scope.Source.Intent.Source, "export"
	if role == stagedTree {
		local, side = scope.Source.Intent.Destination, "import"
	}
	c, group, err := s.reserveCommand(local, a.root.Dev)
	if err != nil {
		return nil, err
	}
	loan, endpoint, err := a.prepareLoan(scope, role)
	if err != nil {
		return nil, err
	}
	c.commandLoan = loan
	commitment := loan.pendingLoan.loanExpected.loanDigest
	image := installed.qualifiedImage.imageDigest
	cmd := exec.CommandContext(ctx, "/proc/self/fd/5", side, hex.EncodeToString(commitment[:]), hex.EncodeToString(image[:])) //nolint:gosec // G204: fixed sealed executable, local role and two hex digests
	c.privateCommand = cmd
	cmd.Dir = "/"
	cmd.Env = []string{"GOMAXPROCS=2"}
	cmd.ExtraFiles = []*os.File{endpoint}
	prepared := false
	defer func() {
		if !prepared {
			c.discardCommand()
		}
	}()

	assets, err := installed.inheritBundle(a.root)
	if err != nil {
		return nil, err
	}
	cmd.ExtraFiles = append(cmd.ExtraFiles, assets)
	exe, err := installed.staticRelease.pinLoader(ctx, installed.releaseDir)
	if err != nil {
		return nil, err
	}
	cmd.ExtraFiles = append(cmd.ExtraFiles, exe.executableFile)
	if role == stoppedTree {
		inbox, port, err := loan.prepareReport(cmd)
		if err != nil {
			return nil, err
		}
		c.commandInbox = inbox
		cmd.ExtraFiles = append(cmd.ExtraFiles, port)
	}

	// Both roles build the same private image. The loader checks this
	// exact bootstrap set and drops the sender's metadata rights before
	// executing the read-only transfer.
	cmd.SysProcAttr = &syscall.SysProcAttr{
		UseCgroupFD: true, CgroupFD: group, PidFD: &c.parentPIDFD,
		Cloneflags:  unix.CLONE_NEWPID | unix.CLONE_NEWNET,
		Credential:  &syscall.Credential{Uid: installed.serviceUID, Gid: installed.serviceGID},
		AmbientCaps: []uintptr{unix.CAP_SYS_ADMIN, unix.CAP_DAC_OVERRIDE, unix.CAP_CHOWN, unix.CAP_FOWNER, unix.CAP_FSETID},
		Pdeathsig:   unix.SIGKILL,
	}
	if !loan.pinnedXFS() {
		return nil, errRootLoan
	}
	if stamp, err := s.vacantBirth(); err != nil || stamp != c.commandStamp || ctx.Err() != nil || !time.Now().Before(by) {
		return nil, errIsolation
	}
	prepared = true
	return c, nil
}

// Close these parent copies immediately after Start, including when
// binding or submission will fail. Leave the pointers in ExtraFiles
// for identity comparisons. A second File.Close cannot close a reused fd.
func (c *loaderCommand) closeInheritance() {
	if c != nil && c.privateCommand != nil {
		for _, f := range c.privateCommand.ExtraFiles {
			_ = f.Close()
		}
	}
}

func (c *loaderCommand) discardCommand() {
	if c != nil {
		c.closeInheritance()
		if c.childHandle != nil {
			_ = c.childHandle.Close()
		}
		c.commandLoan.abandonLoan()
		c.commandInbox.abandonReport()
	}
}
