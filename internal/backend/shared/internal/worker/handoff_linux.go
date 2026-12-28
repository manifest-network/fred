package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math"
	"os"
	"os/exec"
	"syscall"

	"golang.org/x/sys/unix"
)

// A reader has no stream pipes or data-command authority. The paired
// reader follows a joined writer. A local recheck must be the only
// command in its birth and has a separate claim and result protocol.
type readerCommand struct {
	readerExec   *exec.Cmd
	readerLoan   rootDelivery
	readerOutput resultPipe
	readerInput  [sha256.Size]byte
	readerPIDFD  int
	readerHandle *os.File
}

// The local session can be canceled after delivery. Check the original
// admission directly as well as the earlier caller deadline. The short
// grant for starting rsync is never extended or used to start a second
// data transfer.
func (d deliveredStage) inReaderWindow(ctx context.Context, c *loaderCommand) bool {
	w := d.destinationRun
	l := w.receivingLoan
	return c != nil && l != nil && l == c.commandLoan.pendingLoan &&
		w.receivingLoader == c.privateCommand && l.loanPacket.Role == stagedTree &&
		d.authenticatedReport.CheckReaderWindow(w.receivingLink, c.privateCommand, l.loanPacket.Scope) == nil &&
		liveDeadline(ctx)
}

// Reserve a separate attempt under the same lock. A copied command
// cannot use the slot. Failing preparation still spends the attempt.
func (s birthSlot) reserveReader(c *loaderCommand) (*readerCommand, int, error) {
	t := s.retainedBirth
	if c == nil || t == nil || c.commandBirth != t {
		return nil, 0, ErrDomain
	}
	l := t.birthOwner.slot
	l.mu.Lock()
	defer l.mu.Unlock()
	if t.issuedCommand != c || !c.creationSpent || t.issuedReader != nil ||
		c.privateCommand == nil || c.privateCommand.ProcessState == nil || !c.privateCommand.ProcessState.Success() {
		return nil, 0, ErrDomain
	}
	stamp, err := t.vacantBirthLocked()
	if err != nil || stamp == "" || stamp != c.commandStamp {
		return nil, 0, ErrDomain
	}
	fd := l.directory.Fd()
	if fd < 3 || fd > math.MaxInt32 {
		return nil, 0, ErrDomain
	}
	r := &readerCommand{readerPIDFD: -1}
	t.issuedReader = r
	return r, int(fd), nil
}

func (s birthSlot) prepareReader(ctx context.Context, c *loaderCommand, installed loaderInstall, d deliveredStage) (*readerCommand, error) {
	if !installed.installedFor(stagedTree) || !d.inReaderWindow(ctx, c) {
		return nil, errRootLoan
	}
	r, group, err := s.reserveReader(c)
	if err != nil {
		return nil, err
	}
	input, err := d.sealVerification(c)
	if err != nil {
		return nil, err
	}
	loan, endpoint, err := input.inputAnchor.prepareLoan(input.inputScope, stagedTree)
	if err != nil {
		_ = input.inputFile.Close()
		return nil, err
	}
	r.readerLoan = loan
	r.readerInput = input.inputDigest
	root := loan.pendingLoan.loanExpected.loanDigest
	cmd := exec.CommandContext(ctx, "/proc/self/fd/5", "verify", hex.EncodeToString(root[:]), hex.EncodeToString(input.inputDigest[:])) //nolint:gosec // G204: fixed sealed executable, constant role and two SHA-256 hex digests
	r.readerExec = cmd
	if err := r.configureReader(ctx, installed, group, endpoint, input.inputFile); err != nil {
		return nil, err
	}
	return r, nil
}

// Each caller fixes the entry point, sealed input and private loan.
// Only descriptor layout and process isolation are shared.
func (r *readerCommand) configureReader(ctx context.Context, installed loaderInstall, group int, endpoint, input *os.File) error {
	cmd := r.readerExec
	cmd.Dir = "/"
	cmd.Env = []string{"GOMAXPROCS=2"}
	cmd.ExtraFiles = []*os.File{endpoint, input}
	image, err := installed.staticRelease.pinLoader(ctx, installed.releaseDir)
	if err != nil {
		r.discardReader()
		return err
	}
	cmd.ExtraFiles = append(cmd.ExtraFiles, image.executableFile)
	out, port, err := newResultPipe()
	if err != nil {
		r.discardReader()
		return err
	}
	r.readerOutput = out
	cmd.ExtraFiles = append(cmd.ExtraFiles, port)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		UseCgroupFD: true, CgroupFD: group, PidFD: &r.readerPIDFD,
		Cloneflags:  unix.CLONE_NEWPID | unix.CLONE_NEWNET,
		Credential:  &syscall.Credential{Uid: installed.serviceUID, Gid: installed.serviceGID},
		AmbientCaps: []uintptr{unix.CAP_SYS_ADMIN, unix.CAP_DAC_OVERRIDE, unix.CAP_FOWNER},
		Pdeathsig:   unix.SIGKILL,
	}
	return nil
}

func (r *readerCommand) closeReaderFiles() {
	for _, file := range r.readerExec.ExtraFiles {
		_ = file.Close()
	}
}

func (r *readerCommand) discardReader() {
	r.closeReaderFiles()
	r.readerLoan.abandonLoan()
	if r.readerHandle != nil {
		_ = r.readerHandle.Close()
	}
	r.readerOutput.closeResult()
}

// No journal, storage or session callback runs under the lease mutex.
// The synchronous clock check and validation of the exact issued
// command bracket Start. The root still needs its own custody check.
type readerAuthority interface {
	readerCurrent(context.Context) error
	readerLive(context.Context) bool
	readerCreationLocked(*birthLease, *readerCommand) error
}

type pairedReader struct {
	delivery deliveredStage
	writer   *loaderCommand
}

func (p pairedReader) readerCurrent(ctx context.Context) error {
	if !p.readerLive(ctx) || !p.delivery.destinationRun.holdsClaim(ctx, p.writer) || !p.readerLive(ctx) {
		return errRootLoan
	}
	return nil
}

func (p pairedReader) readerLive(ctx context.Context) bool {
	return p.delivery.inReaderWindow(ctx, p.writer)
}

func (p pairedReader) readerCreationLocked(t *birthLease, r *readerCommand) error {
	return t.checkCreationLocked(p.writer, r)
}

// Both entry points hold the creating OS thread and the original
// exclusive birth through Wait. No result is consumed before a clean
// exit and a fresh empty-group observation.
func (s birthSlot) runReader(ctx context.Context, r *readerCommand, expected string, guard readerAuthority) error {
	if err := guard.readerCurrent(ctx); err != nil {
		return err
	}
	if !r.readerLoan.pinnedXFS() {
		return errRootLoan
	}
	cmd := r.readerExec
	err := func() error {
		t := s.retainedBirth
		l := t.birthOwner.slot
		l.mu.Lock()
		defer l.mu.Unlock()
		if guard.readerCreationLocked(t, r) != nil || !guard.readerLive(ctx) {
			return ErrDomain
		}
		if err := cmd.Start(); err != nil {
			return errIsolation
		}
		return nil
	}()
	r.closeReaderFiles()
	if err != nil {
		return err
	}
	// Exactly one Wait owner, including a post-Start refusal or a
	// failing Wait that cannot return a process state.
	waited := false
	defer func() {
		if !waited && cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	if r.readerPIDFD < 0 {
		return errIsolation
	}
	r.readerHandle = os.NewFile(uintptr(r.readerPIDFD), "reader pidfd")
	if r.readerPIDFD < 3 || r.readerHandle == nil || cmd.Process == nil || cmd.Process.Pid <= 1 {
		return errIsolation
	}
	child := loaderProcess{bornUnder: s.retainedBirth, loaderPID: cmd.Process.Pid, loaderPIDFD: r.readerHandle}
	if err := guard.readerCurrent(ctx); err != nil {
		return err
	}
	if !r.readerLoan.pinnedXFS() {
		return errRootLoan
	}
	stamp, err := s.occupiedBirth(child)
	if err != nil || stamp != expected || !guard.readerLive(ctx) {
		return ErrDomain
	}
	l := r.readerLoan.pendingLoan
	submitted, err := r.readerLoan.submitLoan(l.loanExpected)
	if err != nil || submitted.submittedLoan != l {
		return errRootLoan
	}
	waited = true
	if cmd.Wait() != nil || s.waitVacant(ctx, expected) != nil {
		return errIsolation
	}
	return nil
}

// Only the paired path can construct a comparison.
func (s birthSlot) inspectDelivery(ctx context.Context, c *loaderCommand, installed loaderInstall, d deliveredStage) (Comparison, error) {
	var none Comparison
	r, err := s.prepareReader(ctx, c, installed, d)
	if err != nil {
		return none, err
	}
	defer r.discardReader()
	guard := pairedReader{delivery: d, writer: c}
	if err := s.runReader(ctx, r, c.commandStamp, guard); err != nil {
		return none, err
	}
	l := r.readerLoan.pendingLoan
	out, err := r.readerOutput.collectResult(l.loanExpected, r.readerInput)
	if err != nil {
		return none, errRootLoan
	}
	if err := guard.readerCurrent(ctx); err != nil {
		return none, err
	}
	// Compare against the populated snapshot lent to this exact reader,
	// including the unchanged project marker. The earlier empty-stage
	// timestamps cannot be reused after rsync.
	a, err := l.pinOriginal()
	if err != nil {
		return none, errRootLoan
	}
	scope, err := l.loanPacket.Scope.Digest()
	if err != nil {
		return none, errRootLoan
	}
	stamp, err := s.vacantBirth()
	if err != nil || stamp != c.commandStamp || !d.inReaderWindow(ctx, c) {
		return none, errRootLoan
	}
	facts := TreeFacts{Device: a.root.Dev, RootInode: a.root.Ino, MarkerInode: a.marker.Ino, TreeSHA256: out.reportedDigest}
	return Comparison{compared: &comparisonResult{scope: scope, facts: facts}}, nil
}
