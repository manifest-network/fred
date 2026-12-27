package worker

import (
	"context"
	"errors"
	"os"
	"runtime"
	"time"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// Implemented only by the local owners of the recorded claims. A fresh
// check has to see the same paired connection, volume, epoch and domain.
// Carry the session deadline through any storage wait on the creating
// thread. Neither interface can supply a command, root, launch or loan result.
type exportCustody interface {
	CheckExportClaim(context.Context, stream.SenderLink, migration.Transfer, LaunchAttempt) error
}
type importCustody interface {
	CheckImportClaim(context.Context, stream.ReceiverLink, migration.Transfer, LaunchAttempt) error
}

// Only the unbound pipe owners can request creation. The bound workers
// have a separate method for the one-way transfer of the volume handle.
type pendingLoader interface {
	holdsClaim(context.Context, *loaderCommand) bool
	beforeCreation(*loaderCommand) error
}
type boundLoader interface {
	holdsClaim(context.Context, *loaderCommand) bool
	beforeSubmission(*loaderCommand) error
}

func (w senderWiring) holdsClaim(ctx context.Context, c *loaderCommand) bool {
	l := c.commandLoan.pendingLoan
	r := w.localInbox.pendingReport
	return r != nil && l != nil && r == c.commandInbox.pendingReport && r.reportLoan == l &&
		r.reportCommand == c.privateCommand && !r.reportSpent.Load() && l.loanPacket.Role == stoppedTree &&
		!util.IsNilInterface(w.sourceOwner) && w.sourceOwner.CheckExportClaim(ctx, w.sendingLink, l.loanPacket.Scope, LaunchAttempt{checkingCommand: c}) == nil
}

func (w receiverWiring) holdsClaim(ctx context.Context, c *loaderCommand) bool {
	l := c.commandLoan.pendingLoan
	return l != nil && w.receivingLoan == l && w.receivingLoader == c.privateCommand && l.loanPacket.Role == stagedTree &&
		!util.IsNilInterface(w.stageOwner) && w.stageOwner.CheckImportClaim(ctx, w.receivingLink, l.loanPacket.Scope, LaunchAttempt{checkingCommand: c}) == nil
}

func (w sendingWorker) holdsClaim(ctx context.Context, c *loaderCommand) bool {
	return w.senderSetup.holdsClaim(ctx, c)
}

func (w receivingWorker) holdsClaim(ctx context.Context, c *loaderCommand) bool {
	return w.receiverSetup.holdsClaim(ctx, c)
}

// Check the short-lived grant after the local ownership, filesystem
// and cgroup lookups. Those can block even with a live session.
func (w senderWiring) beforeCreation(c *loaderCommand) error {
	scope, err := w.outputPipes.CheckSenderStart(c.privateCommand)
	return c.confirmScope(scope, err)
}

func (w receiverWiring) beforeCreation(c *loaderCommand) error {
	scope, err := w.inputPipes.CheckReceiverStart(c.privateCommand)
	return c.confirmScope(scope, err)
}

func (w sendingWorker) beforeSubmission(c *loaderCommand) error {
	scope, err := w.boundOutput.CheckSenderLoan(c.privateCommand)
	return c.confirmScope(scope, err)
}

func (w receivingWorker) beforeSubmission(c *loaderCommand) error {
	scope, err := w.boundInput.CheckReceiverLoan(c.privateCommand)
	return c.confirmScope(scope, err)
}

func (c *loaderCommand) confirmScope(scope migration.Transfer, err error) error {
	if err != nil || c.commandLoan.pendingLoan.loanPacket.Scope != scope {
		return errRootLoan
	}
	return nil
}

func (s birthSlot) spendCreation(c *loaderCommand) bool {
	t := s.retainedBirth
	if c == nil || t == nil || c.commandBirth != t {
		return false
	}
	l := t.birthOwner.slot
	l.mu.Lock()
	defer l.mu.Unlock()
	if t.issuedCommand != c || c.creationSpent || t.currentBirthLocked() != nil {
		return false
	}
	c.creationSpent = true
	return true
}

func liveDeadline(ctx context.Context) bool {
	if util.IsNilInterface(ctx) || ctx.Err() != nil {
		return false
	}
	by, ok := ctx.Deadline()
	return ok && time.Now().Before(by)
}

// A successful Start yields a possible process, never a submitted volume.
// The caller already owns teardown via the exact pipe receipt. Keeping
// the parent pidfd through that teardown also covers post-Start refusal.
type startedLoader struct {
	startedPlan *loaderCommand
	exactChild  loaderProcess
}

func (s birthSlot) startLoader(ctx context.Context, c *loaderCommand, pending pendingLoader) (startedLoader, error) {
	var none startedLoader
	if !s.spendCreation(c) || util.IsNilInterface(pending) || !liveDeadline(ctx) ||
		!pending.holdsClaim(ctx, c) || !liveDeadline(ctx) || !c.commandLoan.pinnedXFS() {
		return none, errRootLoan
	}
	cmd := c.privateCommand
	err := func() error {
		t := s.retainedBirth
		l := t.birthOwner.slot
		l.mu.Lock()
		defer l.mu.Unlock()
		if t.checkCreationLocked(c, nil) != nil || !liveDeadline(ctx) {
			return ErrDomain
		}
		if pending.beforeCreation(c) != nil || !liveDeadline(ctx) {
			return errRootLoan
		}
		if err := cmd.Start(); err != nil {
			return errIsolation
		}
		return nil
	}()
	c.closeInheritance()
	if err != nil {
		return none, err
	}
	if c.parentPIDFD < 0 {
		return none, errIsolation
	}
	c.childHandle = os.NewFile(uintptr(c.parentPIDFD), "loader pidfd")
	if c.parentPIDFD < 3 || c.childHandle == nil || cmd.Process == nil || cmd.Process.Pid <= 1 {
		return none, errIsolation
	}
	return startedLoader{startedPlan: c, exactChild: loaderProcess{
		bornUnder: s.retainedBirth, loaderPID: cmd.Process.Pid, loaderPIDFD: c.childHandle,
	}}, nil
}

func (v startedLoader) lendRoot(ctx context.Context, s birthSlot, bound boundLoader) (submittedRoot, error) {
	var none submittedRoot
	c := v.startedPlan
	if c == nil || c.commandBirth != s.retainedBirth || util.IsNilInterface(bound) || !liveDeadline(ctx) ||
		!bound.holdsClaim(ctx, c) || !liveDeadline(ctx) || !c.commandLoan.pinnedXFS() {
		return none, errRootLoan
	}
	stamp, err := s.occupiedBirth(v.exactChild)
	// CommandContext can kill the child during the occupancy check,
	// before the separate lease observes cancellation. Refuse a lost
	// loan first. A live attempt still requires the exact child and domain.
	if !liveDeadline(ctx) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return none, errRootLoan
	}
	if err != nil || stamp != c.commandStamp {
		return none, ErrDomain
	}
	if bound.beforeSubmission(c) != nil || !liveDeadline(ctx) {
		return none, errRootLoan
	}
	return c.commandLoan.submitLoan(c.commandLoan.pendingLoan.loanExpected)
}

// The creating Linux thread must survive until Wait. Discard is the sole
// fallback Wait owner until supervision takes over. The domain stays
// locked even when reaping or the final empty-group check fails.
func (s birthSlot) runExport(ctx context.Context, link stream.SenderLink, session stream.ExportSession, issuer migration.Authority,
	owner exportCustody, installed loaderInstall, a treeAnchor) (*publishedExport, error) {
	work, release, err := link.ExportContext(ctx, session, issuer)
	if err != nil {
		return nil, errRootLoan
	}
	defer release()
	scope, err := stream.ConfirmExport(session, issuer)
	if err != nil || util.IsNilInterface(owner) {
		return nil, errRootLoan
	}
	c, err := s.prepareCommand(work, installed, stoppedTree, scope, a)
	if err != nil {
		return nil, err
	}
	defer c.discardCommand()
	w, err := c.commandInbox.attachSender(link, session, issuer, owner)
	if err != nil {
		return nil, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	defer w.discardSender()
	child, err := s.startLoader(work, c, w)
	if err != nil {
		return nil, err
	}
	bound, err := w.bindOutput()
	if err != nil {
		return nil, err
	}
	submitted, err := child.lendRoot(work, s, bound)
	if err != nil {
		return nil, err
	}
	published, err := bound.publishReport(work, submitted)
	if err != nil {
		return nil, err
	}
	if err := s.afterChild(work, c); err != nil {
		return nil, err
	}
	by, err := c.publicationDeadline(work, link, scope, published)
	if err != nil {
		return nil, err
	}
	return &publishedExport{exportCommand: c, exportNotice: published, exportCaller: ctx, exportUntil: by}, nil
}

// Cleanup can outlast either the caller or the authenticated session.
// Bind the original command to the remaining window before handing back
// evidence. The admission grant may already have expired.
func (c *loaderCommand) publicationDeadline(work context.Context, link stream.SenderLink, scope migration.Transfer, published stream.Publication) (time.Time, error) {
	if c == nil || util.IsNilInterface(work) {
		return time.Time{}, errRootLoan
	}
	by, ok := work.Deadline()
	end, err := published.SenderDeadline(link, c.privateCommand, scope)
	if !ok || err != nil || work.Err() != nil {
		return time.Time{}, errRootLoan
	}
	if end.Before(by) {
		by = end
	}
	if !time.Now().Before(by) {
		return time.Time{}, errRootLoan
	}
	return by, nil
}

func (s birthSlot) runImport(ctx context.Context, link stream.ReceiverLink, session stream.ImportSession, issuer migration.Authority,
	owner importCustody, installed loaderInstall, a treeAnchor) (*comparedImport, error) {
	work, release, err := link.ImportContext(ctx, session, issuer)
	if err != nil {
		return nil, errRootLoan
	}
	defer release()
	scope, err := stream.ConfirmImport(session, issuer)
	if err != nil || util.IsNilInterface(owner) {
		return nil, errRootLoan
	}
	c, err := s.prepareCommand(work, installed, stagedTree, scope, a)
	if err != nil {
		return nil, err
	}
	defer c.discardCommand()
	w, err := c.commandLoan.attachReceiver(link, session, issuer, c.privateCommand, owner)
	if err != nil {
		return nil, err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	defer w.discardReceiver()
	child, err := s.startLoader(work, c, w)
	if err != nil {
		return nil, err
	}
	bound, err := w.bindInput()
	if err != nil {
		return nil, err
	}
	submitted, err := child.lendRoot(work, s, bound)
	if err != nil {
		return nil, err
	}
	stage, err := bound.acceptReport(work, submitted)
	if err != nil {
		return nil, err
	}
	if err := s.afterChild(work, c); err != nil {
		return nil, err
	}
	observed, err := s.inspectDelivery(work, c, installed, stage)
	if err != nil {
		return nil, err
	}
	by, ok := work.Deadline()
	if !ok || !stage.inReaderWindow(work, c) {
		return nil, errRootLoan
	}
	return &comparedImport{
		importCommand: c, importReader: s.retainedBirth.issuedReader,
		importNotice: stage.authenticatedReport, importComparison: observed,
		importCaller: ctx, importUntil: by,
	}, nil
}

// Wait can precede the last task disappearing from cgroup.events. Only
// retry that observation after a successful join, under the same borrow.
// Never retry creation, submission, an identity failure or a lost claim.
func (s birthSlot) afterChild(ctx context.Context, c *loaderCommand) error {
	if !liveDeadline(ctx) || c == nil || s.retainedBirth == nil || c.commandBirth != s.retainedBirth {
		return ErrDomain
	}
	return s.waitVacant(ctx, c.commandStamp)
}

func (s birthSlot) waitVacant(ctx context.Context, expected string) error {
	if !liveDeadline(ctx) || expected == "" {
		return ErrDomain
	}
	by, _ := ctx.Deadline()
	limit := time.Now().Add(time.Second)
	if by.Before(limit) {
		limit = by
	}
	for time.Now().Before(limit) && ctx.Err() == nil {
		stamp, err := s.vacantBirth()
		remaining := time.Until(limit)
		if remaining <= 0 || !liveDeadline(ctx) {
			return ErrDomain
		}
		if err == nil && stamp == expected {
			return nil
		}
		if err != ErrOccupied {
			return ErrDomain
		}
		select {
		case <-ctx.Done():
			return ErrDomain
		case <-time.After(min(10*time.Millisecond, remaining)):
		}
	}
	return ErrDomain
}
