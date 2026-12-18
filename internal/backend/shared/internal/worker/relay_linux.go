package worker

import (
	"context"
	"os/exec"
	"slices"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// The launcher builds one private command, then attaches it before
// Start. Match the original child endpoints by object identity. Neither
// a reused descriptor number nor another loan of the same inode works.
// The launcher must defer discard before Start and close its copies of
// the endpoints immediately afterwards.
type senderWiring struct {
	sourceOwner exportCustody
	sendingLink stream.SenderLink
	outputPipes stream.SenderPipes
	localInbox  reportInbox
}

type receiverWiring struct {
	stageOwner      importCustody
	inputPipes      stream.ReceiverPipes
	receivingLink   stream.ReceiverLink
	receivingLoader *exec.Cmd
	receivingLoan   *loanState
}

// Inspection of a private command must not race with the winner wiring
// pipes into it. Check the reservation before reading mutable fields.
// Release this lock before calling the session or preparing any pipes.
// There is no rollback once a clean command has taken the slot.
func (l *loanState) reserveRelay(cmd *exec.Cmd, report *reportState) bool {
	l.relayMu.Lock()
	defer l.relayMu.Unlock()
	if l.relayReserved || l.loanSpent.Load() || l.loanEndpoint == nil || cmd == nil {
		return false
	}
	// A different loan has its own mutex. Reject it using the immutable
	// inheritance slots before reading any stream or process field.
	if report != nil {
		if l.loanPacket.Role != stoppedTree || report.reportSpent.Load() ||
			report.reportLoan != l || report.reportCommand != cmd ||
			len(cmd.ExtraFiles) != 4 || cmd.ExtraFiles[3] != report.reportOutlet {
			return false
		}
	} else if l.loanPacket.Role != stagedTree || len(cmd.ExtraFiles) != 3 {
		return false
	}
	if cmd.ExtraFiles[0] != l.loanEndpoint ||
		cmd.Stdin != nil || cmd.Stdout != nil || cmd.Stderr != nil ||
		cmd.Process != nil || cmd.ProcessState != nil {
		return false
	}
	for index, file := range cmd.ExtraFiles {
		if file == nil || slices.Contains(cmd.ExtraFiles[:index], file) {
			return false
		}
	}
	// Both spends are monotone. A loss observed before reservation
	// costs no slot. A later loss can stop preparation but cannot
	// refund the slot. Launch and submission recheck their own inputs.
	if l.loanSpent.Load() || (report != nil && report.reportSpent.Load()) {
		return false
	}
	l.relayReserved = true
	return !l.loanSpent.Load() && (report == nil || !report.reportSpent.Load())
}

func (l *loanState) hasRelay() bool {
	l.relayMu.Lock()
	defer l.relayMu.Unlock()
	return l.relayReserved
}

func (i reportInbox) attachSender(link stream.SenderLink, session stream.ExportSession, a migration.Authority, owner exportCustody) (senderWiring, error) {
	var none senderWiring
	r := i.pendingReport
	if util.IsNilInterface(owner) || r == nil || r.reportSpent.Load() || !link.Matches(session) {
		return none, errRootLoan
	}
	scope, err := stream.ConfirmExport(session, a)
	l, cmd := r.reportLoan, r.reportCommand
	if err != nil || l == nil || l.loanPacket.Role != stoppedTree || l.loanPacket.Scope != scope ||
		!l.reserveRelay(cmd, r) {
		return none, errRootLoan
	}
	p, err := link.PrepareSender(session, a, cmd)
	if err != nil {
		return none, errRootLoan
	}
	return senderWiring{outputPipes: p, localInbox: i, sourceOwner: owner, sendingLink: link}, nil
}

func (d rootDelivery) attachReceiver(link stream.ReceiverLink, session stream.ImportSession, a migration.Authority, cmd *exec.Cmd, owner importCustody) (receiverWiring, error) {
	var none receiverWiring
	l := d.pendingLoan
	if util.IsNilInterface(owner) || l == nil || !link.Matches(session) {
		return none, errRootLoan
	}
	scope, err := stream.ConfirmImport(session, a)
	if err != nil || l.loanPacket.Role != stagedTree || l.loanPacket.Scope != scope ||
		!l.reserveRelay(cmd, nil) {
		return none, errRootLoan
	}
	p, err := link.PrepareReceiver(session, a, cmd)
	if err != nil {
		return none, errRootLoan
	}
	return receiverWiring{stageOwner: owner, inputPipes: p, receivingLink: link, receivingLoader: cmd, receivingLoan: l}, nil
}

func (w senderWiring) discardSender()     { w.outputPipes.DiscardSender() }
func (w receiverWiring) discardReceiver() { w.inputPipes.DiscardReceiver() }

// Bind only after Start. A bound run does not permit root submission.
// The launcher still owes current custody, session and membership checks.
type sendingWorker struct {
	senderSetup senderWiring
	boundOutput stream.BoundSender
}
type receivingWorker struct {
	receiverSetup receiverWiring
	boundInput    stream.BoundReceiver
}

func (w senderWiring) bindOutput() (sendingWorker, error) {
	var none sendingWorker
	run, err := w.outputPipes.BindSender()
	if err != nil {
		return none, errRootLoan
	}
	return sendingWorker{senderSetup: w, boundOutput: run}, nil
}

func (w receiverWiring) bindInput() (receivingWorker, error) {
	var none receivingWorker
	run, err := w.inputPipes.BindReceiver()
	if err != nil {
		return none, errRootLoan
	}
	return receivingWorker{receiverSetup: w, boundInput: run}, nil
}

// Only the winner of the join can collect the private inspection.
// Neither a foreign submission nor a losing copy can consume its inbox.
func (w sendingWorker) publishReport(ctx context.Context, grant submittedRoot) (stream.Publication, error) {
	var none stream.Publication
	i := w.senderSetup.localInbox
	r := i.pendingReport
	if r == nil || grant.submittedLoan == nil || grant.submittedLoan != r.reportLoan {
		return none, errRootLoan
	}
	exit, err := w.boundOutput.JoinSender(ctx)
	if err != nil {
		return none, errRootLoan
	}
	defer exit.AbandonPublication()
	scope := r.reportLoan.loanPacket.Scope
	raw, err := i.collectReport(r.reportCommand, grant, scope)
	if err != nil {
		return none, errRootLoan
	}
	defer clear(raw)
	published, err := exit.PublishDescription(ctx, r.reportCommand, scope, raw)
	if err != nil {
		return none, errRootLoan
	}
	return published, nil
}

// This receipt only associates an authenticated, canonical description
// with the destination loan. It cannot establish that the domain is
// empty, that the stage matches, or that storage accepted the transfer.
// Keep the opaque delivery for the bounded verification worker.
type deliveredStage struct {
	destinationRun      receiverWiring
	authenticatedReport stream.Delivery
}

func (w receivingWorker) acceptReport(ctx context.Context, grant submittedRoot) (deliveredStage, error) {
	var none deliveredStage
	p := w.receiverSetup
	l := p.receivingLoan
	if l == nil || grant.submittedLoan != l {
		return none, errRootLoan
	}
	result, err := w.boundInput.JoinReceiver(ctx)
	if err != nil {
		return none, errRootLoan
	}
	raw, err := result.ReadDelivery(p.receivingLink, p.receivingLoader, l.loanPacket.Scope)
	if err != nil {
		return none, errRootLoan
	}
	defer clear(raw)
	if _, err := parseDescription(l.loanPacket.Scope, raw); err != nil || ctx.Err() != nil {
		return none, errRootLoan
	}
	return deliveredStage{destinationRun: p, authenticatedReport: result}, nil
}
