package stream

import (
	"os/exec"

	"github.com/manifest-network/fred/internal/migration"
)

// These checks confirm only the original channel, command and grant.
// The worker owns the one-use start and loan decisions. It must keep
// the command private and serialize Start with checks, binding and
// disposal. Once the pumps take the command no check may inspect it.
func (p *processPipes) attachedCommand(cmd *exec.Cmd, paired *session, role relayDirection, bound *session) bool {
	if p == nil || cmd == nil || paired == nil || p.pipeSession != paired || p.pipeCommand != cmd || p.pipeRole != role {
		return false
	}
	paired.processMu.Lock()
	defer paired.processMu.Unlock()
	if paired.pipesPrepared != p || paired.pipesTaken || cmd.Stdin != p.childInput || cmd.Stdout != p.childOutput || cmd.Stderr != nil {
		return false
	}
	if bound == nil {
		return !paired.runBound.Load() && cmd.Process == nil && cmd.ProcessState == nil
	}
	return bound == paired && paired.runBound.Load() && startedProcess(cmd)
}

// CheckSenderStart and CheckReceiverStart apply only before child creation.
// A later check cannot be made with these unbound handles.
func (p SenderPipes) CheckSenderStart(cmd *exec.Cmd) (migration.Transfer, error) {
	if !p.exportLink.Matches(p.exportChannel) || !p.wiredExport.attachedCommand(cmd, p.exportLink.readySender, senderData, nil) {
		return migration.Transfer{}, errRelay
	}
	return ConfirmExport(p.exportChannel, p.exportVerifier)
}

func (p ReceiverPipes) CheckReceiverStart(cmd *exec.Cmd) (migration.Transfer, error) {
	if !p.importLink.Matches(p.importChannel) || !p.wiredImport.attachedCommand(cmd, p.importLink.readyReceiver, receiverData, nil) {
		return migration.Transfer{}, errRelay
	}
	return ConfirmImport(p.importChannel, p.importVerifier)
}

// Only the result of a successful bind can recheck the grant before
// root submission. Start alone cannot authorize access to tenant data.
func (r BoundSender) CheckSenderLoan(cmd *exec.Cmd) (migration.Transfer, error) {
	p, run := r.sendingPipes, r.sendingRun
	if run.senderSession == nil || run.senderCommand != cmd || !p.exportLink.Matches(p.exportChannel) ||
		!p.wiredExport.attachedCommand(cmd, p.exportLink.readySender, senderData, run.senderSession) {
		return migration.Transfer{}, errRelay
	}
	return ConfirmExport(p.exportChannel, p.exportVerifier)
}

func (r BoundReceiver) CheckReceiverLoan(cmd *exec.Cmd) (migration.Transfer, error) {
	p, run := r.pullingPipes, r.pullingRun
	if run.receiverSession == nil || run.receiverCommand != cmd || !p.importLink.Matches(p.importChannel) ||
		!p.wiredImport.attachedCommand(cmd, p.importLink.readyReceiver, receiverData, run.receiverSession) {
		return migration.Transfer{}, errRelay
	}
	return ConfirmImport(p.importChannel, p.importVerifier)
}
