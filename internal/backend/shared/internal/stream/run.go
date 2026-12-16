package stream

import (
	"os/exec"
	"time"

	"github.com/manifest-network/fred/internal/migration"
)

// These receipts identify an already started child. They cannot grant
// access to a volume, start a process, renew a session or switch roles.
// The launch owner must check its local authority immediately before
// Start, then bind before handing the child to the sole Wait owner.
type senderRun struct {
	senderSession *session
	senderCommand *exec.Cmd
}
type receiverRun struct {
	receiverSession *session
	receiverCommand *exec.Cmd
}

func (p SenderLink) bindSender(c ExportSession, a migration.Authority, cmd *exec.Cmd) (senderRun, error) {
	if !p.Matches(c) || !startedProcess(cmd) {
		return senderRun{}, errRelay
	}
	if _, err := ConfirmExport(c, a); err != nil || !p.readySender.runBound.CompareAndSwap(false, true) {
		return senderRun{}, errRelay
	}
	if _, err := ConfirmExport(c, a); err != nil {
		_ = p.readySender.close()
		return senderRun{}, errRelay
	}
	return senderRun{senderSession: p.readySender, senderCommand: cmd}, nil
}

func (p ReceiverLink) bindReceiver(c ImportSession, a migration.Authority, cmd *exec.Cmd) (receiverRun, error) {
	if !p.Matches(c) || !startedProcess(cmd) {
		return receiverRun{}, errRelay
	}
	if _, err := ConfirmImport(c, a); err != nil || !p.readyReceiver.runBound.CompareAndSwap(false, true) {
		return receiverRun{}, errRelay
	}
	if _, err := ConfirmImport(c, a); err != nil {
		_ = p.readyReceiver.close()
		return receiverRun{}, errRelay
	}
	return receiverRun{receiverSession: p.readyReceiver, receiverCommand: cmd}, nil
}

func startedProcess(cmd *exec.Cmd) bool {
	return cmd != nil && cmd.Process != nil && cmd.Process.Pid > 0 && cmd.ProcessState == nil
}

// Neither a new grant nor the time spent working moves this deadline.
// The original short command lifetime gates new work. The live session
// gates continuation of the single bound child and its terminal report.
func (s *session) runLive() bool {
	if s == nil || !s.runBound.Load() || s.lease == nil || s.lease.ctx.Err() != nil {
		return false
	}
	end, ok := s.lease.ctx.Deadline()
	return ok && time.Now().Before(end)
}
