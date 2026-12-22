package stream

import (
	"context"
	"time"

	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// ExportContext bounds local loader preparation, execution and supervision
// by the session clock started before the handshake. It grants no right to
// launch or lend a volume. Recheck the original grant at both decisions.
// Session expiry can report context.Canceled or context.DeadlineExceeded.
func (p SenderLink) ExportContext(ctx context.Context, c ExportSession, a migration.Authority) (context.Context, context.CancelFunc, error) {
	if !p.Matches(c) {
		return nil, nil, ErrPeer
	}
	if _, err := ConfirmExport(c, a); err != nil {
		return nil, nil, ErrPeer
	}
	return p.readySender.loaderContext(ctx)
}

// ImportContext uses only the paired receiver's original admission. Release
// the returned context after reaping. Its cancellation never frees a slot.
// Session expiry can report context.Canceled or context.DeadlineExceeded.
func (p ReceiverLink) ImportContext(ctx context.Context, c ImportSession, a migration.Authority) (context.Context, context.CancelFunc, error) {
	if !p.Matches(c) {
		return nil, nil, ErrPeer
	}
	if _, err := ConfirmImport(c, a); err != nil {
		return nil, nil, ErrPeer
	}
	return p.readyReceiver.loaderContext(ctx)
}

func (s *session) loaderContext(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if util.IsNilInterface(ctx) || ctx.Err() != nil {
		return nil, nil, ErrPeer
	}
	original := s.lease.ctx
	end, ok := original.Deadline()
	if !ok {
		return nil, nil, ErrPeer
	}
	work, cancel := context.WithDeadline(ctx, end)
	detach := context.AfterFunc(original, cancel)
	release := func() { detach(); cancel() }
	// Cancellation callbacks and deadline timers can run late. Compare
	// the actual earlier deadline as well as checking both parents.
	by, ok := work.Deadline()
	if !ok || !time.Now().Before(by) || original.Err() != nil || ctx.Err() != nil || work.Err() != nil {
		release()
		return nil, nil, ErrPeer
	}
	return work, release, nil
}

// CheckExportRun and CheckImportRun recheck only a bound session
// after return from local storage. A run can outlive the grant that
// started it. Neither check authorizes a launch or proves completion.
func (p SenderLink) CheckExportRun(c ExportSession, t migration.Transfer) error {
	if !p.Matches(c) || p.readySender.scope != t || !p.readySender.runLive() {
		return ErrPeer
	}
	return nil
}

func (p ReceiverLink) CheckImportRun(c ImportSession, t migration.Transfer) error {
	if !p.Matches(c) || p.readyReceiver.scope != t || !p.readyReceiver.runLive() {
		return ErrPeer
	}
	return nil
}
