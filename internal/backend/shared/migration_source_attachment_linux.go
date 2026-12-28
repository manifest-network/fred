package shared

import (
	"context"
	"os"
	"sync/atomic"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// SourcePin correlates a single retained-file observation with the exact
// opening that made it. It grants no access to the selected directory.
type SourcePin struct{ pinnedRead *sourceBinding }

type sourceBinding struct {
	readOrigin   *sourceOpening
	readTree     worker.SourceRoot
	readStore    *RetentionStore
	readDevice   uint64
	readAttached atomic.Bool
}

// PinSource spends one observation after matching the live authority,
// including on a failed capture. Keep the worker borrow, storage
// reservations and both original handles through the whole command.
func (g ExportGuard) PinSource(s *RetentionStore, t migration.Transfer, device uint64, dir, marker *os.File, paths volumetree.Bindings) (SourcePin, error) {
	var none SourcePin
	if err := g.Check(s, t, device); err != nil {
		return none, err
	}
	a := g.activeSource
	if !a.sourcePinSpent.CompareAndSwap(false, true) {
		return none, ErrTransferBusy
	}
	tree, err := worker.CaptureSource(t, device, dir, marker, paths)
	if err != nil {
		return none, err
	}
	if err := g.Check(s, t, device); err != nil {
		return none, err
	}
	return SourcePin{pinnedRead: &sourceBinding{readOrigin: a, readTree: tree, readStore: s, readDevice: device}}, nil
}

// Keep both descriptors open and retain writer exclusion, mount,
// project and quota custody through the worker's return. The storage
// owner never attests the command's private loan or metadata snapshot.
type sourceStorage interface {
	CheckRetainedExport(context.Context, SourcePin) error
}

type attachedExport struct {
	boundRead       SourcePin
	retainedStorage sourceStorage
}

// Only the particular permit passed to the reader can attach its pin.
// Equal copies of the journal claim cannot take over the operation.
func (p ExportPermit) attachSource(pin SourcePin, owner sourceStorage) (attachedExport, error) {
	var none attachedExport
	b := pin.pinnedRead
	if p.claimedExport == nil || b == nil || b.readOrigin == nil || b.readOrigin.launch != p.claimedExport || util.IsNilInterface(owner) {
		return none, ErrTransferConflict
	}
	guard := ExportGuard{activeSource: b.readOrigin}
	scope := p.claimedExport.transfer
	if err := guard.Check(b.readStore, scope, b.readDevice); err != nil {
		return none, err
	}
	if !b.readAttached.CompareAndSwap(false, true) {
		return none, ErrTransferBusy
	}
	err := owner.CheckRetainedExport(b.readOrigin.sourceWork, pin)
	if stopped := b.readOrigin.checkSourceContext(); stopped != nil {
		return none, stopped
	}
	if err != nil {
		return none, err
	}
	if err := guard.Check(b.readStore, scope, b.readDevice); err != nil {
		return none, err
	}
	return attachedExport{boundRead: pin, retainedStorage: owner}, nil
}

// CheckExportClaim runs before creating the loader and before handing
// it a directory. No journal lock crosses a storage check. The stream
// lifetime and original grant are checked by the caller after this.
func (e attachedExport) CheckExportClaim(ctx context.Context, link stream.SenderLink, t migration.Transfer, attempt worker.LaunchAttempt) error {
	b := e.boundRead.pinnedRead
	if util.IsNilInterface(e.retainedStorage) {
		return ErrTransferConflict
	}
	a, err := b.attachedOpening()
	if err != nil {
		return err
	}
	// The session can expire independently of both opening lifetimes.
	checkLive := func() error {
		if err := a.checkSourceContext(); err != nil {
			return err
		}
		return checkClaimContext(ctx)
	}
	checkJournal := func() error {
		err := a.launch.checkExportJournal(ctx, link, t, a.borrow, attempt)
		if stopped := checkLive(); stopped != nil {
			return stopped
		}
		return err
	}
	if err := checkJournal(); err != nil {
		return err
	}
	checkFiles := func() error {
		err := b.readTree.CheckSource(attempt, t)
		if stopped := checkLive(); stopped != nil {
			return stopped
		}
		if err != nil {
			return ErrTransferConflict
		}
		return nil
	}
	if err := checkFiles(); err != nil {
		return err
	}
	err = e.retainedStorage.CheckRetainedExport(ctx, e.boundRead)
	if stopped := checkLive(); stopped != nil {
		return stopped
	}
	if err != nil {
		return err
	}
	// The storage observation may have blocked. Recheck both original
	// handles and the exact loan before the final journal check.
	if err := checkFiles(); err != nil {
		return err
	}
	return checkJournal()
}

// checkExportReturn is a final observation inside the original source
// reservation. It neither settles the durable claim nor authorizes a
// retry. In particular, never reacquire a grant to finish an old send.
func (e attachedExport) checkExportReturn(sent worker.ExportReturn) (worker.CheckedExport, error) {
	var none worker.CheckedExport
	b := e.boundRead.pinnedRead
	if util.IsNilInterface(e.retainedStorage) {
		return none, ErrTransferConflict
	}
	if _, err := b.checkReturnedOwner(sent); err != nil {
		return none, err
	}
	// Backend readiness and the XFS observation can block. Hold no
	// journal lock or worker mutex while the owner rechecks the pin.
	err := e.retainedStorage.CheckRetainedExport(b.readOrigin.sourceWork, e.boundRead)
	if stopped := b.readOrigin.checkSourceContext(); stopped != nil {
		return none, stopped
	}
	if err != nil {
		return none, err
	}
	return b.checkReturnedOwner(sent)
}

// A successful attachment spends both the opening and the file pin.
// A copied or partial binding must never reach a worker or storage check.
func (b *sourceBinding) attachedOpening() (*sourceOpening, error) {
	if b == nil || !b.readAttached.Load() || b.readOrigin == nil {
		return nil, ErrTransferConflict
	}
	a := b.readOrigin
	l := a.launch
	if l == nil || !a.sourcePinSpent.Load() || !l.matchesSource(b.readStore, l.transfer, b.readDevice) || !l.sourceOpenSpent.Load() {
		return nil, ErrTransferConflict
	}
	if err := a.checkSourceContext(); err != nil {
		return nil, err
	}
	return a, nil
}

func (b *sourceBinding) checkReturnedOwner(sent worker.ExportReturn) (worker.CheckedExport, error) {
	var none worker.CheckedExport
	a, err := b.attachedOpening()
	if err != nil {
		return none, err
	}
	l := a.launch
	link := l.sendingPair.senderLink
	checked, err := l.executionClaim.CheckExportReturn(a.borrow, sent, b.readTree, link, l.transfer, l.launchGuard.volumeDevice)
	if stopped := a.checkSourceContext(); stopped != nil {
		return none, stopped
	}
	if err != nil {
		return none, ErrTransferBusy
	}
	if err := a.confirmSender(checked); err != nil {
		return none, err
	}
	return checked, nil
}

// The original journal can block after the last file inspection.
// Repeat only the domain and session checks inside its transaction.
func (a *sourceOpening) confirmSender(checked worker.CheckedExport) error {
	if err := a.checkSourceContext(); err != nil {
		return err
	}
	l := a.launch
	err := l.withExportOwner(l.sendingPair.senderLink, l.transfer, func(domain claimedWorkerDomain) error {
		if err := a.checkSourceContext(); err != nil {
			return err
		}
		return domain.requireDomain(checked.CheckReturnedDomain())
	})
	// Journal contention and a failed worker check can both coincide
	// with expiry. Preserve the caller's cancellation in either case.
	if stopped := a.checkSourceContext(); stopped != nil {
		return stopped
	}
	return err
}
