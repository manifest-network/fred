package worker

import (
	"context"
	"time"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// ExportReturn is a successful return from the original sender. It can
// be checked only inside that exclusive borrow. It confers no right to
// launch, settle a claim, release storage or activate a destination.
type ExportReturn struct {
	returnedExport *publishedExport
	returnedSource *pinnedSource
}

// A publication inside the birth callback still owes teardown. Keep the
// caller's cancellation and the earlier deadline even after releasing
// the command's derived context.
type publishedExport struct {
	exportCommand *loaderCommand
	exportNotice  stream.Publication
	exportCaller  context.Context
	exportUntil   time.Time
}

// Require the caller's custody callback to bind this exact LaunchClaim
// before starting the loader or lending the root. Keep this check
// read-only. Omitted binding, a competing claim on the same lease
// or a released source must fail before cmd.Start or submitLoan.
type claimedExportCustody struct {
	expectedClaim  LaunchClaim
	expectedSource SourceRoot
	innerOwner     exportCustody
}

func (c claimedExportCustody) CheckExportClaim(ctx context.Context, link stream.SenderLink, scope migration.Transfer, attempt LaunchAttempt) error {
	if util.IsNilInterface(c.innerOwner) || !liveDeadline(ctx) {
		return ErrDomain
	}
	if err := c.expectedClaim.checkCustodyAttempt(attempt, func() error {
		return c.innerOwner.CheckExportClaim(ctx, link, scope, attempt)
	}); err != nil {
		return err
	}
	if !liveDeadline(ctx) {
		return ErrDomain
	}
	// Recheck the original read handles outside worker and journal locks.
	return c.expectedSource.CheckSource(attempt, scope)
}

// SendExport runs the sender inside its claimed borrow. Neither an empty
// cgroup nor a successful wait produces an ExportReturn on its own.
func (v LaunchClaim) SendExport(ctx context.Context, x Exclusive, device Device, link stream.SenderLink, session stream.ExportSession,
	issuer migration.Authority, owner exportCustody, source SourceRoot) (ExportReturn, error) {
	var none ExportReturn
	if util.IsNilInterface(ctx) || ctx.Err() != nil || !link.Matches(session) || util.IsNilInterface(owner) {
		return none, errRootLoan
	}
	scope, err := stream.ConfirmExport(session, issuer)
	pins := source.sourcePins
	if err != nil || pins == nil || pins.sourceScope != scope {
		return none, errRootLoan
	}
	local := scope.Source.Intent.Source
	if _, err = v.CheckBorrow(x, local, device); err != nil {
		return none, err
	}
	installed, err := v.releaseFor(stoppedTree)
	if err != nil {
		return none, err
	}
	// A stale reservation must not consume the borrow or bind a claim.
	// Match the marker by name under the original directory as well.
	if err := pins.checkSourceHandles(); err != nil {
		return none, err
	}
	tree := pins.sourceAnchor
	if _, err := tree.packetFor(scope, stoppedTree).pinPacket(tree.volume); err != nil || ctx.Err() != nil {
		return none, errRootLoan
	}
	var result *publishedExport
	err = x.withBirth(local, device, func(s birthSlot) error {
		var runErr error
		custody := claimedExportCustody{expectedClaim: v, expectedSource: source, innerOwner: owner}
		result, runErr = s.runExport(ctx, link, session, issuer, custody, installed, tree)
		return runErr
	})
	if err != nil {
		return none, err
	}
	proof := ExportReturn{returnedExport: result, returnedSource: pins}
	if _, err = v.CheckExportReturn(x, proof, source, link, scope, device); err != nil {
		return none, err
	}
	return proof, nil
}

// CheckedExport rechecks only the worker and session in the journal
// transaction. The original file inspection must happen before entry.
// Copies expire with the same borrow, command, session and caller.
type CheckedExport struct{ returnedDomain func() (string, error) }

// CheckReturnedDomain takes no replacement parameters and performs no
// storage inspection. It cannot be used to open the source again.
func (c CheckedExport) CheckReturnedDomain() (string, error) {
	if c.returnedDomain == nil {
		return "", ErrDomain
	}
	return c.returnedDomain()
}

// CheckExportReturn rechecks the original source, group and command after any
// blocking wait. Never reset the spent birth or revalidate a start grant
// for a completed relay. The session and original caller still have to
// be live at the end of the check. Run outside journal locks because
// both files are inspected. Late lease cancellation may return the
// context error directly. Every failure invalidates the result.
func (v LaunchClaim) CheckExportReturn(x Exclusive, proof ExportReturn, source SourceRoot, link stream.SenderLink, scope migration.Transfer, device Device) (CheckedExport, error) {
	var none CheckedExport
	current := CheckedExport{returnedDomain: func() (string, error) {
		return v.returnDomain(x, proof, source, link, scope, device)
	}}
	if _, err := current.CheckReturnedDomain(); err != nil {
		return none, err
	}
	// Inspect the files without the worker mutex or a journal lock.
	// Discarding a failed command also spends the loan, so check the
	// original publication on both sides of this potentially slow read.
	loan := proof.returnedExport.exportCommand.commandLoan.pendingLoan
	if loan == nil || !loan.loanSpent.Load() || !loan.reportReserved.Load() || !loan.hasRelay() ||
		proof.returnedSource.checkSourceLoan(loan, scope) != nil {
		return none, errRootLoan
	}
	if _, err := current.CheckReturnedDomain(); err != nil {
		return none, err
	}
	return current, nil
}

func (v LaunchClaim) returnDomain(x Exclusive, proof ExportReturn, source SourceRoot, link stream.SenderLink, scope migration.Transfer, device Device) (string, error) {
	claim, r := v.claimBinding, proof.returnedExport
	if claim == nil || claim.claimLease == nil || r == nil ||
		proof.returnedSource == nil || proof.returnedSource != source.sourcePins || proof.returnedSource.sourceScope != scope ||
		scope.Validate() != nil {
		return "", ErrDomain
	}
	l, c := claim.claimLease, r.exportCommand
	l.mu.Lock()
	defer l.mu.Unlock()
	stamp, err := claim.completedLocked(x, c, nil, scope.Source.Intent.Source, device)
	if err != nil {
		return "", err
	}
	// This leaf check reads the session window and joined exit without
	// taking a stream lock or calling back into the worker.
	if r.exportNotice.CheckSenderWindow(link, c.privateCommand, scope) != nil ||
		util.IsNilInterface(r.exportCaller) || r.exportCaller.Err() != nil || !time.Now().Before(r.exportUntil) {
		return "", ErrDomain
	}
	if err := leaseContextError(l.ctx); err != nil {
		return "", err
	}
	return stamp, nil
}
