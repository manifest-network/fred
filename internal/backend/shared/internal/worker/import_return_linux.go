package worker

import (
	"context"
	"crypto/sha256"
	"slices"
	"time"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// ImportReturn retains the stage captured before rsync and the result
// of the separate reader after rsync. It cannot authorize a second
// command, accept a volume, release a reservation or settle the claim.
type ImportReturn struct {
	returnedImport *comparedImport
	returnedStage  *pinnedStage
}

type comparedImport struct {
	importCommand    *loaderCommand
	importReader     *readerCommand
	importNotice     stream.Delivery
	importComparison Comparison
	importCaller     context.Context
	importUntil      time.Time
}

// Keep the original claim across the writer and independent reader.
// The inner owner can recheck custody but cannot substitute a claim.
type claimedImportCustody struct {
	expectedClaim LaunchClaim
	expectedStage StageRoot
	innerOwner    importCustody
}

func (c claimedImportCustody) CheckImportClaim(ctx context.Context, link stream.ReceiverLink, scope migration.Transfer, attempt LaunchAttempt) error {
	if util.IsNilInterface(c.innerOwner) || !liveDeadline(ctx) {
		return ErrDomain
	}
	if err := c.expectedClaim.checkCustodyAttempt(attempt, func() error {
		return c.innerOwner.CheckImportClaim(ctx, link, scope, attempt)
	}); err != nil {
		return err
	}
	if !liveDeadline(ctx) {
		return ErrDomain
	}
	// Recheck the original read handles outside worker and journal locks.
	_, err := c.expectedStage.PhaseAt(attempt, scope)
	return err
}

// ReceiveImport runs the receiver and the local reader under one claim.
// It returns no evidence until both have exited and cleanup has finished.
func (v LaunchClaim) ReceiveImport(ctx context.Context, x Exclusive, device Device, link stream.ReceiverLink, session stream.ImportSession,
	issuer migration.Authority, owner importCustody, stage StageRoot) (ImportReturn, error) {
	var none ImportReturn
	if util.IsNilInterface(ctx) || ctx.Err() != nil || !link.Matches(session) || util.IsNilInterface(owner) {
		return none, errRootLoan
	}
	scope, err := stream.ConfirmImport(session, issuer)
	pins := stage.stagedPins
	if err != nil || pins == nil || pins.pinnedScope != scope {
		return none, errRootLoan
	}
	local := scope.Source.Intent.Destination
	if _, err = v.CheckBorrow(x, local, device); err != nil {
		return none, err
	}
	installed, err := v.releaseFor(stagedTree)
	if err != nil {
		return none, err
	}
	// Refuse a closed or changed empty stage without consuming the borrow.
	root, err := pins.stageHandles()
	if err != nil || !sameObservation(pins.initialTree.root, root) ||
		!pins.initialTree.emptyStagePinned() || ctx.Err() != nil {
		return none, errRootLoan
	}
	var result *comparedImport
	err = x.withBirth(local, device, func(s birthSlot) error {
		var runErr error
		custody := claimedImportCustody{expectedClaim: v, expectedStage: stage, innerOwner: owner}
		result, runErr = s.runImport(ctx, link, session, issuer, custody, installed, pins.initialTree)
		return runErr
	})
	if err != nil {
		return none, err
	}
	proof := ImportReturn{returnedImport: result, returnedStage: pins}
	if _, err = v.CheckImportReturn(x, proof, stage, link, scope, device); err != nil {
		return none, err
	}
	return proof, nil
}

// CheckedImport can recheck the domain and session inside a journal
// transaction without touching the volume. Keep the original storage
// exclusion through that transaction.
type CheckedImport struct {
	returnedReader func() (string, Comparison, error)
}

// CheckReturnedImportDomain returns the comparison only while the same
// borrow, caller and session are live. It takes no replacement inputs.
func (c CheckedImport) CheckReturnedImportDomain() (string, Comparison, error) {
	if c.returnedReader == nil {
		var none Comparison
		return "", none, ErrDomain
	}
	return c.returnedReader()
}

// CheckImportReturn brackets the potentially blocking file observations
// with checks of the original command. No journal or worker mutex is
// held across the file operations.
func (v LaunchClaim) CheckImportReturn(x Exclusive, proof ImportReturn, stage StageRoot, link stream.ReceiverLink, scope migration.Transfer, device Device) (CheckedImport, error) {
	var none CheckedImport
	current := CheckedImport{returnedReader: func() (string, Comparison, error) {
		return v.importDomain(x, proof, stage, link, scope, device)
	}}
	if _, _, err := current.CheckReturnedImportDomain(); err != nil {
		return none, err
	}
	if err := proof.returnedImport.checkComparedStage(stage, scope); err != nil {
		return none, err
	}
	if _, _, err := current.CheckReturnedImportDomain(); err != nil {
		return none, err
	}
	return current, nil
}

// The writer received the empty stage. The reader received a different
// snapshot after the writer exited. Require both commitments on the
// original handle, allowing the populated directory's times to change
// only between those loans.
func (r *comparedImport) checkComparedStage(stage StageRoot, scope migration.Transfer) error {
	phase, err := stage.PhaseAt(LaunchAttempt{checkingCommand: r.importCommand}, scope)
	if err != nil || phase != StageDelivered {
		return errRootLoan
	}
	loan := r.importReader.readerLoan.pendingLoan
	if loan == nil || loan == r.importCommand.commandLoan.pendingLoan ||
		loan.verificationReserved.Load() || !loan.loanSpent.Load() {
		return errRootLoan
	}
	initial := stage.stagedPins.initialTree
	populated, err := loan.pinOriginal()
	if err != nil || !populated.matchesAttachment(loan, scope, stagedTree) ||
		populated.volume != initial.volume || !sameStageIdentity(initial.root, populated.root) ||
		!sameObservation(populated.marker, initial.marker) || !slices.Equal(populated.bindings.Targets(), initial.bindings.Targets()) {
		return errRootLoan
	}
	facts, err := r.importComparison.Facts(scope)
	if err != nil || facts.Device != populated.root.Dev || facts.RootInode != populated.root.Ino ||
		facts.MarkerInode != populated.marker.Ino || facts.TreeSHA256 == [sha256.Size]byte{} {
		return errRootLoan
	}
	return nil
}

func (v LaunchClaim) importDomain(x Exclusive, proof ImportReturn, stage StageRoot, link stream.ReceiverLink, scope migration.Transfer, device Device) (string, Comparison, error) {
	var none Comparison
	claim, r := v.claimBinding, proof.returnedImport
	if claim == nil || claim.claimLease == nil || r == nil || r.importReader == nil ||
		proof.returnedStage == nil || proof.returnedStage != stage.stagedPins || proof.returnedStage.pinnedScope != scope ||
		scope.Validate() != nil {
		return "", none, ErrDomain
	}
	l, c := claim.claimLease, r.importCommand
	l.mu.Lock()
	defer l.mu.Unlock()
	stamp, err := claim.completedLocked(x, c, r.importReader, scope.Source.Intent.Destination, device)
	if err != nil {
		return "", none, err
	}
	if r.importNotice.CheckReaderWindow(link, c.privateCommand, scope) != nil ||
		util.IsNilInterface(r.importCaller) || r.importCaller.Err() != nil || !time.Now().Before(r.importUntil) {
		return "", none, ErrDomain
	}
	if err := leaseContextError(l.ctx); err != nil {
		return "", none, err
	}
	return stamp, r.importComparison, nil
}
