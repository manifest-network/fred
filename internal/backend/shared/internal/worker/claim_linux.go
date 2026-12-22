package worker

import "github.com/manifest-network/fred/internal/migration"

// LaunchClaim belongs to a single open group lock. All copies bind to
// the same command, even if an attempt fails before the child starts.
type LaunchClaim struct{ claimBinding *launchBinding }

type launchBinding struct {
	claimLease   *lease
	boundCommand *loaderCommand // protected by claimLease.mu
}

// The claim and command are paired once under the same lease mutex.
// Checking a copy must never complete a missing half of that pairing.
func (b *launchBinding) ownsCommandLocked(c *loaderCommand) bool {
	return b != nil && c != nil && b.boundCommand == c && c.boundClaim == b
}

// LaunchAttempt lets the durable owner recheck the command currently
// requesting an effect. It exposes neither the child nor a root.
type LaunchAttempt struct{ checkingCommand *loaderCommand }

// ReserveLaunch captures the exact lock observed in the claim
// transaction. Only a committed journal change can retain this value.
// A later opening of the same group can have the same stamp.
func (i Idle) ReserveLaunch(local migration.Peer, device Device) (LaunchClaim, string, error) {
	stamp, err := i.Check(local, device)
	if err != nil {
		return LaunchClaim{}, "", err
	}
	return LaunchClaim{claimBinding: &launchBinding{claimLease: i.idleLease}}, stamp, nil
}

// CheckBorrow requires both an unbound claim and a clean borrow.
// Check both under the same lease lock before reserving storage.
// Even after the command exits, a spent borrow cannot pass this check.
// Successful sends and receives have separate command-bound return checks.
func (v LaunchClaim) CheckBorrow(x Exclusive, local migration.Peer, device Device) (string, error) {
	b, a := v.claimBinding, x.activeBorrow
	if b == nil || a == nil || b.claimLease == nil || a.slot != b.claimLease {
		return "", ErrDomain
	}
	l := b.claimLease
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.checkLocked(local, device, a); err != nil {
		return "", err
	}
	if b.boundCommand != nil {
		return "", ErrDomain
	}
	return l.owner.stamp, nil
}

// CheckAttempt can run with an empty group or a live loader. The birth
// owner independently checks the phase-specific occupancy and pidfd.
// Never turn an occupied-group check into permission to drain.
func (v LaunchClaim) CheckAttempt(a LaunchAttempt, local migration.Peer, device Device) (string, error) {
	b, c := v.claimBinding, a.checkingCommand
	if b == nil || b.claimLease == nil || c == nil || c.commandBirth == nil || c.commandBirth.birthOwner == nil {
		return "", ErrDomain
	}
	t, l := c.commandBirth, b.claimLease
	if t.birthOwner.slot != l || t.birthPeer != local || t.birthDevice != device {
		return "", ErrDomain
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !c.liveAttemptLocked() || t.currentBirthLocked() != nil || leaseContextError(l.ctx) != nil {
		return "", ErrDomain
	}
	if b.boundCommand == nil && c.boundClaim == nil {
		b.boundCommand, c.boundClaim = c, b
	}
	if !b.ownsCommandLocked(c) {
		return "", ErrDomain
	}
	return c.commandStamp, nil
}

// The caller has checked the birth owner and holds its lease mutex.
// Bracket the owner callback with the in-memory lifetime checks. Keep
// the cgroup reads in CheckAttempt and the phase-specific birth checks.
// A copied command can have the right stamp without ever being issued.
func (c *loaderCommand) liveAttemptLocked() bool {
	t := c.commandBirth
	b := t.birthOwner
	l := b.slot
	select {
	case <-t.returned:
		return false
	default:
	}
	return t.issuedCommand == c && c.creationSpent && b.birth == t && l.borrower == b &&
		!b.retiring && !l.closing && l.owner != nil && c.commandStamp != "" &&
		c.commandStamp == l.owner.stamp && l.ctx != nil && leaseContextError(l.ctx) == nil
}

// CheckSendingAttempt requires the command born inside the same
// exclusive operation that reserved and measured the source. Check
// this before allowing CheckAttempt to bind the claim to a command.
func (v LaunchClaim) CheckSendingAttempt(x Exclusive, a LaunchAttempt, local migration.Peer, device Device) (string, error) {
	c := a.checkingCommand
	if x.activeBorrow == nil || c == nil || c.commandBirth == nil || c.commandBirth.birthOwner != x.activeBorrow {
		return "", ErrDomain
	}
	return v.CheckAttempt(a, local, device)
}

// Reject foreign attempts before invoking the owner. The callback can
// block and takes the lease mutex itself. On return, only observe the
// pair it established. Never fill in a missing half of a binding.
func (v LaunchClaim) checkCustodyAttempt(attempt LaunchAttempt, check func() error) error {
	claim, cmd := v.claimBinding, attempt.checkingCommand
	if check == nil || claim == nil || claim.claimLease == nil || cmd == nil || cmd.commandBirth == nil ||
		cmd.commandBirth.birthOwner == nil || cmd.commandBirth.birthOwner.slot != claim.claimLease {
		return ErrDomain
	}
	// Only a fresh pair or an existing reciprocal binding can be
	// presented. Never invoke the owner to repair a partial binding.
	l := claim.claimLease
	l.mu.Lock()
	pair := (claim.boundCommand == nil && cmd.boundClaim == nil) || claim.ownsCommandLocked(cmd)
	eligible := pair && cmd.liveAttemptLocked()
	l.mu.Unlock()
	if !eligible {
		return ErrDomain
	}
	if err := check(); err != nil {
		return err
	}
	l.mu.Lock()
	matched := claim.ownsCommandLocked(cmd) && cmd.liveAttemptLocked()
	l.mu.Unlock()
	if !matched {
		return ErrDomain
	}
	return nil
}

// completedLocked requires the caller to hold claimLease.mu through the
// subsequent session and deadline checks. Only a sender has no reader.
// A returned callback proves cleanup, never successful delivery by itself.
func (claim *launchBinding) completedLocked(x Exclusive, c *loaderCommand, reader *readerCommand, local migration.Peer, device Device) (string, error) {
	l, b := claim.claimLease, x.activeBorrow
	if b == nil || b.slot != l || c == nil || c.commandBirth == nil {
		return "", ErrDomain
	}
	t := c.commandBirth
	if b.birth != t || t.birthOwner != b || t.birthPeer != local || t.birthDevice != device ||
		t.issuedCommand != c || t.issuedReader != reader || !claim.ownsCommandLocked(c) || !c.creationSpent {
		return "", ErrDomain
	}
	select {
	case <-t.returned:
	default:
		return "", ErrDomain
	}
	if err := l.boundLocked(local, device, b); err != nil {
		return "", err
	}
	if c.commandStamp == "" || c.commandStamp != l.owner.stamp || !leafDomain(readControl(l.directory, "cgroup.stat")) {
		return "", ErrDomain
	}
	if err := emptyDomain(readControl(l.directory, "cgroup.events")); err != nil {
		return "", err
	}
	return c.commandStamp, nil
}
