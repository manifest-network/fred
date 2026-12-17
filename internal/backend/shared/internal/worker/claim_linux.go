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
// A successful export has its own command-bound CheckExportReturn.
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
	if t.issuedCommand != c || !c.creationSpent || t.currentBirthLocked() != nil ||
		c.commandStamp == "" || c.commandStamp != l.owner.stamp || l.ctx.Err() != nil {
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
