package worker

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/migration"
)

func TestLaunchClaimRejectsEmptyAndPartialValues(t *testing.T) {
	local, dev := migration.Peer{}, Device{}
	none, stamp, err := (Idle{}).ReserveLaunch(local, dev)
	require.ErrorIs(t, err, ErrDomain)
	require.Empty(t, stamp)
	require.Zero(t, none)
	for _, claim := range []LaunchClaim{none, {claimBinding: &launchBinding{}}, {claimBinding: &launchBinding{claimLease: &lease{}}}} {
		for _, a := range []LaunchAttempt{{}, {checkingCommand: &loaderCommand{}}, {checkingCommand: &loaderCommand{commandBirth: &birthLease{}}}} {
			got, err := claim.CheckAttempt(a, local, dev)
			require.ErrorIs(t, err, ErrDomain)
			require.Empty(t, got)
		}
	}
}

// Wire the live in-memory command for wrapper tests. Only the real
// cgroup fixtures exercise CheckAttempt and the vacancy checks.
func issuedTestCommand(t *testing.T) (*lease, *loaderCommand) {
	t.Helper()
	l := &lease{ctx: t.Context(), owner: &assignment{stamp: "issued"}}
	b := &borrow{slot: l}
	birth := &birthLease{birthOwner: b, returned: make(chan struct{})}
	cmd := &loaderCommand{commandBirth: birth, commandStamp: l.owner.stamp, creationSpent: true}
	l.borrower, b.birth, birth.issuedCommand = b, birth, cmd
	return l, cmd
}

func TestCustodyRefusesConflictsBeforeCallingOwner(t *testing.T) {
	for _, conflict := range []string{"claim", "command", "forward only", "reverse only", "not spent", "copied", "retired", "retiring", "closing", "lost birth", "other borrow", "stale stamp"} {
		t.Run(conflict, func(t *testing.T) {
			l, cmd := issuedTestCommand(t)
			b := &launchBinding{claimLease: l}
			switch conflict {
			case "not spent":
				cmd.creationSpent = false
			case "copied":
				other := *cmd
				cmd = &other
			case "retired":
				close(cmd.commandBirth.returned)
			case "retiring":
				l.borrower.retiring = true
			case "closing":
				l.closing = true
			case "lost birth":
				l.borrower.birth = nil
			case "other borrow":
				l.borrower = &borrow{slot: l}
			case "stale stamp":
				cmd.commandStamp = "old"
			case "claim":
				b.boundCommand = &loaderCommand{commandBirth: cmd.commandBirth, boundClaim: b}
			case "command":
				cmd.boundClaim = &launchBinding{claimLease: l, boundCommand: cmd}
			case "forward only":
				b.boundCommand = cmd
			case "reverse only":
				cmd.boundClaim = b
			}
			claim := LaunchClaim{claimBinding: b}
			err := claim.checkCustodyAttempt(LaunchAttempt{checkingCommand: cmd}, func() error {
				t.Fatal("conflicting binding reached the owner")
				return nil
			})
			require.ErrorIs(t, err, ErrDomain)
		})
	}
}

func TestIdleRejectsTypedNilContext(t *testing.T) {
	type missing struct{ context.Context }
	d := Domain{assigned: &assignment{}}
	err := d.WithIdle((*missing)(nil), migration.Peer{}, Device{}, func(Idle) error {
		t.Fatal("missing context admitted")
		return nil
	})
	require.ErrorIs(t, err, ErrDomain)
}

func TestCustodyRechecksLiveBinding(t *testing.T) {
	l, cmd := issuedTestCommand(t)
	b := &launchBinding{claimLease: l}
	claim := LaunchClaim{claimBinding: b}
	attempt := LaunchAttempt{checkingCommand: cmd}
	require.NoError(t, claim.checkCustodyAttempt(attempt, func() error {
		l.mu.Lock()
		defer l.mu.Unlock()
		b.boundCommand, cmd.boundClaim = cmd, b
		return nil
	}))
	require.NoError(t, claim.checkCustodyAttempt(attempt, func() error { return nil }))
	err := claim.checkCustodyAttempt(attempt, func() error {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.borrower.retiring = true
		return nil
	})
	require.ErrorIs(t, err, ErrDomain)
	require.True(t, l.borrower.retiring)
	require.Same(t, cmd, b.boundCommand)
	require.Same(t, b, cmd.boundClaim)
}
