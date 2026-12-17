package worker

import (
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

func TestCustodyRefusesConflictsBeforeCallingOwner(t *testing.T) {
	for _, conflict := range []string{"claim", "command", "forward only", "reverse only"} {
		t.Run(conflict, func(t *testing.T) {
			l := new(lease)
			b := &launchBinding{claimLease: l}
			cmd := &loaderCommand{commandBirth: &birthLease{birthOwner: &borrow{slot: l}}}
			switch conflict {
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
