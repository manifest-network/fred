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
