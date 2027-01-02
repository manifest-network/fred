package placement

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Retirement consumes callback authority without rewriting the retained
// placement. Settlement must release its own claim even if it can no longer
// confirm that generation. A fresh restore still needs the retained owner.
func TestRecoveryRetirementReleasesSpentClaim(t *testing.T) {
	const lease = reconciliationSweepLease
	s := newTestStore(t)
	requireAdmissionBaseline(t, s, "backend-a", "backend-b")
	op := requireOperationID(t, "8711")
	id := lifecycleIDFromOperation(t, op)
	tok := requireTypedAttempt(t, s, lease, "backend-a", op)
	confirmed, err := confirmAttemptForTest(s, tok)
	require.NoError(t, err)
	require.True(t, confirmed)
	c, err := s.BindOperationCoordinator(nil)
	require.NoError(t, err)
	before := s.Lookup(lease)
	held := c.tryClaimRecoveryCallback(lease, op)
	require.True(t, held.Claimed(), "%v", held.Err())
	require.Equal(t, OperationGenerationConfirmed, held.Claim().Generation())
	_, err = s.reserveRestoreSource(lease)
	require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
	retired, err := c.retireLifecycle(lease, id)
	require.NoError(t, err)
	require.True(t, retired.RetiredNow())
	require.ErrorIs(t, c.finishConfirmedRecoveryCallback(held.Claim()), ErrOperationSettlementGenerationUnavailable)
	requireLifecycleVerdict(t, s, lease, id, LifecycleVerdictRetired)
	require.Equal(t, before, s.Lookup(lease))
	again := c.tryClaimRecoveryCallback(lease, op)
	require.NoError(t, again.Err())
	require.Equal(t, RecoveryCallbackNotFound, again.Outcome())
	source, err := s.reserveRestoreSource(lease)
	require.NoError(t, err)
	defer s.releaseRestoreSource(source)
	require.Equal(t, "backend-a", source.backendName)
	require.False(t, s.releaseAttemptClaim(held.Claim().placement))
}

func TestClaimSettlementConsumesOnlyLiveTicket(t *testing.T) {
	const lease = "lease"
	for _, scenario := range []string{"confirm", "refuse"} {
		t.Run(scenario, func(t *testing.T) {
			s := newTestStore(t)
			requireAdmissionBaseline(t, s, "backend-a")
			op := requireOperationID(t, "8712")
			id := lifecycleIDFromOperation(t, op)
			tok := requireTypedAttempt(t, s, lease, "backend-a", op)
			confirmed, err := confirmAttemptForTest(s, tok)
			require.NoError(t, err)
			require.True(t, confirmed)
			settle := s.confirmClaimedAttempt
			if scenario == "refuse" {
				settle = s.refuseClaimedAttempt
			}
			acquire := func() AttemptClaim {
				t.Helper()
				claim, ok, err := s.claimAttempt(lease, op)
				require.NoError(t, err)
				require.True(t, ok)
				return claim
			}
			old := acquire()
			require.True(t, s.releaseAttemptClaim(old))
			current := acquire()
			require.NotEqual(t, old.nonce, current.nonce)
			ok, err := settle(old)
			require.NoError(t, err)
			require.False(t, ok)
			require.Equal(t, current, s.attemptClaims[lease].claim)
			ok, err = settle(current)
			require.NoError(t, err)
			require.True(t, ok)
			require.NotContains(t, s.attemptClaims, lease)
			revoked := acquire()
			retired, err := s.retireLifecycle(lease, id)
			require.NoError(t, err)
			require.True(t, retired.RetiredNow())
			ok, err = s.attestClaimedAttempt(revoked, attemptClaimConfirmedGeneration)
			require.NoError(t, err)
			require.False(t, ok)
			require.Equal(t, revoked, s.attemptClaims[lease].claim, "attestation must not consume the slot")
			ok, err = settle(revoked)
			require.NoError(t, err)
			require.False(t, ok)
			require.NotContains(t, s.attemptClaims, lease)
			requireLifecycleVerdict(t, s, lease, id, LifecycleVerdictRetired)
		})
	}
}
