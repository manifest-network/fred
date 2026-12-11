package api

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/testutil"
	"github.com/manifest-network/fred/internal/util"
)

func TestFutureDatedTokenReplayRemainsConsumedAcrossRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "tokens.db")
		tracker, err := NewTokenTracker(TokenTrackerConfig{DBPath: path})
		require.NoError(t, err)
		key := testutil.NewTestKeyPair("future-replay")
		encoded := testutil.CreateTestToken(key, testutil.ValidUUID1, time.Now().Add(MaxFutureClockSkew))
		token, err := ParseAuthToken(encoded)
		require.NoError(t, err)
		require.NoError(t, token.Validate("manifest"))
		require.Equal(t, time.Unix(token.Timestamp, 0).Add(MaxTokenAge), token.replay.expiresAt)
		claim, matched := token.ReplayClaimForLease(testutil.ValidUUID1)
		require.True(t, matched)
		require.NoError(t, tracker.TryUse(claim))
		time.Sleep(MaxTokenAge + time.Second)
		require.NoError(t, tracker.Close())
		tracker, err = NewTokenTracker(TokenTrackerConfig{DBPath: path})
		require.NoError(t, err)
		defer tracker.Close()
		replayed, err := ParseAuthToken(encoded)
		require.NoError(t, err)
		require.NoError(t, replayed.Validate("manifest"), "token is still inside its signed validity window")
		replayedClaim, matched := replayed.ReplayClaimForLease(testutil.ValidUUID1)
		require.True(t, matched)
		require.ErrorIs(t, tracker.TryUse(replayedClaim), ErrTokenAlreadyUsed)
		time.Sleep(time.Until(token.replay.expiresAt))
		require.ErrorIs(t, tracker.TryUse(claim), ErrInvalidReplayClaim)
		require.Error(t, replayed.Validate("manifest"))
		require.Equal(t, TokenReplayClaim{}, replayed.replay, "failed revalidation revokes the cached claim")
	})
}

func TestReplayTrackerRetainsLegacyRowsThroughFutureSkew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "tokens.db")
		tracker, err := NewTokenTracker(TokenTrackerConfig{DBPath: path})
		require.NoError(t, err)
		claim := LeaseReplayClaim{
			claim:     TokenReplayClaim{signature: "legacy-canonical-signature", expiresAt: time.Now().Add(MaxTokenAge + MaxFutureClockSkew)},
			leaseUUID: testutil.ValidUUID1,
		}
		require.NoError(t, tracker.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket(bucketName).Put([]byte(claim.claim.signature), util.TimeToBytes(time.Now().Add(MaxTokenAge)))
		}))
		require.NoError(t, tracker.Close())
		time.Sleep(MaxTokenAge + time.Second)
		tracker, err = NewTokenTracker(TokenTrackerConfig{DBPath: path})
		require.NoError(t, err)
		defer tracker.Close()
		require.ErrorIs(t, tracker.TryUse(claim), ErrTokenAlreadyUsed)
		time.Sleep(MaxFutureClockSkew)
		require.NoError(t, tracker.cleanup())
		require.NoError(t, tracker.db.View(func(tx *bolt.Tx) error {
			require.Nil(t, tx.Bucket(bucketName).Get([]byte(claim.claim.signature)))
			return nil
		}))
	})
}

func TestAuthenticateLeaseToken_LeaseUUIDMismatchDoesNotConsumeReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.db")
	tracker, err := NewTokenTracker(TokenTrackerConfig{DBPath: path})
	require.NoError(t, err)
	defer tracker.Close()

	h := &Handlers{
		bech32Prefix: "manifest",
		tokenTracker: tracker,
	}
	key := testutil.NewTestKeyPair("mismatch-replay")
	encoded := testutil.CreateTestToken(key, testutil.ValidUUID1, time.Now())

	wrongReq := httptest.NewRequest(http.MethodGet, "/v1/leases/"+testutil.ValidUUID2+"/status", nil)
	wrongReq.Header.Set("Authorization", "Bearer "+encoded)
	_, status, err := h.authenticateLeaseToken(wrongReq, testutil.ValidUUID2, true)
	require.Error(t, err)
	require.Equal(t, http.StatusUnauthorized, status)

	// The same token must still succeed for its intended lease UUID.
	rightReq := httptest.NewRequest(http.MethodGet, "/v1/leases/"+testutil.ValidUUID1+"/status", nil)
	rightReq.Header.Set("Authorization", "Bearer "+encoded)
	tok, status, err := h.authenticateLeaseToken(rightReq, testutil.ValidUUID1, true)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, testutil.ValidUUID1, tok.LeaseUUID)
}

func TestAuthToken_ReplayClaimUsesSignedLeaseUUIDNotMutatedField(t *testing.T) {
	kp := testutil.NewTestKeyPair("signed-lease-binding")
	encoded := testutil.CreateTestToken(kp, testutil.ValidUUID1, time.Now())

	tok, err := ParseAuthToken(encoded)
	require.NoError(t, err)
	require.NoError(t, tok.Validate("manifest"))

	// Mutating the exported field after validation must not authorize a claim
	// for a different lease UUID.
	tok.LeaseUUID = testutil.ValidUUID2
	_, ok := tok.ReplayClaimForLease(testutil.ValidUUID2)
	require.False(t, ok, "mutated LeaseUUID must not mint a replay claim for another lease")

	claim, ok := tok.ReplayClaimForLease(testutil.ValidUUID1)
	require.True(t, ok, "original signed lease UUID must still mint a valid replay claim")
	require.Equal(t, testutil.ValidUUID1, claim.leaseUUID)
}
