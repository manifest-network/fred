package shared

import (
	"slices"
	"time"

	"github.com/manifest-network/fred/internal/backend"
)

// The retention store has no raw writer in production. Storage tests keep
// these package-local helpers to write malformed and historical rows, and to
// claim on a store that has no storage identity.
func (s *RetentionStore) putForTest(entry RetentionEntry) error { return s.putUnsafe(entry) }

func (s *RetentionStore) putActiveMergedForTest(entry RetentionEntry) (bool, error) {
	return s.putActiveMerged(entry, nil)
}

func (s *RetentionStore) deleteForTest(orig string) error { return s.deleteUnsafe(orig) }

// claimForRestoreWithAuthorityForTest runs the claim transaction production
// runs, with the destination authority given by hand where production takes
// it from a sealed operation claim.
func (s *RetentionStore) claimForRestoreWithAuthorityForTest(
	orig, destination string,
	maxAge time.Duration,
	destinationItems []backend.LeaseItem,
	destinationProfiles []SKUResourceSnapshot,
	operationID OperationID,
	callbackURL, lifecycleCallbackURL string,
) (*RetentionEntry, error) {
	proof, err := s.claimForRestoreWithAuthority(
		orig, destination, maxAge,
		slices.Clone(destinationItems), CloneSKUResourceSnapshot(destinationProfiles),
		operationID, callbackURL, lifecycleCallbackURL, time.Now(), 0,
	)
	if err != nil {
		return nil, err
	}
	entry := proof.Entry()
	return &entry, nil
}
