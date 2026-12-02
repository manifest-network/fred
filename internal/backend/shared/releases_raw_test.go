package shared

import (
	"errors"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
)

// Raw release-history writers for this package's tests. Production appends a
// release only through an operation or maintenance settlement. These seed exact
// histories through the planner those settlements use
// (planAppendedReleaseHistory), so a seeded history obeys the same version,
// validation and compaction rules as a committed one.

// append adds r with the status it carries, without superseding anything.
func (s *ReleaseStore) append(leaseUUID string, r Release) error {
	return s.appendWithinLimit(leaseUUID, r, false, backend.MaxStoredReleaseHistoryBytes)
}

// appendActive supersedes every prior active release and appends r as the
// active one, which is what a committed provision or restore does.
func (s *ReleaseStore) appendActive(leaseUUID string, r Release) error {
	if r.Status != "" && r.Status != "active" {
		return errors.New("active release append requires active or empty status")
	}
	r.Status = "active"
	return s.appendWithinLimit(leaseUUID, r, true, backend.MaxStoredReleaseHistoryBytes)
}

func (s *ReleaseStore) appendWithinLimit(
	leaseUUID string,
	r Release,
	supersedeActive bool,
	limitBytes int,
) error {
	if err := s.requireCanonicalLeaseUUID(leaseUUID); err != nil {
		return err
	}
	if err := validateAppendRelease(r); err != nil {
		return err
	}
	r = cloneRelease(r)
	return s.update(func(tx *bolt.Tx) error {
		b := tx.Bucket(releasesBucketName)
		releases, _, err := planAppendedReleaseHistory(
			b.Get([]byte(leaseUUID)),
			leaseUUID,
			r,
			supersedeActive,
			releaseHistoryCapacityCutoff(s.maxAge, time.Now()),
			limitBytes,
		)
		if err != nil {
			return err
		}
		encoded, err := encodeReleaseHistoryWithinLimit(releases, limitBytes)
		if err != nil {
			return fmt.Errorf("failed to marshal releases: %w", err)
		}
		return b.Put([]byte(leaseUUID), encoded)
	})
}

// latestRelease returns the newest release of a lease, or nil when it has none.
func latestRelease(s *ReleaseStore, leaseUUID string) (*Release, error) {
	releases, err := s.List(leaseUUID)
	if err != nil || len(releases) == 0 {
		return nil, err
	}
	return &releases[len(releases)-1], nil
}

// rewriteLatestStatus changes the newest release's status in place, with no
// validation: the drift a settlement proof has to detect. No production path
// writes a status this way.
func (s *ReleaseStore) rewriteLatestStatus(leaseUUID, status string) error {
	return s.update(func(tx *bolt.Tx) error {
		b := tx.Bucket(releasesBucketName)
		releases, err := decodeReleaseHistory(b.Get([]byte(leaseUUID)))
		if err != nil {
			return err
		}
		releases[len(releases)-1].Status = status
		encoded, err := marshalReleaseHistory(releases)
		if err != nil {
			return err
		}
		return b.Put([]byte(leaseUUID), encoded)
	})
}

// deleteHistory removes a lease's whole release history, which production does
// only through a close settlement's fenced transition.
func (s *ReleaseStore) deleteHistory(leaseUUID string) error {
	return s.update(func(tx *bolt.Tx) error {
		return tx.Bucket(releasesBucketName).Delete([]byte(leaseUUID))
	})
}
