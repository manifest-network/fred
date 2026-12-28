package shared

import (
	"math"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

// A closed export is quiescent for abort and permanently ineligible
// for another transfer. Never encode this phase on the destination.
const workerExportClosed workerPhase = "stop"

func (e epochCheckpoint) closeExportSet(last migration.Transfer) (epochCheckpoint, error) {
	set, err := transferSet(last)
	if err != nil || e.Epoch != last.Epoch || e.Volume != last.Volume || e.SetSHA256 != set ||
		!validCheckpointDigest(e.Checksum) || !exportEpochs.validWorker(e) {
		return epochCheckpoint{}, ErrTransferConflict
	}
	switch e.Phase {
	case workerUnused, workerDrained, workerExportClosed:
		e.Phase = workerExportClosed
		return e, nil
	default:
		return epochCheckpoint{}, ErrTransferBusy
	}
}

// Recheck the owner at the sink as well. A stale caller cannot overwrite
// a concurrent closure by presenting a precomputed higher epoch.
func (r migrationSourceRecord) requireExportAdvance(tx *bolt.Tx, key string) error {
	before, err := readSourceMetadata(tx, key)
	if err != nil {
		return err
	}
	if before == nil || before.pinIdentity() != r.pinIdentity() {
		return errInvalidCheckpoint
	}
	previous, next := before.exportCheckpoint, r.exportCheckpoint
	if previous.Phase == workerExportClosed || !previous.epochSettled() ||
		previous.Epoch == math.MaxUint64 || next.Epoch != previous.Epoch+1 ||
		(previous.Epoch != 0 && previous.SetSHA256 != next.SetSHA256) {
		return errInvalidCheckpoint
	}
	return nil
}
