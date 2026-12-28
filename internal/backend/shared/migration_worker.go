package shared

import (
	"bytes"
	"encoding/hex"
	"encoding/json"

	"github.com/manifest-network/fred/internal/migration"
)

// A claim means that a process may exist. An empty receiver group only
// proves that the possible writer is gone. Until the stage is dealt with,
// a dirty checkpoint still blocks another epoch and every refund.
const (
	workerClaimed      workerPhase      = "claimed"
	workerDirty        workerPhase      = "dirty"
	destinationWorking destinationPhase = "work"
	destinationDirty   destinationPhase = "dirt"
)

func (j epochJournal) validWorker(e epochCheckpoint) bool {
	if e.Reading != (readerHold{}) && (j != importEpochs || !e.workerSettled() || !e.Reading.valid()) {
		return false
	}
	switch e.Phase {
	case workerAdmitted, workerUnused:
		return e.DomainSHA256 == ""
	case workerExportClosed:
		return j == exportEpochs && (e.DomainSHA256 == "" || validCheckpointDigest(e.DomainSHA256))
	case workerDrained:
		if e.DomainSHA256 == "" {
			return true
		}
		if j != exportEpochs {
			return false
		}
	case workerDirty, workerReceived, workerCleared:
		if j != importEpochs {
			return false
		}
	case workerClaimed:
	default:
		return false
	}
	return validCheckpointDigest(e.DomainSHA256)
}

func validCheckpointDigest(stamp string) bool {
	if len(stamp) != 64 {
		return false
	}
	var digest [32]byte
	_, err := hex.Decode(digest[:], []byte(stamp))
	return err == nil && digest != [32]byte{} && hex.EncodeToString(digest[:]) == stamp
}

// At a fixed epoch, allow only the exact predecessor. In particular an
// old, unchecked worker cannot be reclassified as an unused admission.
// The prior checksum travels with the proposed change until writeEpoch.
func (j epochJournal) requirePreviousWorker(e epochCheckpoint, previous []byte) error {
	if e.Checksum == "" || !j.validWorker(e) {
		return errInvalidCheckpoint
	}
	switch e.Phase {
	case workerExportClosed:
		var prior epochCheckpoint
		if err := decodeStrictAuthoritativeObject(previous, epochSlot, &prior); err != nil || !j.validWorker(prior) ||
			(prior.Phase != workerUnused && prior.Phase != workerDrained) {
			return errInvalidCheckpoint
		}
		// Keep the exact old stamp and checksum. Only the phase can change.
		e.Phase = prior.Phase
	case workerClaimed:
		e.Phase, e.DomainSHA256 = workerAdmitted, ""
	case workerReceived, workerCleared:
		e.Phase = workerDirty
	case workerDirty:
		e.Phase = workerClaimed
	case workerDrained:
		e.Phase = workerAdmitted
		if e.DomainSHA256 != "" {
			e.Phase = workerClaimed
		}
	default:
		return errInvalidCheckpoint
	}
	expected, err := json.Marshal(e)
	if err != nil || !bytes.Equal(previous, expected) {
		return errInvalidCheckpoint
	}
	return nil
}

func (e epochCheckpoint) importMarker() destinationPhase {
	switch e.Phase {
	case workerDrained:
		return destinationDrained
	case workerClaimed:
		return destinationWorking
	case workerReceived:
		return destinationReceived
	case workerCleared:
		return destinationCleared
	case workerDirty:
		return destinationDirty
	default:
		return destinationPulling
	}
}

func (e epochCheckpoint) spendLaunch(scope migration.Transfer, stamp string) (epochCheckpoint, error) {
	if !validCheckpointDigest(stamp) {
		return epochCheckpoint{}, ErrTransferConflict
	}
	if err := e.requireWorker(scope); err != nil {
		return epochCheckpoint{}, err
	}
	e.Phase, e.DomainSHA256 = workerClaimed, stamp
	return e, nil
}

func (j epochJournal) afterWorker(e epochCheckpoint, stamp string) (epochCheckpoint, error) {
	if e.Phase != workerClaimed || e.DomainSHA256 != stamp || !validCheckpointDigest(stamp) {
		return epochCheckpoint{}, ErrTransferBusy
	}
	switch j {
	case exportEpochs:
		e.Phase = workerDrained
	case importEpochs:
		e.Phase = workerDirty
	default:
		return epochCheckpoint{}, ErrTransferConflict
	}
	return e, nil
}

func (j epochJournal) reconcileWorker(e epochCheckpoint, scope migration.Transfer, guard workerGuard) (epochCheckpoint, error) {
	if e.Reading != (readerHold{}) {
		return epochCheckpoint{}, ErrTransferBusy
	}
	set, err := transferSet(scope)
	if err != nil || e.SetSHA256 != set || e.Volume != scope.Volume || e.Epoch != scope.Epoch || !j.validWorker(e) {
		return epochCheckpoint{}, ErrTransferConflict
	}
	// A guarded export must refer to a launch. Recheck the original
	// domain even on replay. Revoking an unused admission leaves no
	// domain stamp and cannot be mistaken for a claimed sender drain.
	sender := j == exportEpochs && guard != (workerGuard{})
	switch e.Phase {
	case workerDirty, workerReceived, workerCleared:
		return e, nil
	case workerAdmitted:
		if sender {
			return epochCheckpoint{}, ErrTransferConflict
		}
		e.Phase = workerDrained
		return e, nil
	case workerDrained:
		if !sender {
			return e, nil
		}
		if e.DomainSHA256 == "" {
			return epochCheckpoint{}, ErrTransferConflict
		}
	case workerClaimed:
		// Both live claims and guarded replays require a vacant domain.
	default:
		return epochCheckpoint{}, ErrTransferConflict
	}
	local := scope.Source.Intent.Source
	if j == importEpochs {
		local = scope.Source.Intent.Destination
	}
	stamp, err := guard.checkWorker(local)
	if err != nil || stamp != e.DomainSHA256 {
		return epochCheckpoint{}, ErrTransferBusy
	}
	if e.Phase == workerDrained {
		return e, nil
	}
	return j.afterWorker(e, stamp)
}
