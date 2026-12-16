package shared

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"sync/atomic"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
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
	switch e.Phase {
	case workerAdmitted, workerUnused:
		return e.DomainSHA256 == ""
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

// A guard borrows the kernel lock for the duration of one operation.
// It carries no authority to open a volume or to launch a program.
type workerGuard struct {
	idleGroup    worker.Idle
	volumeDevice worker.Device
}

// The kernel lease is scoped to this call. An escaped guard cannot
// recheck on another device or after the descriptor has been closed.
func withinWorkerDomain(ctx context.Context, domain worker.Domain, local migration.Peer, device worker.Device, action func(workerGuard) error) error {
	if action == nil {
		return ErrTransferConflict
	}
	return domain.WithIdle(ctx, local, device, func(idle worker.Idle) error {
		return action(workerGuard{idleGroup: idle, volumeDevice: device})
	})
}

func (g workerGuard) checkWorker(peer migration.Peer) (string, error) {
	return g.idleGroup.Check(peer, g.volumeDevice)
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
	set, err := transferSet(scope)
	if err != nil || e.SetSHA256 != set || e.Volume != scope.Volume || e.Epoch != scope.Epoch || !j.validWorker(e) {
		return epochCheckpoint{}, ErrTransferConflict
	}
	switch e.Phase {
	case workerDrained, workerDirty, workerReceived, workerCleared:
		return e, nil
	case workerAdmitted:
		e.Phase = workerDrained
		return e, nil
	case workerClaimed:
		local := scope.Source.Intent.Source
		if j == importEpochs {
			local = scope.Source.Intent.Destination
		}
		stamp, err := guard.checkWorker(local)
		if err != nil {
			return epochCheckpoint{}, ErrTransferBusy
		}
		return j.afterWorker(e, stamp)
	default:
		return epochCheckpoint{}, ErrTransferConflict
	}
}

// Keep roles and the exact borrowed lock separate even after commit.
// A copied paired receipt no longer passes Current after a successful
// claim. A launch must still check the grant and lock at point of use.
type exportLaunch struct {
	sendingPair PairedExport
	launchGuard workerGuard
	transfer    migration.Transfer
}
type importLaunch struct {
	preparationSpent *atomic.Bool
	pullingPair      PairedImport
	launchGuard      workerGuard
	transfer         migration.Transfer
}

func (g workerGuard) claimExport(p PairedExport) (exportLaunch, error) {
	var none exportLaunch
	scope, err := p.Current()
	if err != nil {
		return none, err
	}
	v := p.exportAttemptReceipt.sending
	s := v.settlement
	unlock := s.lockMigrationSource(v.pin.sourceClaim.Request.Intent.SourceLease)
	defer unlock()
	source, volumes, err := s.currentExportLocked(v.pin, v.target)
	if err != nil {
		return none, err
	}
	err = s.retentions.update(func(tx *bolt.Tx) error {
		current, err := v.pin.exportOwner(tx)
		if err != nil {
			return err
		}
		if err := v.pin.checkExportScope(source, volumes, scope); err != nil {
			return err
		}
		stamp, err := g.checkWorker(scope.Source.Intent.Source)
		if err != nil {
			return err
		}
		grant, err := stream.ConfirmExport(v.channel, s.retentions.migrationAuthority)
		if err != nil || grant != scope {
			return ErrTransferConflict
		}
		current.exportCheckpoint, err = current.exportCheckpoint.spendLaunch(scope, stamp)
		if err != nil {
			return err
		}
		return writeMigrationSource(tx.Bucket(migrationSourcesBucket), *current)
	})
	if err != nil {
		return none, err
	}
	return exportLaunch{sendingPair: p, launchGuard: g, transfer: scope}, nil
}

func (g workerGuard) claimImport(p PairedImport) (importLaunch, error) {
	var none importLaunch
	scope, err := p.Current()
	if err != nil {
		return none, err
	}
	v := p.importAttemptReceipt.pulling
	s := v.store
	err = s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		r, err := s.importOwner(tx, s, scope.Source.Intent.Key(), scope.DestinationFence)
		if err != nil {
			return nil, err
		}
		if err := r.checkImportInstance(scope); err != nil {
			return nil, err
		}
		stamp, err := g.checkWorker(scope.Source.Intent.Destination)
		if err != nil {
			return nil, err
		}
		grant, err := stream.ConfirmImport(v.channel, s.migrationAuthority)
		if err != nil || grant != scope {
			return nil, ErrTransferConflict
		}
		r.importCheckpoint, err = r.importCheckpoint.spendLaunch(scope, stamp)
		if err != nil {
			return nil, err
		}
		return r, nil
	})
	if err != nil {
		return none, err
	}
	return importLaunch{preparationSpent: new(atomic.Bool), pullingPair: p, launchGuard: g, transfer: scope}, nil
}
