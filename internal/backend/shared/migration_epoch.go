package shared

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
)

// Each role has at most one bounded checkpoint per live owner. Reuse the
// key and keep the marker no larger than the old phase. This works even
// when the owner journal has spent its last row and its last byte.
// The marker and the checkpoint always change in one bbolt transaction.
type epochJournal string

const (
	exportEpochs       epochJournal     = "migration_export_epochs_v1"
	importEpochs       epochJournal     = "migration_import_epochs_v1"
	sourceSending      sourcePhase      = "send"
	destinationPulling destinationPhase = "pull"
)

var (
	errInvalidCheckpoint = errors.New("inconsistent migration transfer checkpoint")
	ErrTransferBusy      = errors.New("migration transfer requires proof of worker drain")
)

type workerPhase string

const (
	workerUnused   workerPhase = "" // the original retirement-only encoding
	workerAdmitted workerPhase = "admitted"
)

// The set digest covers the entire transfer except ordinal and epoch.
// The separate checksum binds this checkpoint to the exact encoded owner
// and role. Neither digest is authority to start, drain or discard.
type epochCheckpoint struct {
	Phase        workerPhase `json:"phase,omitempty"`
	DomainSHA256 string      `json:"domain_sha256,omitempty"`
	SetSHA256    string      `json:"set_sha256"`
	Epoch        uint64      `json:"epoch"`
	Volume       int         `json:"volume"`
	Checksum     string      `json:"checksum"`
	Reading      readerHold  `json:"reading,omitzero"`
}

// A terminal observation needs both the set and the exact last local
// position. An unused retirement can follow the last recorded member.
// Keep the worker state and the owner's checksum in their own journal.
type transferPosition struct {
	set    string
	volume int
	epoch  uint64
}

func (e epochCheckpoint) transferPosition() transferPosition {
	return transferPosition{set: e.SetSHA256, volume: e.Volume, epoch: e.Epoch}
}

func (p transferPosition) matchesTransfer(last migration.Transfer) bool {
	if p.epoch != last.Epoch || p.volume != last.Volume {
		return false
	}
	set, err := transferSet(last)
	return err == nil && p.set == set
}

func transferSet(scope migration.Transfer) (string, error) {
	if err := scope.Validate(); err != nil {
		return "", err
	}
	scope.Epoch, scope.Volume = 1, 1
	sum, err := scope.Digest()
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(sum[:]), nil
}

// Never accept an epoch hole. A new volume also needs the next number.
// Duplicate retirement is idempotent only for the same exact volume.
func (e epochCheckpoint) next(scope migration.Transfer) error {
	if e.Phase == workerExportClosed {
		return ErrTransferConflict
	}
	if !e.epochSettled() {
		return ErrTransferBusy
	}
	set, err := transferSet(scope)
	if err != nil || (e.Epoch > 0 && e.SetSHA256 != set) ||
		e.Epoch == math.MaxUint64 || scope.Epoch != e.Epoch+1 {
		return ErrTransferConflict
	}
	return nil
}

func (e epochCheckpoint) retireUnused(scope migration.Transfer) (epochCheckpoint, error) {
	if e.Phase == workerExportClosed {
		return epochCheckpoint{}, ErrTransferConflict
	}
	if !e.epochSettled() {
		return epochCheckpoint{}, ErrTransferBusy
	}
	set, err := transferSet(scope)
	if err != nil {
		return epochCheckpoint{}, err
	}
	if e.Epoch == scope.Epoch && e.Volume == scope.Volume && e.SetSHA256 == set {
		return e, nil
	}
	if err := e.next(scope); err != nil {
		return epochCheckpoint{}, err
	}
	return epochCheckpoint{SetSHA256: set, Epoch: scope.Epoch, Volume: scope.Volume}, nil
}

func (j epochJournal) checksum(raw []byte, e epochCheckpoint) (string, error) {
	e.Checksum = ""
	body, err := json.Marshal(struct {
		Journal epochJournal
		Owner   string
		Record  epochCheckpoint
	}{j, sourceDigest(raw), e})
	if err != nil {
		return "", err
	}
	return sourceDigest(body), nil
}

func (j epochJournal) readEpoch(tx *bolt.Tx, key string, owner []byte, marked bool) (epochCheckpoint, error) {
	var none epochCheckpoint
	var raw []byte
	if bucket := tx.Bucket([]byte(j)); bucket != nil {
		raw = bucket.Get([]byte(key))
		if raw == nil && bucket.Bucket([]byte(key)) != nil {
			return none, errInvalidCheckpoint
		}
	}
	if marked != (raw != nil) {
		return none, errInvalidCheckpoint
	}
	if !marked {
		return none, nil
	}
	var e epochCheckpoint
	if err := decodeStrictAuthoritativeObject(raw, epochSlot, &e); err != nil {
		return none, err
	}
	encoded, err := json.Marshal(e)
	if err != nil || !j.validWorker(e) || !bytes.Equal(raw, encoded) || len(key)+len(raw) > epochSlot ||
		e.Epoch == 0 || e.Volume < 1 || e.Volume > backend.MaxOperationQuantity {
		return none, errInvalidCheckpoint
	}
	digest, err := hex.DecodeString(e.SetSHA256)
	if err != nil || len(digest) != sha256.Size || hex.EncodeToString(digest) != e.SetSHA256 || bytes.Equal(digest, make([]byte, sha256.Size)) {
		return none, errInvalidCheckpoint
	}
	checksum, err := j.checksum(owner, e)
	if err != nil || checksum != e.Checksum {
		return none, errInvalidCheckpoint
	}
	return e, nil
}

const epochSlot = maxAuthoritativeInspectionBytes / maxAuthoritativeInspectionRows

func (j epochJournal) epochBody(key string, owner []byte, e epochCheckpoint) ([]byte, error) {
	if !j.validWorker(e) {
		return nil, errInvalidCheckpoint
	}
	checksum, err := j.checksum(owner, e)
	if err != nil {
		return nil, err
	}
	e.Checksum = checksum
	body, err := json.Marshal(e)
	if err != nil || len(key)+len(body) > epochSlot {
		return nil, errInvalidCheckpoint
	}
	return body, nil
}

func (j epochJournal) writeEpoch(tx *bolt.Tx, key string, owner []byte, e epochCheckpoint) error {
	if e.Reading != (readerHold{}) {
		return errInvalidCheckpoint
	}
	body, err := j.epochBody(key, owner, e)
	if err != nil {
		return err
	}
	bucket, err := tx.CreateBucketIfNotExists([]byte(j))
	if err != nil {
		return err
	}
	if e.Phase != workerAdmitted && e.Phase != workerUnused {
		if err := j.requirePreviousWorker(e, bucket.Get([]byte(key))); err != nil {
			return err
		}
		return bucket.Put([]byte(key), body)
	}
	// Each new retirement or admission raises one live owner's high-water mark by
	// exactly one. Keep their sum separately so substituting an older
	// but individually valid row is detected during recovery.
	if bucket.Sequence() == math.MaxUint64 {
		return errors.New("migration transfer epoch budget exhausted")
	}
	if err := bucket.SetSequence(bucket.Sequence() + 1); err != nil {
		return err
	}
	return bucket.Put([]byte(key), body)
}

// Check the reverse edge during startup and offline inspection. The
// ordinary owner scan verifies the forward edge, encoding and checksum.
func (j epochJournal) requireEpochOwners(tx *bolt.Tx, parent []byte) error {
	b := tx.Bucket([]byte(j))
	if b == nil {
		return nil
	}
	owners := tx.Bucket(parent)
	budget := newStoppedAuthoritativeInspectionBudget()
	var total uint64
	if err := b.ForEach(func(k, v []byte) error {
		if err := budget.observe(k, v); err != nil {
			return err
		}
		if v == nil || owners == nil || owners.Get(k) == nil {
			return errInvalidCheckpoint
		}
		var e epochCheckpoint
		if err := decodeStrictAuthoritativeObject(v, epochSlot, &e); err != nil {
			return err
		}
		if e.Epoch == 0 || total > math.MaxUint64-e.Epoch {
			return errInvalidCheckpoint
		}
		total += e.Epoch
		return nil
	}); err != nil {
		return err
	}
	if total != b.Sequence() {
		return errInvalidCheckpoint
	}
	return nil
}

// An abort may delete an unused checkpoint only in the transaction that
// makes its owner permanently ineligible for transfer. Even an expired
// session can have left a live worker or private staging behind.
func (j epochJournal) dropUnused(tx *bolt.Tx, key string, e epochCheckpoint) error {
	if !e.epochSettled() {
		return ErrTransferBusy
	}
	b := tx.Bucket([]byte(j))
	// Settling or closing a worker changes the row without raising its
	// epoch. Require the exact observed predecessor, including its stamp.
	expected, err := json.Marshal(e)
	if err != nil || b == nil || e.Epoch == 0 || b.Sequence() < e.Epoch ||
		!bytes.Equal(b.Get([]byte(key)), expected) {
		return errInvalidCheckpoint
	}
	if err := b.SetSequence(b.Sequence() - e.Epoch); err != nil {
		return err
	}
	return b.Delete([]byte(key))
}

// Checkpoints are mutable. A pinned row is an immutable custody receipt.
// A fresh grant must be checked against the current checkpoint separately.
func (r migrationSourceRecord) pinIdentity() migrationSourceRecord {
	r.exportCheckpoint = epochCheckpoint{}
	return r
}

// Keep the owner the same size or smaller. While sending, the owner's
// single digest commits to both the protected retention and the current
// checkpoint. A valid older checkpoint cannot authorize a live retry or
// abort. Use a distinct prefix from the canonical JSON owner checksum.
func (e epochCheckpoint) exportCommitment(protected string) (string, error) {
	return exportEpochs.checksum([]byte("protected/"+protected), e)
}

func (r *migrationSourceRecord) decodeExportEpoch(tx *bolt.Tx, key string, raw []byte) error {
	marked := r.Phase == sourceSending
	e, err := exportEpochs.readEpoch(tx, key, raw, marked)
	if err != nil {
		return err
	}
	if !marked {
		if r.ExportSHA256 != "" {
			return errInvalidCheckpoint
		}
		return nil
	}
	rows := tx.Bucket(retentionBucketName)
	if rows == nil || r.ProtectedSHA256 != "" {
		return errInvalidCheckpoint
	}
	held := rows.Get([]byte(r.Request.Intent.SourceLease))
	if held == nil {
		return errInvalidCheckpoint
	}
	protected := sourceDigest(held)
	commitment, err := e.exportCommitment(protected)
	if err != nil || r.ExportSHA256 != commitment {
		return errInvalidCheckpoint
	}
	r.ProtectedSHA256, r.ExportSHA256 = protected, ""
	r.Phase = sourceHeld
	r.exportCheckpoint = e
	return nil
}

func (r *destinationRecord) decodeImportEpoch(tx *bolt.Tx, key string, raw []byte) error {
	marked := r.Phase == destinationPulling || r.Phase == destinationDrained || r.Phase == destinationWorking || r.Phase == destinationDirty ||
		r.Phase == destinationReceived || r.Phase == destinationCleared || r.hasPrivateSeal()
	e, err := importEpochs.readEpoch(tx, key, raw, marked)
	if err != nil {
		return err
	}
	if r.hasPrivateSeal() {
		r.importCheckpoint = e
		return nil
	}
	if marked {
		if r.Phase != e.importMarker() {
			return errInvalidCheckpoint
		}
		r.Phase = destinationHeld
		if r.Running != nil {
			r.Phase = destinationBound
		}
		r.importCheckpoint = e
	}
	return nil
}

func (r migrationSourceRecord) encodeExportEpoch(tx *bolt.Tx, key string) ([]byte, error) {
	e := r.exportCheckpoint
	if e.Epoch == 0 {
		return json.Marshal(r)
	}
	switch r.Phase {
	case sourceHeld:
		if e.Phase == workerUnused || e.Phase == workerAdmitted {
			if err := r.requireExportAdvance(tx, key); err != nil {
				return nil, err
			}
		}
		commitment, err := e.exportCommitment(r.ProtectedSHA256)
		if err != nil {
			return nil, err
		}
		r.ExportSHA256, r.ProtectedSHA256 = commitment, ""
		r.Phase = sourceSending
	case sourceRecoverable:
		if err := exportEpochs.dropUnused(tx, key, e); err != nil {
			return nil, err
		}
		return json.Marshal(r)
	default:
		return nil, errInvalidCheckpoint
	}
	body, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	return body, exportEpochs.writeEpoch(tx, key, body, e)
}

func (r destinationRecord) encodeImportEpoch(tx *bolt.Tx, key string) ([]byte, error) {
	before, _, err := readDestination(tx, key)
	if err != nil {
		return nil, err
	}
	if r.Phase == destinationFrozen {
		return r.encodeSnapshot(tx, key, before)
	}
	if r.FrozenLayout != nil || r.snapshotting != (PrivateImportSeal{}) {
		return nil, errInvalidCheckpoint
	}
	if before != nil && before.hasPrivateSeal() {
		return nil, ErrTransferBusy
	}
	if r.Phase == destinationSealed {
		return r.encodePrivateSeal(tx, key, before)
	}
	if r.sealing != (sealTransition{}) {
		return nil, errInvalidCheckpoint
	}
	e := r.importCheckpoint
	if e.Reading != (readerHold{}) || (before != nil && before.importCheckpoint.Reading != (readerHold{})) {
		return r.encodeReaderChange(tx, key, before)
	}
	if err := r.preserveReceived(before); err != nil {
		return nil, err
	}
	if e.Epoch == 0 {
		return json.Marshal(r)
	}
	switch r.Phase {
	case destinationHeld, destinationBound:
		r.Phase = e.importMarker()
	case destinationCanceled:
		if err := importEpochs.dropUnused(tx, key, e); err != nil {
			return nil, err
		}
		return json.Marshal(r)
	default:
		return nil, errInvalidCheckpoint
	}
	body, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	return body, importEpochs.writeEpoch(tx, key, body, e)
}
