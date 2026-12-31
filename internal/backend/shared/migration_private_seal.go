package shared

import (
	"bytes"
	"encoding/json"

	bolt "go.etcd.io/bbolt"
)

// PrivateImportSeal is an observation of one sealed, still fully charged
// booking at this open store. It grants neither activation nor cleanup.
type PrivateImportSeal struct {
	sealStore      *RetentionStore
	sealKey        string
	sealFence      uint64
	sealCheckpoint string
	sealPosition   transferPosition
}

// The four-byte marker replaces "good" or "pull" in the same owner
// record. The import epoch still describes the last transfer. It now
// commits to a sealed set. No additional slot or epoch is spent.
const destinationSealed destinationPhase = "seal"

// A transient, local transaction input. Never hydrate a permission to
// seal from the on-disk marker. Only the owner of the fresh ordered pass
// can supply the checked predecessor and its starting reader revision.
type sealTransition struct {
	priorCheckpoint string
	startRevision   uint64
}

func (r destinationRecord) completeImportPrefix() bool {
	p, e := r.Received, r.importCheckpoint
	return p != nil && p.Durable > 0 && len(p.Members) == p.Durable &&
		(e.Phase == workerReceived || e.Phase == workerUnused) &&
		e.epochSettled() && r.validReaderRevision()
}

// Validation temporarily recovers the original booking shape on a
// value copy. Do not expose that open phase to any caller.
func (r destinationRecord) validatedSealOrigin() (destinationPhase, error) {
	if !r.completeImportPrefix() || r.Received.ReaderRevision/2 < uint64(r.Received.Durable) {
		return "", errInvalidCheckpoint
	}
	if r.Running != nil {
		return destinationBound, nil
	}
	return destinationHeld, nil
}

func (c sealTransition) matchesPass(r *destinationRecord) bool {
	if r == nil || (r.Phase != destinationHeld && r.Phase != destinationBound) ||
		!r.completeImportPrefix() || !validCheckpointDigest(c.priorCheckpoint) ||
		r.importCheckpoint.Checksum != c.priorCheckpoint {
		return false
	}
	end := r.Received.ReaderRevision
	return c.startRevision <= end && end-c.startRevision == 2*uint64(r.Received.Durable)
}

// A seal may change only the owner marker and its matching checksum.
// Compare with a separate decode inside the write transaction, never
// with a copy sharing the caller's prefix slice.
func (r destinationRecord) encodePrivateSeal(tx *bolt.Tx, key string, prior *destinationRecord) ([]byte, error) {
	if r.Phase != destinationSealed || !r.sealing.matchesPass(prior) || r.importCheckpoint != prior.importCheckpoint {
		return nil, errInvalidCheckpoint
	}
	want := *prior
	want.Phase = destinationSealed
	expected, err := json.Marshal(want)
	if err != nil {
		return nil, err
	}
	owner, err := json.Marshal(r)
	if err != nil || !bytes.Equal(owner, expected) {
		return nil, errInvalidCheckpoint
	}
	return r.replaceImportOwner(tx, key, owner)
}

// Used only after comparing the complete predecessor in this transaction.
// Reader and seal transitions never advance the transfer epoch sequence.
func (r destinationRecord) replaceImportOwner(tx *bolt.Tx, key string, owner []byte) ([]byte, error) {
	body, err := importEpochs.epochBody(key, owner, r.importCheckpoint)
	if err != nil {
		return nil, err
	}
	bucket := tx.Bucket([]byte(importEpochs))
	if bucket == nil {
		return nil, errInvalidCheckpoint
	}
	return owner, bucket.Put([]byte(key), body)
}
