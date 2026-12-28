package shared

import (
	"bytes"
	"encoding/json"
	"math"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
)

// A recovery reader is local to B. It must never spend a transfer epoch
// or replace the last worker's domain. The owner keeps the revision even
// after release so a stale observation cannot claim the same member twice.
type readerHold struct {
	Ordinal     int    `json:"ordinal"`
	DeviceMajor uint32 `json:"device_major"`
	DeviceMinor uint32 `json:"device_minor"`
	GroupSHA256 string `json:"group_sha256"`
}

func (h readerHold) valid() bool {
	return h.DeviceMajor != 0 && h.Ordinal > 0 && h.Ordinal <= backend.MaxOperationQuantity && validCheckpointDigest(h.GroupSHA256)
}

// The owner and checkpoint are written together. An odd revision means
// the reader may exist. Reserve the following even value for retirement.
func (r destinationRecord) validReaderRevision() bool {
	h, p := r.importCheckpoint.Reading, r.Received
	if p == nil {
		return h == (readerHold{})
	}
	if p.ReaderRevision%2 == 0 {
		return h == (readerHold{})
	}
	return p.ReaderRevision != math.MaxUint64 && r.importCheckpoint.workerSettled() && h.valid() && h.Ordinal <= len(p.Members)
}

// A reader changes only the inspection revision and its own hold. Compare
// against both canonical rows read in this write transaction. Neither the
// former worker phase nor the epoch sequence can advance on this path.
func (r destinationRecord) encodeReaderChange(tx *bolt.Tx, key string, before *destinationRecord) ([]byte, error) {
	if before != nil && before.Received != nil && !r.active() {
		return nil, ErrTransferBusy
	}
	if before == nil || before.Received == nil || r.Received == nil || r.Phase != before.Phase || !r.validReaderRevision() {
		return nil, errInvalidCheckpoint
	}
	prior := before.importCheckpoint
	if !prior.workerSettled() || before.Received.ReaderRevision >= math.MaxUint64-1 {
		return nil, errInvalidCheckpoint
	}
	prior.Reading = r.importCheckpoint.Reading
	if prior != r.importCheckpoint {
		return nil, errInvalidCheckpoint
	}
	// Rebuild the only acceptable owner. The checksum above is still the
	// original one. epochBody will bind the replacement to this new owner.
	want := *before
	prefix := *before.Received
	prefix.ReaderRevision++
	want.Received = &prefix
	want.Phase = prior.importMarker()
	r.Phase = want.Phase
	expected, err := json.Marshal(want)
	if err != nil {
		return nil, err
	}
	owner, err := json.Marshal(r)
	if err != nil || !bytes.Equal(expected, owner) {
		return nil, errInvalidCheckpoint
	}
	body, err := importEpochs.epochBody(key, owner, prior)
	if err != nil {
		return nil, err
	}
	bucket := tx.Bucket([]byte(importEpochs))
	if bucket == nil {
		return nil, errInvalidCheckpoint
	}
	return owner, bucket.Put([]byte(key), body)
}
