package shared

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
)

// Keep the running hold with the lease mutation head. The final writer of
// that head can check ownership without opening another database or calling
// out to a service. Both buckets are absent until the first accepted request.
// Old binaries refuse the additional roots.
var (
	runningRequestsBucket = []byte("migration_running_requests_v1")
	runningOwnersBucket   = []byte("migration_running_owners_v1")
	// Mark the existing permanent UUID slot too. A missing owner index
	// must never make an ordinary mutation permissible.
	runningSlotMarker = []byte{2}
)

type runningPhase string

const (
	runningHeld          runningPhase = "held"
	runningArmed         runningPhase = "armed"
	runningPending       runningPhase = "awaiting_exclusion"
	runningReleased      runningPhase = "released"
	runningExcluded      runningPhase = "excluded"
	runningClosing       runningPhase = "closing"
	runningCancelClosing runningPhase = "closing_aborted"
	runningClosed        runningPhase = "closed"
	runningCancelClosed  runningPhase = "closed_aborted"
)

// A release and callback command remain opaque to the other host. The
// original request and fence are already present in the containing record.
type closeSubmission struct {
	DestinationFence  uint64 `json:"destination_fence"`
	TransactionSHA256 string `json:"transaction_sha256"`
}

type runningRecord struct {
	Source        migration.RunningSource `json:"source"`
	Fence         uint64                  `json:"fence"`
	Phase         runningPhase            `json:"phase"`
	DiskMB        int64                   `json:"disk_mb"`
	Partition     string                  `json:"partition,omitempty"`
	CloseIntentID string                  `json:"close_intent_id,omitempty"`
	Submission    *closeSubmission        `json:"submission,omitempty"`
}

func (r runningRecord) active() bool {
	return r.Phase == runningHeld || r.Phase == runningArmed || r.Phase == runningPending || r.closing() || r.closed()
}

func (r runningRecord) closing() bool {
	return r.Phase == runningClosing || r.Phase == runningCancelClosing
}

func (r runningRecord) closed() bool {
	return r.Phase == runningClosed || r.Phase == runningCancelClosed
}

func (r runningRecord) binding() migration.CloseBinding {
	if r.Submission == nil {
		return migration.CloseBinding{}
	}
	return migration.CloseBinding{
		Source: r.Source, SourceFence: r.Fence, DestinationFence: r.Submission.DestinationFence,
		TransactionSHA256: r.Submission.TransactionSHA256,
	}
}

func (r runningRecord) validate(tx *bolt.Tx, key string) error {
	i := r.Source.Intent
	if err := r.Source.Validate(); err != nil {
		return err
	}
	journal := tx.Bucket(runningRequestsBucket)
	identity := tx.Bucket(storeIdentityBucketName)
	if journal == nil || identity == nil || i.Source.StorageID != string(identity.Get(storeIdentityStorageIDKey)) ||
		i.Key() != key || r.Fence == 0 || r.Fence > journal.Sequence() {
		return errors.New("invalid running migration identity or fence")
	}
	if r.Partition != "" {
		if normalized, ok := NormalizePartition(r.Partition); !ok || normalized != r.Partition {
			return errors.New("invalid running migration partition")
		}
	}
	if r.active() {
		if r.DiskMB <= 0 {
			return errors.New("missing running migration allowance")
		}
	} else if r.DiskMB != 0 || r.Partition != "" {
		return errors.New("unexpected released migration allowance")
	}
	if r.closing() || r.closed() {
		if !backend.IsCanonicalLeaseUUID(r.CloseIntentID) {
			return errors.New("invalid protected source close intent")
		}
		if r.Submission != nil {
			return r.binding().Validate()
		}
		return nil
	}
	if r.CloseIntentID != "" {
		return errors.New("unexpected protected source close intent")
	}
	switch r.Phase {
	case runningHeld, runningReleased:
		if r.Submission != nil {
			return errors.New("unexpected running migration submission")
		}
	case runningArmed, runningPending, runningExcluded:
		if err := r.binding().Validate(); err != nil {
			return err
		}
	default:
		return errors.New("unknown running migration phase")
	}
	return nil
}

func runningBuckets(tx *bolt.Tx) (*bolt.Bucket, *bolt.Bucket, error) {
	requests, owners := tx.Bucket(runningRequestsBucket), tx.Bucket(runningOwnersBucket)
	if (requests == nil) != (owners == nil) {
		return nil, nil, errors.New("incomplete running migration journal")
	}
	return requests, owners, nil
}

func readRunningRequest(tx *bolt.Tx, key string) (*runningRecord, error) {
	requests, owners, err := runningBuckets(tx)
	if err != nil || requests == nil {
		return nil, err
	}
	raw := requests.Get([]byte(key))
	if raw == nil {
		if requests.Bucket([]byte(key)) != nil {
			return nil, errors.New("nested running migration request")
		}
		return nil, nil
	}
	var r runningRecord
	if err := decodeStrictAuthoritativeObject(raw, maxAuthoritativeRecordBytes, &r); err != nil {
		return nil, err
	}
	if err := r.validate(tx, key); err != nil {
		return nil, err
	}
	canonical, err := encodeRunningRecord(r)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, errors.New("invalid running migration encoding")
	}
	lease := []byte(r.Source.Intent.SourceLease)
	if r.active() {
		slots := tx.Bucket(callbackLeaseMutationUUIDSlotBucketName)
		if slots == nil || !bytes.Equal(slots.Get(lease), runningSlotMarker) {
			return nil, errors.New("missing running migration slot")
		}
	}
	index := string(owners.Get(lease))
	if (r.active() && index != key+sourceDigest(raw)) || (!r.active() && strings.HasPrefix(index, key)) {
		return nil, errors.New("running migration ownership mismatch")
	}
	return &r, nil
}

func runningOwner(tx *bolt.Tx, lease string) (*runningRecord, error) {
	_, owners, err := runningBuckets(tx)
	if err != nil {
		return nil, err
	}
	if owners == nil || owners.Get([]byte(lease)) == nil {
		if slots := tx.Bucket(callbackLeaseMutationUUIDSlotBucketName); slots != nil && bytes.Equal(slots.Get([]byte(lease)), runningSlotMarker) {
			return nil, errors.New("protected UUID slot has no running owner")
		}
		if owners == nil {
			return nil, nil
		}
	}
	key := owners.Get([]byte(lease))
	if key == nil {
		if owners.Bucket([]byte(lease)) != nil {
			return nil, errors.New("nested running migration owner")
		}
		return nil, nil
	}
	if len(key) != 2*runningDigestSize {
		return nil, errors.New("invalid running migration owner index")
	}
	record, err := readRunningRequest(tx, string(key[:runningDigestSize]))
	if err != nil {
		return nil, err
	}
	if record == nil || !record.active() || record.Source.Intent.SourceLease != lease {
		return nil, errors.New("invalid running migration owner")
	}
	return record, nil
}

const runningDigestSize = 64 // lowercase SHA-256 hex

// Each accepted request reserves room for its longest successor up front.
// An abort or exclusion never needs another sequence number or more budget.
func encodeRunningRecord(r runningRecord) ([]byte, error) {
	const slot = maxAuthoritativeInspectionBytes / maxAuthoritativeInspectionRows
	raw, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	length := len(raw)
	if r.active() {
		largest := r
		largest.Phase = runningPending
		largest.CloseIntentID = r.Source.Intent.SourceLease // reserve room for the future close UUID
		largest.Submission = &closeSubmission{
			DestinationFence: math.MaxUint64, TransactionSHA256: strings.Repeat("f", 64),
		}
		expanded, err := json.Marshal(largest)
		if err != nil {
			return nil, err
		}
		length = max(length, len(expanded))
	}
	// Request key plus the lease index (lease UUID, request key and record digest).
	if length+3*runningDigestSize+len(r.Source.Intent.SourceLease) > slot {
		return nil, errors.New("running migration exceeds journal slot")
	}
	return raw, nil
}

// New records receive a permanent fence. The owner index covers only
// outstanding obligations, keeping ordinary lease mutations O(1) and
// admission proportional to the number of current holds.
func writeRunningRequest(tx *bolt.Tx, r runningRecord) (runningRecord, error) {
	var none runningRecord
	key := r.Source.Intent.Key()
	current, err := readRunningRequest(tx, key)
	if err != nil {
		return none, err
	}
	requests, err := tx.CreateBucketIfNotExists(runningRequestsBucket)
	if err != nil {
		return none, err
	}
	owners, err := tx.CreateBucketIfNotExists(runningOwnersBucket)
	if err != nil {
		return none, err
	}
	lease := []byte(r.Source.Intent.SourceLease)
	if current == nil {
		if r.Fence != 0 || (r.Phase != runningHeld && r.Phase != runningReleased) {
			return none, ErrRunningSourceConflict
		}
		if requests.Sequence() >= maxAuthoritativeInspectionRows {
			return none, errors.New("running migration journal is full")
		}
		r.Fence, err = requests.NextSequence()
		if err != nil {
			return none, err
		}
		if r.active() {
			if owners.Get(lease) != nil || owners.Sequence() >= maxAuthoritativeInspectionRows {
				return none, ErrRunningSourceConflict
			}
			if err := reserveLeaseMutationUUIDSlotTx(tx, string(lease)); err != nil {
				return none, err
			}
			if err := tx.Bucket(callbackLeaseMutationUUIDSlotBucketName).Put(lease, runningSlotMarker); err != nil {
				return none, err
			}
			if _, err := owners.NextSequence(); err != nil {
				return none, err
			}
		}
	} else {
		if !current.permits(r) {
			return none, ErrRunningSourceConflict
		}
		if !r.active() {
			if owners.Sequence() == 0 {
				return none, errors.New("running migration owner count underflow")
			}
			if err := owners.SetSequence(owners.Sequence() - 1); err != nil {
				return none, err
			}
			if err := tx.Bucket(callbackLeaseMutationUUIDSlotBucketName).Put(lease, leaseMutationUUIDSlotValue); err != nil {
				return none, err
			}
			if err := owners.Delete(lease); err != nil {
				return none, err
			}
		}
	}
	if err := r.validate(tx, key); err != nil {
		return none, err
	}
	body, err := encodeRunningRecord(r)
	if err != nil {
		return none, err
	}
	if r.active() {
		if err := owners.Put(lease, []byte(key+sourceDigest(body))); err != nil {
			return none, err
		}
	}
	if err := requests.Put([]byte(key), body); err != nil {
		return none, err
	}
	return r, nil
}

func (r runningRecord) permits(next runningRecord) bool {
	if r.Source != next.Source || r.Fence != next.Fence ||
		(next.active() && (r.Partition != next.Partition || r.DiskMB != next.DiskMB)) {
		return false
	}
	if r.closing() || r.closed() || next.closing() {
		if r.binding() != next.binding() || (r.CloseIntentID != "" && r.CloseIntentID != next.CloseIntentID) {
			return false
		}
		switch r.Phase {
		case runningHeld, runningArmed:
			return next.Phase == runningClosing
		case runningPending:
			return next.Phase == runningCancelClosing
		case runningClosing:
			return next.Phase == runningClosed || next.Phase == runningCancelClosing
		case runningCancelClosing:
			return next.Phase == runningCancelClosed
		case runningClosed:
			return next.Phase == runningCancelClosed
		default:
			return false
		}
	}
	switch r.Phase {
	case runningHeld:
		return next.Phase == runningArmed || next.Phase == runningReleased
	case runningArmed:
		return next.Phase == runningPending && r.binding() == next.binding()
	case runningPending:
		return next.Phase == runningExcluded && r.binding() == next.binding()
	default:
		return false
	}
}

func inspectRunningJournal(ctx context.Context, tx *bolt.Tx, backendName string) error {
	requests, owners, err := runningBuckets(tx)
	if err != nil || requests == nil {
		return err
	}
	budget := newStoppedAuthoritativeInspectionBudget()
	fences := make(map[uint64]struct{})
	if err := walkCallbackValidationRows(ctx, requests, func(key, raw []byte) error {
		if err := budget.observe(key, raw); err != nil {
			return err
		}
		r, err := readRunningRequest(tx, string(key))
		if err != nil {
			return err
		}
		if r == nil || (backendName != "" && r.Source.Intent.Source.Backend != backendName) {
			return errors.New("missing or foreign running migration")
		}
		if _, exists := fences[r.Fence]; exists {
			return errors.New("duplicate running migration fence")
		}
		fences[r.Fence] = struct{}{}
		return nil
	}); err != nil {
		return err
	}
	if uint64(len(fences)) != requests.Sequence() {
		return errors.New("missing running migration fence")
	}
	var count uint64
	err = walkCallbackValidationRows(ctx, owners, func(lease, key []byte) error {
		count++
		if !backend.IsCanonicalLeaseUUID(string(lease)) {
			return errors.New("invalid running migration lease")
		}
		r, err := runningOwner(tx, string(lease))
		if err != nil {
			return err
		}
		if r == nil || r.Source.Intent.SourceLease != string(lease) {
			return errors.New("missing running migration owner")
		}
		if r.closing() || r.closed() {
			return r.verifyCloseHead(tx)
		}
		head, _, err := runningHead(tx, r.Source.Intent)
		if err != nil || head != r.Source.HeadSHA256 {
			return fmt.Errorf("%w: running migration head mismatch", ErrRunningSourceConflict)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if owners.Sequence() != count {
		return errors.New("running migration owner count mismatch")
	}
	return nil
}
