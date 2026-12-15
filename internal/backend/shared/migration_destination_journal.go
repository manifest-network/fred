package shared

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

var migrationDestinationsBucket = []byte("migration_destinations_v1")

type destinationPhase string

const (
	destinationHeld     destinationPhase = "held"
	destinationCanceled destinationPhase = "canceled"
)

// Terminal records retain the complete source identity and intent digest.
// Dropping the active payload always shrinks the record, so cancellation
// needs no additional inspection space or new replay slot.
type destinationRecord struct {
	Source  migration.RetainedSource `json:"source"`
	Fence   uint64                   `json:"fence"`
	Phase   destinationPhase         `json:"phase"`
	Booking *destinationPayload      `json:"booking,omitempty"`
}

type destinationPayload struct {
	Target migration.Target `json:"target"`
	Quote  DestinationQuote `json:"quote"`
}

func (r destinationRecord) validate(tx *bolt.Tx, key string) (destinationCharge, error) {
	var none destinationCharge
	intent := r.Source.Intent
	journal := tx.Bucket(migrationDestinationsBucket)
	identity := tx.Bucket(storeIdentityBucketName)
	if journal == nil || identity == nil || string(identity.Get(storeIdentityStorageIDKey)) != intent.Destination.StorageID ||
		key != intent.Key() || r.Fence == 0 || r.Fence > journal.Sequence() {
		return none, errors.New("migration destination identity or fence mismatch")
	}
	if r.Phase == destinationCanceled && r.Booking == nil {
		return none, r.Source.Validate()
	}
	if r.Phase != destinationHeld || r.Booking == nil {
		return none, errors.New("invalid destination phase or booking")
	}
	request := migration.DestinationRequest{Source: r.Source, Target: r.Booking.Target}
	if err := request.Validate(); err != nil {
		return none, err
	}
	q := r.Booking.Quote
	hash, err := q.Digest()
	if err != nil || hash != request.Target.DestinationQuoteSHA256 || q.PolicyRevision != request.Target.PolicyRevision {
		return none, errors.New("destination pricing differs from the migration intent")
	}
	return q.charge(request.Target.Items)
}

func readDestination(tx *bolt.Tx, key string) (*destinationRecord, heldBooking, error) {
	var none heldBooking
	journal := tx.Bucket(migrationDestinationsBucket)
	if journal == nil {
		return nil, none, nil
	}
	raw := journal.Get([]byte(key))
	if raw == nil {
		if journal.Bucket([]byte(key)) != nil {
			return nil, none, errors.New("nested migration destination bucket")
		}
		return nil, none, nil
	}
	var record destinationRecord
	if err := decodeStrictAuthoritativeObject(raw, maxAuthoritativeRecordBytes, &record); err != nil {
		return nil, none, err
	}
	canonical, err := json.Marshal(record)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, none, errors.New("noncanonical destination record")
	}
	cost, err := record.validate(tx, key)
	if err != nil {
		return nil, none, err
	}
	if record.Phase == destinationCanceled {
		return &record, none, nil
	}
	intent := record.Source.Intent
	return &record, heldBooking{sourceLease: intent.SourceLease, tenant: intent.Tenant, charge: cost, digest: sourceDigest(raw)}, nil
}

// Every sequence number is permanent, including abort-before-reserve.
// A missing fence on startup is an integrity failure, never a free slot.
func inspectDestinations(tx *bolt.Tx, backendName string) (destinationLedger, error) {
	l := destinationLedger{budget: newStoppedAuthoritativeInspectionBudget(), held: make(map[string]heldBooking)}
	journal := tx.Bucket(migrationDestinationsBucket)
	if journal == nil {
		return l, nil
	}
	seen := make(map[uint64]struct{})
	err := journal.ForEach(func(k, raw []byte) error {
		if err := l.budget.observe(k, raw); err != nil {
			return err
		}
		key := string(k)
		record, held, err := readDestination(tx, key)
		if err != nil {
			return err
		}
		if record == nil || (backendName != "" && backendName != record.Source.Intent.Destination.Backend) {
			return errors.New("missing or foreign migration destination record")
		}
		if _, ok := seen[record.Fence]; ok {
			return errors.New("repeated destination reservation fence")
		}
		seen[record.Fence] = struct{}{}
		if record.Phase == destinationHeld {
			l.held[key] = held
		}
		return nil
	})
	if err != nil {
		return destinationLedger{}, err
	}
	if uint64(len(seen)) != journal.Sequence() {
		return destinationLedger{}, errors.New("missing destination reservation fence")
	}
	if err := l.rebuild(); err != nil {
		return destinationLedger{}, err
	}
	return l, nil
}

// Attach to exactly one fresh projection before publishing the opened
// store. With new admissions disabled, existing charges must still be
// recoverable even if their SKUs are no longer configured.
func (s *RetentionStore) recoverDestinations() error {
	p := s.destinationConfig.Pool
	if p != nil {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.destinations.owner != nil {
			return errors.New("pool already has a destination ledger")
		}
	}
	var projection destinationLedger
	if err := s.view(func(tx *bolt.Tx) error {
		var err error
		projection, err = inspectDestinations(tx, s.binding.backendName)
		return err
	}); err != nil {
		return err
	}
	if p == nil {
		if len(projection.held) != 0 {
			return errors.New("destination obligations require their resource pool")
		}
		return nil
	}
	if err := projection.checkLive(p.allocatedCPU, p.allocatedMemory, p.allocatedDisk); err != nil {
		return err
	}
	projection.owner = s
	p.destinations = projection
	return nil
}

// The old projection remains in force until the identity-bound transaction
// returns success. A commit error latches the storage authority gate, also
// consulted by every pool admission and routing snapshot.
func (p *ResourcePool) writeDestination(tx *bolt.Tx, record destinationRecord) (destinationLedger, error) {
	var none destinationLedger
	journal := tx.Bucket(migrationDestinationsBucket)
	key := record.Source.Intent.Key()
	body, err := json.Marshal(record)
	if err != nil {
		return none, err
	}
	next := p.destinations
	if previous := journal.Get([]byte(key)); previous != nil {
		next.budget.rows--
		next.budget.bytes -= int64(len(key) + len(previous))
	}
	if err := next.budget.observe([]byte(key), body); err != nil {
		return none, err
	}
	if err := journal.Put([]byte(key), body); err != nil {
		return none, err
	}
	stored, held, err := readDestination(tx, key)
	if err != nil {
		return none, err
	}
	if stored == nil || uint64(next.budget.rows) != journal.Sequence() {
		return none, errors.New("migration destination journal diverged")
	}
	next.held = maps.Clone(next.held)
	if record.Phase == destinationCanceled {
		delete(next.held, key)
	} else {
		next.held[key] = held
	}
	if err := next.rebuild(); err != nil {
		return none, err
	}
	if err := next.checkLive(p.allocatedCPU, p.allocatedMemory, p.allocatedDisk); err != nil {
		return none, err
	}
	return next, nil
}
