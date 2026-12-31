package shared

import (
	"errors"
	"fmt"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
)

// DestinationReservation is a receipt, scoped to one open store. It cannot
// release a booking or authorize a writer. A caller that lost a reply or
// restarted must redeliver the exact signed request for a fresh receipt.
type DestinationReservation struct {
	issuer       *RetentionStore
	bookingKey   string
	bookingFence uint64
}

func (r DestinationReservation) Fence() uint64 { return r.bookingFence }

// QuoteDestination returns a detached pricing observation. A competing
// provision can take the remaining slot immediately after this call.
func (s *RetentionStore) QuoteDestination(items []backend.LeaseItem) (DestinationQuote, error) {
	if !retentionStoreIsOpen(s) || s.backendStorageAuthorityError() != nil {
		return DestinationQuote{}, errors.New("destination store unavailable")
	}
	return s.destinationConfig.quote(items)
}

var errDestinationLedgerUnavailable = errors.New("destination ledger unavailable")

func (s *RetentionStore) destinationPool() (*ResourcePool, error) {
	if !retentionStoreIsOpen(s) || s.destinationConfig.Pool == nil {
		return nil, errDestinationLedgerUnavailable
	}
	return s.destinationConfig.Pool, nil
}

// currentDestination runs under the pool lock. An absent durable record
// differs from a mismatch between the transaction and the current ledger.
func (s *RetentionStore) currentDestination(tx *bolt.Tx, key string) (*destinationRecord, error) {
	ledger := &s.destinationConfig.Pool.destinations
	if ledger.owner != s {
		return nil, errors.New("foreign destination resource owner")
	}
	journal := tx.Bucket(migrationDestinationsBucket)
	if (journal == nil && ledger.budget.rows != 0) || (journal != nil && journal.Sequence() != uint64(ledger.budget.rows)) {
		return nil, errors.New("destination journal sequence differs from its projection")
	}
	stored, cost, err := readDestination(tx, key)
	if err != nil {
		return nil, err
	}
	held, exists := ledger.held[key]
	if exists != (stored != nil && stored.active()) || held != cost {
		return nil, errors.New("destination reservation projection disagrees with durable state")
	}
	return stored, nil
}

// Each owner checks its command or local evidence inside the transaction
// while holding the same pool lock as ordinary admission.
// A nil change means exact replay, with no new fence or second debit.
func (s *RetentionStore) changeDestination(change func(*bolt.Tx) (*destinationRecord, error)) error {
	p, err := s.destinationPool()
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	next := p.destinations
	err = s.update(func(tx *bolt.Tx) error {
		record, err := change(tx)
		if err != nil || record == nil {
			return err
		}
		next, err = p.writeDestination(tx, *record)
		return err
	})
	if err != nil {
		return err
	}
	p.destinations = next
	return nil
}

func (s *RetentionStore) bookingForOrigin(tx *bolt.Tx, origin destinationOrigin) (*destinationRecord, error) {
	intent, err := origin.intent()
	if err != nil {
		return nil, err
	}
	peer := intent.Destination
	if s.binding.backendName != peer.Backend || s.binding.storageID.String() != peer.StorageID {
		return nil, errors.New("wrong migration destination")
	}
	record, err := s.currentDestination(tx, intent.Key())
	if err != nil {
		return nil, err
	}
	if record != nil && !record.matches(origin) {
		return nil, errors.New("destination request conflicts with recorded intent")
	}
	return record, nil
}

func newDestinationRecord(tx *bolt.Tx, origin destinationOrigin) (*destinationRecord, error) {
	journal, err := tx.CreateBucketIfNotExists(migrationDestinationsBucket)
	if err != nil {
		return nil, err
	}
	if journal.Sequence() >= maxAuthoritativeInspectionRows {
		return nil, errors.New("destination journal is full")
	}
	fence, err := journal.NextSequence()
	if err != nil {
		return nil, err
	}
	return &destinationRecord{destinationOrigin: origin, Fence: fence}, nil
}

func (s *RetentionStore) reserveBooking(tx *bolt.Tx, origin destinationOrigin, target migration.Target) (uint64, *destinationRecord, error) {
	existing, err := s.bookingForOrigin(tx, origin)
	if err != nil {
		return 0, nil, err
	}
	if existing != nil {
		if !existing.active() {
			return 0, nil, errors.New("destination reservation already canceled")
		}
		return existing.Fence, nil, nil
	}
	cfg := s.destinationConfig
	quote, err := cfg.quote(target.Items)
	if err != nil {
		return 0, nil, err
	}
	hash, err := quote.Digest()
	if err != nil || hash != target.DestinationQuoteSHA256 || quote.PolicyRevision != target.PolicyRevision {
		return 0, nil, errors.New("migration destination quote changed")
	}
	charge, err := quote.charge(target.Items)
	if err != nil {
		return 0, nil, err
	}
	intent, err := origin.intent()
	if err != nil {
		return 0, nil, err
	}
	if err := cfg.Pool.allowDestinationLocked(cfg, intent.Tenant, charge); err != nil {
		return 0, nil, err
	}
	record, err := newDestinationRecord(tx, origin)
	if err != nil {
		return 0, nil, err
	}
	record.Phase = destinationHeld
	if origin.Running != nil {
		record.Phase = destinationWaiting
	}
	record.Booking = &destinationPayload{Target: target, Quote: quote}
	return record.Fence, record, nil
}

func (s *RetentionStore) abortBooking(tx *bolt.Tx, origin destinationOrigin) (*destinationRecord, error) {
	record, err := s.bookingForOrigin(tx, origin)
	if err != nil {
		return nil, err
	}
	switch {
	case record == nil:
		record, err = newDestinationRecord(tx, origin)
		if err != nil {
			return nil, err
		}
	case record.Phase == destinationCanceled:
		return nil, nil
	case record.hasPrivateSeal():
		return nil, ErrTransferBusy
	case record.Phase == destinationHeld || record.Phase == destinationWaiting || record.Phase == destinationBound:
		record.Booking = nil
	default:
		return nil, errors.New("destination booking cannot be refunded")
	}
	record.Phase = destinationCanceled
	return record, nil
}

// ReserveDestination admits the complete remote footprint under the same
// mutex as fresh provision, updates, local restore and inventory recovery.
// In particular this API has no oldRetainedDiskMB parameter.
func (s *RetentionStore) ReserveDestination(command migration.ReserveDestination) (DestinationReservation, error) {
	var receipt DestinationReservation
	err := s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		request, err := s.migrationAuthority.Reserve(command)
		if err != nil {
			return nil, err
		}
		fence, change, err := s.reserveBooking(tx, destinationOrigin{Source: &request.Source}, request.Target)
		if err != nil {
			return nil, err
		}
		receipt = DestinationReservation{issuer: s, bookingKey: request.Source.Intent.Key(), bookingFence: fence}
		return change, nil
	})
	if err != nil {
		return DestinationReservation{}, fmt.Errorf("reserve migration destination: %w", err)
	}
	return receipt, nil
}

func (s *RetentionStore) heldDestination(issuer *RetentionStore, key string, fence uint64) (*destinationRecord, error) {
	p, err := s.destinationPool()
	if err != nil {
		return nil, err
	}
	if issuer != s || fence == 0 {
		return nil, errors.New("missing or foreign destination reservation")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var current *destinationRecord
	err = s.view(func(tx *bolt.Tx) error {
		var err error
		current, err = s.currentDestination(tx, key)
		if err != nil {
			return err
		}
		if current == nil || current.Fence != fence || !current.active() {
			return errors.New("stale destination reservation")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return current, nil
}

// ReservedDestination is a read of the durable booking. Its results never
// alias the journal, command or resource owner's memory.
func (s *RetentionStore) ReservedDestination(receipt DestinationReservation) (migration.DestinationRequest, DestinationQuote, error) {
	record, err := s.heldDestination(receipt.issuer, receipt.bookingKey, receipt.bookingFence)
	if err != nil {
		return migration.DestinationRequest{}, DestinationQuote{}, err
	}
	// A sealed booking remains fully charged. Return its original quote
	// on replay as for a bound running booking. The transfer owner still
	// admits only an unsealed prefix.
	if record.Source == nil {
		return migration.DestinationRequest{}, DestinationQuote{}, errors.New("expected retained destination reservation")
	}
	return migration.DestinationRequest{Source: *record.Source, Target: record.Booking.Target}, record.Booking.Quote, nil
}

// AbortDestination records cancellation even before reserve is delivered.
// Only an untouched booking is fully refundable. A phase with possible
// staging writes must retain its charge through proven cleanup.
func (s *RetentionStore) AbortDestination(command migration.AbortDestination) error {
	err := s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		request, err := s.migrationAuthority.AbortDestination(command)
		if err != nil {
			return nil, err
		}
		return s.abortBooking(tx, destinationOrigin{Source: &request.Source})
	})
	if err != nil {
		return fmt.Errorf("abort migration destination: %w", err)
	}
	return nil
}
