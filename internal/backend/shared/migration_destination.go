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

func (s *RetentionStore) destinationPool() (*ResourcePool, error) {
	if !retentionStoreIsOpen(s) || s.destinationConfig.Pool == nil {
		return nil, errors.New("destination ledger unavailable")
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
	if exists != (stored != nil && stored.Phase == destinationHeld) || held != cost {
		return nil, errors.New("destination reservation projection disagrees with durable state")
	}
	return stored, nil
}

func (s *RetentionStore) bookingForRequest(tx *bolt.Tx, req migration.DestinationRequest) (*destinationRecord, error) {
	peer := req.Source.Intent.Destination
	if s.binding.backendName != peer.Backend || s.binding.storageID.String() != peer.StorageID {
		return nil, errors.New("wrong migration destination")
	}
	record, err := s.currentDestination(tx, req.Source.Intent.Key())
	if err != nil {
		return nil, err
	}
	// The source includes the canonical digest of every target field,
	// checked during both authenticated decoding and durable recovery.
	if record != nil && record.Source != req.Source {
		return nil, errors.New("destination request conflicts with recorded intent")
	}
	return record, nil
}

func newDestinationRecord(tx *bolt.Tx, req migration.DestinationRequest) (destinationRecord, error) {
	journal, err := tx.CreateBucketIfNotExists(migrationDestinationsBucket)
	if err != nil {
		return destinationRecord{}, err
	}
	if journal.Sequence() >= maxAuthoritativeInspectionRows {
		return destinationRecord{}, errors.New("destination journal is full")
	}
	fence, err := journal.NextSequence()
	if err != nil {
		return destinationRecord{}, err
	}
	return destinationRecord{Source: req.Source, Fence: fence}, nil
}

// ReserveDestination admits the complete remote footprint under the same
// mutex as fresh provision, updates, local restore and inventory recovery.
// In particular this API has no oldRetainedDiskMB parameter.
func (s *RetentionStore) ReserveDestination(command migration.ReserveDestination) (DestinationReservation, error) {
	var none DestinationReservation
	p, err := s.destinationPool()
	if err != nil {
		return none, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	next := p.destinations
	var receipt DestinationReservation
	err = s.update(func(tx *bolt.Tx) error {
		request, err := s.migrationAuthority.Reserve(command)
		if err != nil {
			return err
		}
		existing, err := s.bookingForRequest(tx, request)
		if err != nil {
			return err
		}
		intent := request.Source.Intent
		receipt = DestinationReservation{issuer: s, bookingKey: intent.Key()}
		if existing != nil {
			if existing.Phase != destinationHeld {
				return errors.New("destination reservation already canceled")
			}
			receipt.bookingFence = existing.Fence
			return nil
		}
		quote, err := s.destinationConfig.quote(request.Target.Items)
		if err != nil {
			return err
		}
		hash, err := quote.Digest()
		if err != nil || hash != request.Target.DestinationQuoteSHA256 || quote.PolicyRevision != request.Target.PolicyRevision {
			return errors.New("migration destination quote changed")
		}
		charge, err := quote.charge(request.Target.Items)
		if err != nil {
			return err
		}
		if err := p.allowDestinationLocked(s.destinationConfig, intent.Tenant, charge); err != nil {
			return err
		}
		record, err := newDestinationRecord(tx, request)
		if err != nil {
			return err
		}
		record.Phase = destinationHeld
		record.Booking = &destinationPayload{Target: request.Target, Quote: quote}
		receipt.bookingFence = record.Fence
		next, err = p.writeDestination(tx, record)
		return err
	})
	if err != nil {
		return none, fmt.Errorf("reserve migration destination: %w", err)
	}
	p.destinations = next
	return receipt, nil
}

// ReservedDestination is a read of the durable booking. Its results never
// alias the journal, command or resource owner's memory.
func (s *RetentionStore) ReservedDestination(receipt DestinationReservation) (migration.DestinationRequest, DestinationQuote, error) {
	var request migration.DestinationRequest
	var quote DestinationQuote
	p, err := s.destinationPool()
	if err != nil {
		return request, quote, err
	}
	if receipt.issuer != s || receipt.bookingFence == 0 {
		return request, quote, errors.New("missing or foreign destination reservation")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	err = s.view(func(tx *bolt.Tx) error {
		record, err := s.currentDestination(tx, receipt.bookingKey)
		if err != nil {
			return err
		}
		if record == nil || record.Fence != receipt.bookingFence || record.Phase != destinationHeld {
			return errors.New("stale destination reservation")
		}
		request = migration.DestinationRequest{Source: record.Source, Target: record.Booking.Target}
		quote = record.Booking.Quote
		return nil
	})
	if err != nil {
		return migration.DestinationRequest{}, DestinationQuote{}, err
	}
	return request, quote, nil
}

// AbortDestination records cancellation even before reserve is delivered.
// Only an untouched booking is fully refundable. A phase with possible
// staging writes must retain its charge through proven cleanup.
func (s *RetentionStore) AbortDestination(command migration.AbortDestination) error {
	p, err := s.destinationPool()
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	next := p.destinations
	err = s.update(func(tx *bolt.Tx) error {
		request, err := s.migrationAuthority.AbortDestination(command)
		if err != nil {
			return err
		}
		current, err := s.bookingForRequest(tx, request)
		if err != nil {
			return err
		}
		var record destinationRecord
		switch {
		case current == nil:
			record, err = newDestinationRecord(tx, request)
			if err != nil {
				return err
			}
		case current.Phase == destinationCanceled:
			return nil
		case current.Phase == destinationHeld:
			record = *current
			record.Booking = nil
		default:
			return errors.New("destination booking cannot be refunded")
		}
		record.Phase = destinationCanceled
		next, err = p.writeDestination(tx, record)
		return err
	})
	if err != nil {
		return fmt.Errorf("abort migration destination: %w", err)
	}
	p.destinations = next
	return nil
}
