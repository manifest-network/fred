package shared

import (
	"errors"
	"fmt"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

// RunningDestinationReservation is a receipt for capacity only. A caller
// cannot convert it to a retained booking or a stopped binding.
type RunningDestinationReservation struct {
	issuer           *RetentionStore
	liveBookingKey   string
	liveBookingFence uint64
}

func (r RunningDestinationReservation) Fence() uint64 { return r.liveBookingFence }

// BoundDestination confirms B recorded one exact stopped cohort. Even a
// valid receipt authorizes neither worker admission nor data access.
type BoundDestination struct {
	boundReservation RunningDestinationReservation
	boundCohort      migration.StoppedSource
}

func (s *RetentionStore) ReserveRunningDestination(command migration.ReserveRunningDestination) (RunningDestinationReservation, error) {
	var receipt RunningDestinationReservation
	err := s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		r, err := s.migrationAuthority.ReserveRunningDestination(command)
		if err != nil {
			return nil, err
		}
		fence, change, err := s.reserveBooking(tx, destinationOrigin{Running: &r.Origin}, r.Target)
		if err != nil {
			return nil, err
		}
		receipt = RunningDestinationReservation{issuer: s, liveBookingKey: r.Origin.Source.Intent.Key(), liveBookingFence: fence}
		return change, nil
	})
	if err != nil {
		return RunningDestinationReservation{}, fmt.Errorf("reserve running migration destination: %w", err)
	}
	return receipt, nil
}

// ReservedRunningDestination returns the original pricing and request
// even after the coordinator has bound a stopped suffix.
func (s *RetentionStore) ReservedRunningDestination(receipt RunningDestinationReservation) (migration.RunningDestinationRequest, DestinationQuote, error) {
	record, err := s.heldDestination(receipt.issuer, receipt.liveBookingKey, receipt.liveBookingFence)
	if err != nil {
		return migration.RunningDestinationRequest{}, DestinationQuote{}, err
	}
	if record.Running == nil {
		return migration.RunningDestinationRequest{}, DestinationQuote{}, errors.New("expected running destination reservation")
	}
	return migration.RunningDestinationRequest{Origin: *record.Running, Target: record.Booking.Target}, record.Booking.Quote, nil
}

// BindRunningDestination accepts only a provider-authenticated statement
// that extends the original prefix with both host fences. Retrying after a
// lost response joins the existing binding without repricing or rewriting.
func (s *RetentionStore) BindRunningDestination(receipt RunningDestinationReservation, command migration.BindDestination) (BoundDestination, error) {
	var result BoundDestination
	err := s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		stop, err := s.migrationAuthority.BindDestination(command)
		if err != nil {
			return nil, err
		}
		origin := stop.Close.Origin()
		if receipt.issuer != s || receipt.liveBookingKey != origin.Source.Intent.Key() ||
			receipt.liveBookingFence != stop.Close.DestinationFence {
			return nil, errors.New("wrong destination reservation for stopped binding")
		}
		record, err := s.bookingForOrigin(tx, destinationOrigin{Running: &origin})
		if err != nil {
			return nil, err
		}
		if record == nil || record.Fence != receipt.liveBookingFence {
			return nil, errors.New("missing current destination reservation")
		}
		result = BoundDestination{boundReservation: receipt, boundCohort: stop}
		switch record.Phase {
		case destinationWaiting:
			record.Booking.Stopped = &stoppedExtension{
				TransactionSHA256: stop.Close.TransactionSHA256, CloseIntentID: stop.CloseIntentID,
				RetentionFence: stop.RetentionFence, Generation: stop.Generation, RowSHA256: stop.RowSHA256,
			}
			record.Phase = destinationBound
			return record, nil
		case destinationBound, destinationSealed, destinationFrozen:
			observed, err := record.bindingCohort()
			if err != nil || observed != stop {
				return nil, errors.New("destination already bound to another stopped cohort")
			}
			return nil, nil
		default:
			return nil, errors.New("destination cannot bind a stopped cohort")
		}
	})
	if err != nil {
		return BoundDestination{}, fmt.Errorf("bind stopped migration destination: %w", err)
	}
	return result, nil
}

func (s *RetentionStore) DestinationBinding(receipt BoundDestination) (migration.StoppedSource, error) {
	r := receipt.boundReservation
	record, err := s.heldDestination(r.issuer, r.liveBookingKey, r.liveBookingFence)
	if err != nil {
		return migration.StoppedSource{}, err
	}
	stop, err := record.bindingCohort()
	if err != nil || stop != receipt.boundCohort {
		return migration.StoppedSource{}, errors.New("stale destination binding")
	}
	return stop, nil
}

// A lost reply can require a new binding receipt even after the private
// set was sealed. Read the frozen cohort without reopening worker access.
func (r destinationRecord) bindingCohort() (migration.StoppedSource, error) {
	if r.hasPrivateSeal() {
		r.Phase = destinationBound
	}
	return r.stopped()
}

// A stopped binding permits no staging writes. Cancellation is still a
// full refund at this phase. Any subsequent worker phase must fail closed.
func (s *RetentionStore) AbortRunningDestination(command migration.AbortRunningDestination) error {
	return s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		r, err := s.migrationAuthority.AbortRunningDestination(command)
		if err != nil {
			return nil, err
		}
		return s.abortBooking(tx, destinationOrigin{Running: &r.Origin})
	})
}
