package placement

import (
	"context"
	"slices"
	"time"

	"github.com/manifest-network/fred/internal/chain"
	"github.com/manifest-network/fred/internal/provisioner/operation"
	"github.com/manifest-network/fred/internal/util"
)

// The earlier creation locates the second lease for ordered exclusion.
// Re-read it under both claims before relying on its UUID or block.
// The durable owner must supply its earliest recorded cutoff on retry.
type migrationPendingRead struct {
	lookup   migrationCreationLookup
	creation migrationCreationObservation
	source   migrationSourcePlan
	budget   chain.PendingBudget
}

// Historical timing only. Neither field can authorize a bind. In
// particular a positive remaining window must be checked again at use.
type migrationPendingTiming struct {
	height   int64
	deadline time.Time
}

// inspectMigrationPending takes the same pair as ordinary restore, but
// never starts a restore operation. Neither the pair nor the source
// reservation escapes this call. No Go lock spans a chain query.
func (e *ExecutionCoordinator) inspectMigrationPending(
	ctx context.Context, baseline AdmissionBaseline, read migrationPendingRead,
) (timing migrationPendingTiming, err error) {
	intent := read.lookup.final.Source.Intent
	if util.IsNilInterface(ctx) || !read.creation.matches(e, read.lookup) || read.source.intent != intent {
		return timing, chain.ErrInvalidPendingQuery
	}
	if err := pendingCallerError(ctx); err != nil {
		return timing, err
	}
	// matches checked both the ordered digest and the item bound.
	// Keep the validated input independent of its caller across the RPCs.
	read.lookup.target.Items = slices.Clone(read.lookup.target.Items)
	operations := e.coordinator.operations
	claims, outcome := operations.TryClaimLeasePairNow(intent.SourceLease, read.creation.created.LeaseUUID())
	switch outcome {
	case operation.LeasePairSourceBusy:
		return timing, ErrRestoreSourceClaimed
	case operation.LeasePairTargetBusy:
		return timing, ErrRestoreTargetClaimed
	case operation.LeasePairAcquired:
		defer func() {
			if !operations.ReleaseLeasePair(claims) {
				timing, err = migrationPendingTiming{}, ErrInvalidRestoreClaim
			}
			if stopped := pendingCallerError(ctx); stopped != nil {
				timing, err = migrationPendingTiming{}, stopped
			}
		}()
	default:
		return timing, ErrInvalidRestoreClaim
	}
	store := e.coordinator.store
	held, err := store.reserveRestoreSourceFor(intent.SourceLease, claims.ID())
	if err != nil {
		return timing, err
	}
	defer store.releaseRestoreSource(held)

	check := func() error {
		current, err := store.readMigrationPlacement(baseline, held, intent, &read.creation.created)
		if err != nil {
			return err
		}
		if current != read.source {
			return ErrRestoreSourceUnavailable
		}
		return nil
	}
	if err := check(); err != nil {
		return timing, err
	}
	fresh, err := e.observeMigrationCreation(ctx, read.lookup)
	if err != nil {
		return timing, err
	}
	if fresh != read.creation {
		return timing, chain.ErrCreationMismatch
	}
	reader := fresh.owner.migration
	pair, err := reader.ObservePendingPair(ctx, fresh.created, read.budget)
	if err != nil {
		return timing, err
	}
	// A projection, maintenance command or durable change may have
	// invalidated either placement during the read.
	if err := check(); err != nil {
		return timing, err
	}
	source, target, err := pair.CheckedLeases(reader, fresh.created, read.budget)
	if err != nil {
		return timing, err
	}
	plan := MigrationItems{
		Source: read.lookup.final.Source, Original: read.source.original,
		Target: read.lookup.target, CreatedLease: fresh.created.LeaseUUID(),
	}
	if err := e.policy.CheckMigrationItems(plan, &source, &target); err != nil {
		return timing, err
	}
	return migrationPendingTiming{height: pair.BlockHeight(), deadline: pair.Deadline()}, nil
}

func pendingCallerError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if by, ok := ctx.Deadline(); ok && !time.Now().Before(by) {
		return context.DeadlineExceeded
	}
	return nil
}
