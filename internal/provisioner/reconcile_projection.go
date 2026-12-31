package provisioner

import (
	"context"
	"log/slog"
	"runtime/debug"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/manifest-network/fred/internal/metrics"
	"github.com/manifest-network/fred/internal/provisioner/placement"
)

// reconcileProjectionInput is the immutable boundary between fleet collection
// and durable placement projection. The inventory itself contains observations;
// the remaining fields fence those observations against concurrent operations.
type reconcileProjectionInput struct {
	inventory reconcileInventory
	sweep     *placement.ReconciliationSweep
}

// reconcileProjectionResult is the placement authority produced for one
// reconciliation sweep. Its conservative zero value authorizes no work.
type reconcileProjectionResult struct {
	syncOK          bool
	records         map[string]placement.Placement
	ambiguousOwners map[string][]string
	projected       *placement.ProjectedReconciliationSweep
}

// projectPlacementInventory asks the Store to commit its sealed observations,
// then checks chain terminality before retiring any exclusion markers.
func (r *Reconciler) projectPlacementInventory(
	ctx context.Context,
	input reconcileProjectionInput,
) (reconcileProjectionResult, error) {
	inventory := input.inventory
	result := reconcileProjectionResult{}
	projected, err := input.sweep.Project()
	syncOK := err == nil
	if err != nil {
		slog.Warn("failed to atomically project backend inventory", "error", err)
	}

	// Markers only gate lifecycle work for pending/active leases. Neither a
	// complete backend inventory nor absence from the chain's two filtered,
	// non-atomic lists proves terminality. Re-read every unlisted marker and prune
	// only a positive CLOSED/REJECTED/EXPIRED verdict.
	terminalMarkers := make(map[string]struct{})
	var terminalMarkersMu sync.Mutex
	markerChecks, markerCtx := errgroup.WithContext(ctx)
	markerChecks.SetLimit(r.maxWorkers)
	for _, leaseUUID := range r.coordinator.AbsenceUntrustedLeaseUUIDs() {
		if _, live := inventory.chainLeases[leaseUUID]; live {
			continue
		}
		markerChecks.Go(func() (goErr error) {
			// GetLease ultimately crosses a gRPC boundary whose implementation is
			// outside the reconciler. Contain a panic to this one marker; the
			// marker remains fail-closed and a later sweep retries it.
			defer func() {
				if rec := recover(); rec != nil {
					slog.Error("reconciler placement marker check panic — recovering to keep fred alive",
						"lease_uuid", leaseUUID,
						"panic", rec,
						"stack", string(debug.Stack()),
					)
					metrics.ReconcilerPanics.CheckPlacementMarker.Inc()
					goErr = nil
				}
			}()

			if r.placementMarkerLeaseTerminal(markerCtx, leaseUUID) {
				terminalMarkersMu.Lock()
				terminalMarkers[leaseUUID] = struct{}{}
				terminalMarkersMu.Unlock()
			}
			return nil
		})
	}
	if err := markerChecks.Wait(); err != nil {
		return reconcileProjectionResult{}, err
	}
	for leaseUUID := range terminalMarkers {
		r.coordinator.RetireTerminalAbsenceUntrusted(leaseUUID)
	}
	if syncOK {
		result.syncOK = true
		result.projected = projected
		result.records = projected.Records()
		result.ambiguousOwners = placementConflicts(result.records)
	} else {
		// A failed current projection authorizes no action derived from that
		// projection, but it does not erase a previously committed topology
		// baseline. Baseline admission is checked again atomically when an attempt
		// is inserted.
		result.records = input.sweep.InitialRecords()
	}
	return result, nil
}
