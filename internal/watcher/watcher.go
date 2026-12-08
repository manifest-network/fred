package watcher

import (
	"context"
	"log/slog"
	"sync"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"

	"github.com/manifest-network/fred/internal/chain"
)

// WithdrawTrigger is a function that can be called to trigger a withdrawal.
type WithdrawTrigger func()

// ChainClient defines the chain operations needed by the watcher.
type ChainClient interface {
	GetActiveLeasesByProvider(ctx context.Context, providerUUID string) ([]billingtypes.Lease, error)
}

// Watcher monitors lease events for cross-provider credit depletion detection.
// When another provider's withdrawal causes credit exhaustion on a tenant we
// share, Watcher triggers our own withdrawal. The tenant set is seeded from
// the chain's active leases at startup and shrinks as those leases close or
// auto-close; new leases acknowledged post-startup are picked up on the next
// restart.
type Watcher struct {
	client          ChainClient
	eventSubscriber *chain.EventSubscriber
	providerUUID    string

	// tenantLeases holds, per tenant, the leases of this provider that were
	// active at startup and have not ended since. A tenant with none left is
	// removed.
	//
	// It holds the leases, not their number: an event for a lease that was
	// never loaded must leave the tenant alone. A lease acknowledged after
	// startup is such a lease, and so is a pending lease the chain expires.
	// A count cannot tell them from the leases it counted, and dropped a
	// tenant that still had an active lease.
	tenantLeases    map[string]map[string]struct{}
	mu              sync.Mutex
	withdrawTrigger WithdrawTrigger // Called when cross-provider credit depletion is detected
}

// New creates a new lease watcher.
func New(client ChainClient, eventSubscriber *chain.EventSubscriber, providerUUID string) *Watcher {
	return &Watcher{
		client:          client,
		eventSubscriber: eventSubscriber,
		providerUUID:    providerUUID,
		tenantLeases:    make(map[string]map[string]struct{}),
	}
}

// SetWithdrawTrigger sets the function to call when cross-provider credit depletion is detected.
func (w *Watcher) SetWithdrawTrigger(trigger WithdrawTrigger) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.withdrawTrigger = trigger
}

// loadActiveTenants populates the tenant set from the current active leases.
func (w *Watcher) loadActiveTenants(ctx context.Context) error {
	leases, err := w.client.GetActiveLeasesByProvider(ctx, w.providerUUID)
	if err != nil {
		return err
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	for _, lease := range leases {
		tracked := w.tenantLeases[lease.Tenant]
		if tracked == nil {
			tracked = make(map[string]struct{})
			w.tenantLeases[lease.Tenant] = tracked
		}
		tracked[lease.Uuid] = struct{}{}
	}

	slog.Info("loaded active tenants", "count", len(w.tenantLeases), "total_leases", len(leases))
	return nil
}

// Start begins watching for lease events.
// Note: The EventSubscriber must be started separately (typically in main.go).
func (w *Watcher) Start(ctx context.Context) error {
	slog.Info("starting lease watcher", "provider_uuid", w.providerUUID)

	// Load active tenants for cross-provider credit monitoring
	if err := w.loadActiveTenants(ctx); err != nil {
		slog.Warn("failed to load active tenants", "error", err)
		// Continue - this is not fatal
	}

	// Subscribe to receive events (fan-out: each subscriber gets all events)
	events := w.eventSubscriber.Subscribe()
	defer w.eventSubscriber.Unsubscribe(events)

	// Process events
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case event, ok := <-events:
			if !ok {
				// Channel closed, subscriber is shutting down
				return nil
			}
			w.handleEvent(event)
		}
	}
}

// handleEvent processes a single lease event.
func (w *Watcher) handleEvent(event chain.LeaseEvent) {
	slog.Debug("handling event",
		"type", event.Type,
		"lease_uuid", event.LeaseUUID,
	)

	// lease_expired is not handled: the chain expires only a pending lease,
	// and the tenant set holds active ones.
	switch event.Type {
	case chain.LeaseClosed:
		if event.ProviderUUID == w.providerUUID {
			w.removeActiveLease(event.Tenant, event.LeaseUUID)
		}

	case chain.LeaseAutoClosed:
		// Handle auto-close events
		if event.ProviderUUID == w.providerUUID {
			w.removeActiveLease(event.Tenant, event.LeaseUUID)
		} else {
			// Another provider's withdrawal caused a lease to auto-close due to credit exhaustion.
			// Check if this tenant has active leases with us - if so, trigger a withdrawal
			// to auto-close our leases too.
			w.handleCrossProviderAutoClose(event.Tenant, event.ProviderUUID)
		}
	}
}

// removeActiveLease forgets one lease of a tenant, and the tenant with its
// last lease. A lease that is not tracked changes nothing.
func (w *Watcher) removeActiveLease(tenant, leaseUUID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	tracked := w.tenantLeases[tenant]
	delete(tracked, leaseUUID)
	if len(tracked) == 0 {
		delete(w.tenantLeases, tenant)
	}
}

// handleCrossProviderAutoClose handles lease_auto_closed events from other providers.
// If the tenant has active leases with us, trigger a withdrawal to auto-close them.
func (w *Watcher) handleCrossProviderAutoClose(tenant, eventProviderUUID string) {
	w.mu.Lock()
	leaseCount := len(w.tenantLeases[tenant])
	trigger := w.withdrawTrigger
	w.mu.Unlock()

	if leaseCount == 0 {
		slog.Debug("ignoring auto-close event for tenant without active leases",
			"tenant", tenant,
			"event_provider", eventProviderUUID,
		)
		return
	}

	slog.Info("cross-provider credit depletion detected, triggering withdrawal",
		"tenant", tenant,
		"event_provider", eventProviderUUID,
		"our_lease_count", leaseCount,
	)

	if trigger != nil {
		trigger()
	}
}
