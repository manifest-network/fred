package watcher

import (
	"context"
	"fmt"
	"testing"
	"time"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/chain"
	"github.com/manifest-network/fred/internal/testutil"
)

// mockChainClient implements ChainClient for testing.
type mockChainClient struct {
	getActiveLeasesByProviderFunc func(ctx context.Context, providerUUID string) ([]billingtypes.Lease, error)
}

func (m *mockChainClient) GetActiveLeasesByProvider(ctx context.Context, providerUUID string) ([]billingtypes.Lease, error) {
	if m.getActiveLeasesByProviderFunc != nil {
		return m.getActiveLeasesByProviderFunc(ctx, providerUUID)
	}
	return nil, nil
}

// Leases of this provider that were active when the watcher started.
const (
	trackedLeaseOne = "11111111-1111-4111-8111-111111111111"
	trackedLeaseTwo = "22222222-2222-4222-8222-222222222222"
	// A lease the watcher never loaded: acknowledged after it started, or
	// never active at all.
	untrackedLease = "99999999-9999-4999-8999-999999999999"
)

// tracking returns the tenant set of a watcher that loaded these leases of
// one tenant at startup.
func tracking(tenant string, leaseUUIDs ...string) map[string]map[string]struct{} {
	leases := make(map[string]struct{}, len(leaseUUIDs))
	for _, leaseUUID := range leaseUUIDs {
		leases[leaseUUID] = struct{}{}
	}
	return map[string]map[string]struct{}{tenant: leases}
}

// trackedLeases returns how many leases of the tenant the watcher tracks.
func trackedLeases(w *Watcher, tenant string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.tenantLeases[tenant])
}

func TestNew(t *testing.T) {
	providerUUID := testutil.ValidUUID1

	w := New(nil, nil, providerUUID)

	require.NotNil(t, w, "New() returned nil")
	assert.Equal(t, providerUUID, w.providerUUID)
	assert.NotNil(t, w.tenantLeases, "tenantLeases map is nil")
}

func TestHandleEvent_LeaseAutoClosed_CrossProvider(t *testing.T) {
	ourProviderUUID := testutil.ValidUUID1
	otherProviderUUID := testutil.ValidUUID2
	tenant := "manifest1tenant"

	triggered := false
	w := &Watcher{
		providerUUID: ourProviderUUID,
		tenantLeases: tracking(tenant, trackedLeaseOne),
		withdrawTrigger: func() {
			triggered = true
		},
	}

	// Event from another provider should trigger withdrawal
	event := chain.LeaseEvent{
		Type:         chain.LeaseAutoClosed,
		ProviderUUID: otherProviderUUID,
		Tenant:       tenant,
	}

	w.handleEvent(event)

	assert.True(t, triggered, "handleEvent(LeaseAutoClosed) from other provider should trigger withdrawal")
}

func TestHandleEvent_LeaseAutoClosed_OwnProvider(t *testing.T) {
	ourProviderUUID := testutil.ValidUUID1
	tenant := "manifest1tenant"

	triggered := false
	w := &Watcher{
		providerUUID: ourProviderUUID,
		tenantLeases: tracking(tenant, trackedLeaseOne),
		withdrawTrigger: func() {
			triggered = true
		},
	}

	// Event from our own provider should NOT trigger withdrawal but should decrement count
	event := chain.LeaseEvent{
		Type:         chain.LeaseAutoClosed,
		LeaseUUID:    trackedLeaseOne,
		ProviderUUID: ourProviderUUID,
		Tenant:       tenant,
	}

	w.handleEvent(event)

	assert.False(t, triggered, "handleEvent(LeaseAutoClosed) from own provider should NOT trigger withdrawal")

	// The tenant's only tracked lease ended, so the tenant is gone.
	w.mu.Lock()
	_, exists := w.tenantLeases[tenant]
	w.mu.Unlock()

	assert.False(t, exists, "handleEvent(LeaseAutoClosed) from own provider should remove tenant")
}

func TestHandleEvent_LeaseAutoClosed_NoActiveLease(t *testing.T) {
	ourProviderUUID := testutil.ValidUUID1
	otherProviderUUID := testutil.ValidUUID2
	tenant := "manifest1tenant"

	triggered := false
	w := &Watcher{
		providerUUID: ourProviderUUID,
		tenantLeases: make(map[string]map[string]struct{}), // No active tenants
		withdrawTrigger: func() {
			triggered = true
		},
	}

	// Event for tenant we don't have should NOT trigger withdrawal
	event := chain.LeaseEvent{
		Type:         chain.LeaseAutoClosed,
		ProviderUUID: otherProviderUUID,
		Tenant:       tenant,
	}

	w.handleEvent(event)

	assert.False(t, triggered, "handleEvent(LeaseAutoClosed) for unknown tenant should NOT trigger withdrawal")
}

func TestSetWithdrawTrigger(t *testing.T) {
	w := &Watcher{
		tenantLeases: make(map[string]map[string]struct{}),
	}

	assert.Nil(t, w.withdrawTrigger, "withdrawTrigger should be nil initially")

	called := false
	trigger := func() {
		called = true
	}

	w.SetWithdrawTrigger(trigger)

	assert.NotNil(t, w.withdrawTrigger, "SetWithdrawTrigger() should set withdrawTrigger")

	w.withdrawTrigger()
	assert.True(t, called, "withdrawTrigger was not called")
}

func TestHandleEvent_UnhandledEventTypes(t *testing.T) {
	w := &Watcher{
		tenantLeases: make(map[string]map[string]struct{}),
	}

	// These event types should be silently ignored (no panic)
	eventTypes := []chain.LeaseEventType{
		chain.LeaseCreated,
		chain.LeaseAcknowledged,
		chain.LeaseRejected,
	}

	for _, eventType := range eventTypes {
		event := chain.LeaseEvent{
			Type:      eventType,
			LeaseUUID: testutil.ValidUUID1,
		}
		// Should not panic
		w.handleEvent(event)
	}
}

func TestRemoveActiveLease(t *testing.T) {
	tenant := "manifest1abc"

	w := &Watcher{
		tenantLeases: tracking(tenant, trackedLeaseOne, trackedLeaseTwo),
	}

	w.removeActiveLease(tenant, trackedLeaseOne)
	assert.Equal(t, 1, trackedLeases(w, tenant), "after first remove count mismatch")

	// Removing the same lease again changes nothing.
	w.removeActiveLease(tenant, trackedLeaseOne)
	assert.Equal(t, 1, trackedLeases(w, tenant), "a lease is removed once")

	// Remove last lease - tenant should be deleted
	w.removeActiveLease(tenant, trackedLeaseTwo)

	w.mu.Lock()
	_, exists := w.tenantLeases[tenant]
	w.mu.Unlock()

	assert.False(t, exists, "tenant should be removed with its last lease")
}

func TestRemoveActiveLease_Untracked(t *testing.T) {
	tenant := "manifest1abc"

	w := &Watcher{
		tenantLeases: tracking(tenant, trackedLeaseOne),
	}

	w.removeActiveLease("", trackedLeaseOne)
	w.removeActiveLease("nonexistent", trackedLeaseOne)
	w.removeActiveLease(tenant, untrackedLease)
	w.removeActiveLease(tenant, "")

	assert.Equal(t, 1, trackedLeases(w, tenant), "an untracked lease must leave the tenant alone")
}

func TestHandleEvent_LeaseClosed(t *testing.T) {
	providerUUID := testutil.ValidUUID1
	tenant := "manifest1tenant"

	w := &Watcher{
		providerUUID: providerUUID,
		tenantLeases: tracking(tenant, trackedLeaseOne, trackedLeaseTwo),
	}

	// Close one lease from our provider
	event := chain.LeaseEvent{
		Type:         chain.LeaseClosed,
		LeaseUUID:    trackedLeaseTwo,
		Tenant:       tenant,
		ProviderUUID: providerUUID,
	}

	w.handleEvent(event)

	assert.Equal(t, 1, trackedLeases(w, tenant))
}

// A lease acknowledged after the watcher started is not in the tenant set.
// Its close must not cost the tenant a lease that is.
func TestHandleEvent_LeaseClosed_UntrackedLeaseKeepsTenant(t *testing.T) {
	ourProviderUUID := testutil.ValidUUID1
	otherProviderUUID := testutil.ValidUUID2
	tenant := "manifest1tenant"

	triggered := false
	w := &Watcher{
		providerUUID:    ourProviderUUID,
		tenantLeases:    tracking(tenant, trackedLeaseOne),
		withdrawTrigger: func() { triggered = true },
	}

	for _, eventType := range []chain.LeaseEventType{chain.LeaseClosed, chain.LeaseAutoClosed} {
		w.handleEvent(chain.LeaseEvent{
			Type:         eventType,
			LeaseUUID:    untrackedLease,
			Tenant:       tenant,
			ProviderUUID: ourProviderUUID,
		})
	}
	assert.Equal(t, 1, trackedLeases(w, tenant))

	w.handleEvent(chain.LeaseEvent{
		Type:         chain.LeaseAutoClosed,
		LeaseUUID:    testutil.ValidUUID3,
		Tenant:       tenant,
		ProviderUUID: otherProviderUUID,
	})
	assert.True(t, triggered, "the tenant still has an active lease with us")
}

// The chain expires only a pending lease, and the tenant set holds active
// ones. The expiry of a tenant's pending lease must leave its active lease
// tracked, so that another provider's auto-close still triggers a withdrawal.
func TestHandleEvent_LeaseExpired_KeepsTenant(t *testing.T) {
	ourProviderUUID := testutil.ValidUUID1
	otherProviderUUID := testutil.ValidUUID2
	tenant := "manifest1tenant"

	triggered := false
	w := &Watcher{
		providerUUID:    ourProviderUUID,
		tenantLeases:    tracking(tenant, trackedLeaseOne),
		withdrawTrigger: func() { triggered = true },
	}

	// A pending lease of the same tenant expires. Then, defensively, an expiry
	// that names the tracked lease itself.
	for _, leaseUUID := range []string{untrackedLease, trackedLeaseOne} {
		w.handleEvent(chain.LeaseEvent{
			Type:         chain.LeaseExpired,
			LeaseUUID:    leaseUUID,
			Tenant:       tenant,
			ProviderUUID: ourProviderUUID,
		})
	}
	assert.Equal(t, 1, trackedLeases(w, tenant), "an expiry is never the end of an active lease")

	w.handleEvent(chain.LeaseEvent{
		Type:         chain.LeaseAutoClosed,
		LeaseUUID:    testutil.ValidUUID3,
		Tenant:       tenant,
		ProviderUUID: otherProviderUUID,
	})
	assert.True(t, triggered, "the tenant still has an active lease with us")
}

func TestHandleEvent_IgnoresOtherProviderLeaseClose(t *testing.T) {
	ourProviderUUID := testutil.ValidUUID1
	otherProviderUUID := testutil.ValidUUID2
	tenant := "manifest1tenant"

	w := &Watcher{
		providerUUID: ourProviderUUID,
		tenantLeases: tracking(tenant, trackedLeaseOne),
	}

	// Close event from other provider should be ignored
	event := chain.LeaseEvent{
		Type:         chain.LeaseClosed,
		LeaseUUID:    trackedLeaseOne,
		Tenant:       tenant,
		ProviderUUID: otherProviderUUID,
	}

	w.handleEvent(event)

	assert.Equal(t, 1, trackedLeases(w, tenant), "handleEvent(LeaseClosed) from other provider should not decrement")
}

// TestLoadActiveTenants tests the initial tenant loading from chain.
func TestLoadActiveTenants(t *testing.T) {
	providerUUID := testutil.ValidUUID1

	t.Run("loads_tenants_from_chain", func(t *testing.T) {
		client := &mockChainClient{
			getActiveLeasesByProviderFunc: func(ctx context.Context, uuid string) ([]billingtypes.Lease, error) {
				assert.Equal(t, providerUUID, uuid, "GetActiveLeasesByProvider called with wrong UUID")
				return []billingtypes.Lease{
					{Uuid: trackedLeaseOne, Tenant: "tenant1"},
					{Uuid: trackedLeaseTwo, Tenant: "tenant1"}, // Same tenant, 2 leases
					{Uuid: testutil.ValidUUID3, Tenant: "tenant2"},
				}, nil
			},
		}

		w := New(client, nil, providerUUID)

		err := w.loadActiveTenants(t.Context())
		require.NoError(t, err)

		w.mu.Lock()
		defer w.mu.Unlock()

		assert.Equal(t, map[string]map[string]struct{}{
			"tenant1": {trackedLeaseOne: {}, trackedLeaseTwo: {}},
			"tenant2": {testutil.ValidUUID3: {}},
		}, w.tenantLeases)
	})

	t.Run("handles_empty_leases", func(t *testing.T) {
		client := &mockChainClient{
			getActiveLeasesByProviderFunc: func(ctx context.Context, uuid string) ([]billingtypes.Lease, error) {
				return []billingtypes.Lease{}, nil
			},
		}

		w := New(client, nil, providerUUID)

		err := w.loadActiveTenants(t.Context())
		require.NoError(t, err)

		w.mu.Lock()
		count := len(w.tenantLeases)
		w.mu.Unlock()

		assert.Equal(t, 0, count)
	})

	t.Run("returns_error_on_chain_failure", func(t *testing.T) {
		client := &mockChainClient{
			getActiveLeasesByProviderFunc: func(ctx context.Context, uuid string) ([]billingtypes.Lease, error) {
				return nil, fmt.Errorf("chain unavailable")
			},
		}

		w := New(client, nil, providerUUID)

		err := w.loadActiveTenants(t.Context())
		assert.Error(t, err, "loadActiveTenants() should return error on chain failure")
	})
}

// TestWatcher_Start tests the event processing loop.
func TestWatcher_Start(t *testing.T) {
	providerUUID := testutil.ValidUUID1

	// Helper to create event subscriber for tests
	newTestEventSubscriber := func(t *testing.T) *chain.EventSubscriber {
		t.Helper()
		eventSub, err := chain.NewEventSubscriber(chain.EventSubscriberConfig{
			URL:          "ws://localhost:26657/websocket",
			ProviderUUID: providerUUID,
		})
		require.NoError(t, err)
		return eventSub
	}

	t.Run("returns_on_context_cancellation", func(t *testing.T) {
		client := &mockChainClient{
			getActiveLeasesByProviderFunc: func(ctx context.Context, uuid string) ([]billingtypes.Lease, error) {
				return []billingtypes.Lease{}, nil
			},
		}

		eventSub := newTestEventSubscriber(t)
		w := New(client, eventSub, providerUUID)

		ctx, cancel := context.WithCancel(context.Background())

		// Start watcher in goroutine
		errCh := make(chan error, 1)
		go func() {
			errCh <- w.Start(ctx)
		}()

		// Give it a moment to start and subscribe
		time.Sleep(10 * time.Millisecond)

		// Cancel context
		cancel()

		// Wait for Start to return
		select {
		case err := <-errCh:
			assert.ErrorIs(t, err, context.Canceled)
		case <-time.After(time.Second):
			t.Error("Start() did not return after context cancellation")
		}
	})

	t.Run("continues_on_load_failure", func(t *testing.T) {
		client := &mockChainClient{
			getActiveLeasesByProviderFunc: func(ctx context.Context, uuid string) ([]billingtypes.Lease, error) {
				return nil, fmt.Errorf("chain unavailable")
			},
		}

		eventSub := newTestEventSubscriber(t)
		w := New(client, eventSub, providerUUID)

		ctx, cancel := context.WithCancel(context.Background())

		errCh := make(chan error, 1)
		go func() {
			errCh <- w.Start(ctx)
		}()

		// Give it time to fail loading but continue
		time.Sleep(10 * time.Millisecond)

		cancel()

		select {
		case err := <-errCh:
			// Should return context.Canceled, not the load error
			assert.ErrorIs(t, err, context.Canceled)
		case <-time.After(time.Second):
			t.Error("Start() did not return")
		}
	})

	t.Run("returns_nil_on_channel_close", func(t *testing.T) {
		// Test that Start returns nil when the event channel is closed
		// (as opposed to context.Canceled when context is cancelled)
		client := &mockChainClient{
			getActiveLeasesByProviderFunc: func(ctx context.Context, uuid string) ([]billingtypes.Lease, error) {
				return []billingtypes.Lease{}, nil
			},
		}

		eventSub := newTestEventSubscriber(t)
		w := New(client, eventSub, providerUUID)

		// Use a non-cancellable context - we want to test channel close, not context cancellation
		ctx := context.Background()

		errCh := make(chan error, 1)
		go func() {
			errCh <- w.Start(ctx)
		}()

		// Give it time to start and subscribe
		time.Sleep(10 * time.Millisecond)

		// Close the EventSubscriber - this closes all subscriber channels
		eventSub.Close()

		select {
		case err := <-errCh:
			// Should return nil (not context.Canceled) when channel is closed
			assert.NoError(t, err)
		case <-time.After(time.Second):
			t.Error("Start() did not return after channel close")
		}
	})
}
