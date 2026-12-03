package provisioner

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/chain"
)

// mockEventPublisher implements EventPublisher for testing.
type mockEventPublisher struct {
	mu     sync.Mutex
	events []chain.LeaseEvent
	// failures is the number of publishes that still fail.
	failures int
	attempts int
}

func (m *mockEventPublisher) PublishLeaseEvent(event chain.LeaseEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.attempts++
	if m.failures > 0 {
		m.failures--
		return errors.New("publish failed")
	}
	m.events = append(m.events, event)
	return nil
}

func (m *mockEventPublisher) getEvents() []chain.LeaseEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]chain.LeaseEvent, len(m.events))
	copy(result, m.events)
	return result
}

func (m *mockEventPublisher) getAttempts() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.attempts
}

// observedSource tells a test when the bridge has subscribed to the source
// it wraps and when it has let go of it.
type observedSource struct {
	EventSource
	subscribed   chan chan chain.LeaseEvent
	unsubscribed chan chan chain.LeaseEvent
}

func observe(source EventSource) *observedSource {
	return &observedSource{
		EventSource:  source,
		subscribed:   make(chan chan chain.LeaseEvent, 1),
		unsubscribed: make(chan chan chain.LeaseEvent, 1),
	}
}

func (s *observedSource) Subscribe() chan chain.LeaseEvent {
	events := s.EventSource.Subscribe()
	s.subscribed <- events
	return events
}

func (s *observedSource) Unsubscribe(events chan chain.LeaseEvent) {
	s.EventSource.Unsubscribe(events)
	s.unsubscribed <- events
}

// awaitSubscription returns the channel the bridge subscribed with.
func (s *observedSource) awaitSubscription(t *testing.T) chan chain.LeaseEvent {
	t.Helper()
	select {
	case events := <-s.subscribed:
		return events
	case <-time.After(5 * time.Second):
		t.Fatal("bridge did not subscribe")
		return nil
	}
}

// channelSource is an event source whose one channel the test writes to.
type channelSource struct{ events chan chain.LeaseEvent }

func (s channelSource) Subscribe() chan chain.LeaseEvent { return s.events }
func (channelSource) Unsubscribe(chan chain.LeaseEvent)  {}

func newTestEventSubscriber(t *testing.T) *chain.EventSubscriber {
	t.Helper()
	subscriber, err := chain.NewEventSubscriber(chain.EventSubscriberConfig{
		URL:          "ws://localhost:26657/websocket",
		ProviderUUID: "01234567-89ab-cdef-0123-456789abcdef",
	})
	require.NoError(t, err)
	return subscriber
}

func TestNewEventBridge(t *testing.T) {
	subscriber := newTestEventSubscriber(t)
	publisher := &mockEventPublisher{}

	bridge := NewEventBridge(subscriber, publisher)

	require.NotNil(t, bridge, "NewEventBridge() returned nil")
	assert.Equal(t, subscriber, bridge.subscriber, "bridge.subscriber not set correctly")
	assert.Equal(t, publisher, bridge.publisher, "bridge.publisher not set correctly")
}

func TestEventBridge_Start_ForwardsEvents(t *testing.T) {
	source := observe(channelSource{events: make(chan chain.LeaseEvent, 2)})
	publisher := &mockEventPublisher{}
	bridge := NewEventBridge(source, publisher)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- bridge.Start(ctx)
	}()

	events := source.awaitSubscription(t)
	first := chain.LeaseEvent{Type: chain.LeaseCreated, LeaseUUID: "lease-1"}
	second := chain.LeaseEvent{Type: chain.LeaseClosed, LeaseUUID: "lease-2"}
	events <- first
	events <- second
	require.Eventually(t, func() bool { return len(publisher.getEvents()) == 2 },
		5*time.Second, 5*time.Millisecond, "the bridge must publish every event")
	assert.Equal(t, []chain.LeaseEvent{first, second}, publisher.getEvents(), "in the order received")

	cancel()

	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, context.Canceled, "Start() error")
	case <-time.After(2 * time.Second):
		t.Fatal("Start() did not exit after context cancellation")
	}
	select {
	case released := <-source.unsubscribed:
		assert.Equal(t, events, released, "Start() must end the subscription it made")
	default:
		t.Error("Start() returned without unsubscribing")
	}
}

func TestEventBridge_Start_ChannelClosed(t *testing.T) {
	subscriber := newTestEventSubscriber(t)
	source := observe(subscriber)
	publisher := &mockEventPublisher{}
	bridge := NewEventBridge(source, publisher)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- bridge.Start(ctx)
	}()

	source.awaitSubscription(t)

	// Close the subscriber (simulates shutdown)
	subscriber.Close()

	// Bridge should exit gracefully
	select {
	case err := <-errCh:
		// Should return nil when channel is closed
		assert.NoError(t, err, "Start() should return nil when channel closed")
	case <-time.After(2 * time.Second):
		t.Error("Start() did not exit after subscriber closed")
	}
}

// A publish error is logged and the bridge keeps forwarding: the event after
// the failed one is still published.
func TestEventBridge_Start_PublishError(t *testing.T) {
	source := observe(channelSource{events: make(chan chain.LeaseEvent, 2)})
	publisher := &mockEventPublisher{failures: 1}
	bridge := NewEventBridge(source, publisher)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- bridge.Start(ctx)
	}()

	events := source.awaitSubscription(t)
	lost := chain.LeaseEvent{Type: chain.LeaseCreated, LeaseUUID: "lease-1"}
	kept := chain.LeaseEvent{Type: chain.LeaseCreated, LeaseUUID: "lease-2"}
	events <- lost
	events <- kept
	require.Eventually(t, func() bool { return publisher.getAttempts() == 2 },
		5*time.Second, 5*time.Millisecond, "the bridge must keep forwarding after a publish error")
	assert.Equal(t, []chain.LeaseEvent{kept}, publisher.getEvents())

	select {
	case err := <-errCh:
		t.Fatalf("Start() returned %v after a publish error", err)
	default:
	}

	cancel()

	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, context.Canceled, "Start() error")
	case <-time.After(2 * time.Second):
		t.Error("Start() did not exit after context cancellation")
	}
}
