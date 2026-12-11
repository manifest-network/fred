package chain

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Test UUIDs - valid RFC 4122 format
const (
	testProviderUUID  = "01234567-89ab-cdef-0123-456789abcdef"
	testProviderUUID2 = "abcdef01-2345-6789-abcd-ef0123456789"
)

func TestNewEventSubscriber(t *testing.T) {
	tests := []struct {
		name             string
		url              string
		providerUUID     string
		pingInterval     time.Duration
		reconnectInitial time.Duration
		reconnectMax     time.Duration
		wantPing         time.Duration
		wantInitial      time.Duration
		wantMax          time.Duration
	}{
		{
			name:             "with defaults",
			url:              "ws://localhost:26657/websocket",
			providerUUID:     testProviderUUID,
			pingInterval:     0,
			reconnectInitial: 0,
			reconnectMax:     0,
			wantPing:         30 * time.Second,
			wantInitial:      time.Second,
			wantMax:          60 * time.Second,
		},
		{
			name:             "with custom values",
			url:              "wss://example.com/websocket",
			providerUUID:     testProviderUUID2,
			pingInterval:     15 * time.Second,
			reconnectInitial: 2 * time.Second,
			reconnectMax:     120 * time.Second,
			wantPing:         15 * time.Second,
			wantInitial:      2 * time.Second,
			wantMax:          120 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sub, err := NewEventSubscriber(EventSubscriberConfig{
				URL:              tt.url,
				ProviderUUID:     tt.providerUUID,
				PingInterval:     tt.pingInterval,
				ReconnectInitial: tt.reconnectInitial,
				ReconnectMax:     tt.reconnectMax,
			})
			require.NoError(t, err)
			require.NotNil(t, sub)
			assert.Equal(t, tt.url, sub.url)
			assert.Equal(t, tt.providerUUID, sub.providerUUID)
			assert.Equal(t, tt.wantPing, sub.pingInterval)
			assert.Equal(t, tt.wantInitial, sub.reconnectInitial)
			assert.Equal(t, tt.wantMax, sub.reconnectMax)
			assert.NotNil(t, sub.subscribers)
			assert.NotNil(t, sub.done)
		})
	}
}

func TestNewEventSubscriber_InvalidUUID(t *testing.T) {
	tests := []struct {
		name         string
		providerUUID string
	}{
		{name: "empty UUID", providerUUID: ""},
		{name: "invalid format", providerUUID: "not-a-uuid"},
		{name: "too short", providerUUID: "12345678"},
		{name: "injection attempt", providerUUID: "test' OR '1'='1"},
		{name: "special characters", providerUUID: "abc123; DROP TABLE"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewEventSubscriber(EventSubscriberConfig{
				URL:          "ws://localhost:26657/websocket",
				ProviderUUID: tt.providerUUID,
			})
			assert.Error(t, err)
		})
	}
}

func TestEventSubscriber_Subscribe(t *testing.T) {
	sub, err := NewEventSubscriber(EventSubscriberConfig{
		URL:          "ws://localhost:26657/websocket",
		ProviderUUID: testProviderUUID,
	})
	require.NoError(t, err)

	ch := sub.Subscribe()
	assert.NotNil(t, ch)

	// Should be able to unsubscribe
	sub.Unsubscribe(ch)

	// Multiple subscriptions should work
	ch1 := sub.Subscribe()
	ch2 := sub.Subscribe()
	assert.NotNil(t, ch1)
	assert.NotNil(t, ch2)
	assert.False(t, ch1 == ch2)

	sub.Unsubscribe(ch1)
	sub.Unsubscribe(ch2)
}

// leaseTestEvent returns an event with the given attributes, as key and value
// pairs. A lease event of the chain has lease_uuid, tenant and provider_uuid;
// the tests leave one out to describe an event that lacks it.
func leaseTestEvent(eventType LeaseEventType, keyValues ...string) abciEvent {
	event := abciEvent{Type: string(eventType)}
	for i := 0; i+1 < len(keyValues); i += 2 {
		event.Attributes = append(event.Attributes, abciAttribute{Key: keyValues[i], Value: keyValues[i+1]})
	}
	return event
}

// txMessage returns the message the node sends on the subscription with this
// ID for a transaction that emitted these events.
func txMessage(t *testing.T, id int, events ...abciEvent) []byte {
	t.Helper()
	var result eventResult
	result.Data.Value.TxResult.Result.Events = events
	resultJSON, err := json.Marshal(result)
	require.NoError(t, err)
	message, err := json.Marshal(jsonRPCResponse{JSONRPC: "2.0", ID: id, Result: resultJSON})
	require.NoError(t, err)
	return message
}

func TestEventSubscriber_ParseEvents(t *testing.T) {
	// subscriptionOf returns the provider's subscription to one event type.
	// lease_auto_closed has two, which differ only in the message they read.
	subscriptionOf := func(t *testing.T, eventType LeaseEventType) subscription {
		t.Helper()
		for _, sub := range leaseSubscriptions(testProviderUUID) {
			if sub.event == eventType {
				return sub
			}
		}
		require.FailNow(t, "no subscription", "event type %s", eventType)
		return subscription{}
	}

	// The chain gives every lease_auto_closed a reason.
	of := func(providerUUID string, eventType LeaseEventType, leaseUUID, tenant string) abciEvent {
		keyValues := []string{"lease_uuid", leaseUUID, "tenant", tenant, "provider_uuid", providerUUID}
		if eventType == LeaseAutoClosed {
			keyValues = append(keyValues, "reason", "credit_exhausted")
		}
		return leaseTestEvent(eventType, keyValues...)
	}
	ours := func(eventType LeaseEventType, leaseUUID, tenant string) abciEvent {
		return of(testProviderUUID, eventType, leaseUUID, tenant)
	}
	theirs := func(eventType LeaseEventType, leaseUUID, tenant string) abciEvent {
		return of(testProviderUUID2, eventType, leaseUUID, tenant)
	}

	tests := []struct {
		name string
		// eventType is the event type of the subscription the message
		// arrived on.
		eventType LeaseEventType
		events    []abciEvent
		want      []LeaseEvent
	}{
		{
			name:      "one event of this provider",
			eventType: LeaseCreated,
			events:    []abciEvent{ours(LeaseCreated, "lease-1", "tenant-1")},
			want: []LeaseEvent{
				{Type: LeaseCreated, LeaseUUID: "lease-1", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
			},
		},
		{
			name:      "event of another provider is ignored",
			eventType: LeaseCreated,
			events:    []abciEvent{theirs(LeaseCreated, "lease-1", "tenant-1")},
		},
		{
			name:      "no events",
			eventType: LeaseCreated,
		},
		{
			name:      "events of other modules are ignored",
			eventType: LeaseClosed,
			events: []abciEvent{
				leaseTestEvent("mint", "amount", "1000"),
				leaseTestEvent("transfer", "lease_uuid", "not-a-lease", "provider_uuid", testProviderUUID),
			},
		},
		{
			name:      "several events of one type keep their order",
			eventType: LeaseClosed,
			events: []abciEvent{
				ours(LeaseClosed, "lease-1", "tenant-1"),
				ours(LeaseClosed, "lease-2", "tenant-2"),
				ours(LeaseClosed, "lease-3", "tenant-3"),
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "lease-1", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
				{Type: LeaseClosed, LeaseUUID: "lease-2", ProviderUUID: testProviderUUID, Tenant: "tenant-2"},
				{Type: LeaseClosed, LeaseUUID: "lease-3", ProviderUUID: testProviderUUID, Tenant: "tenant-3"},
			},
		},
		{
			name:      "events of other providers are filtered out of a batch",
			eventType: LeaseClosed,
			events: []abciEvent{
				ours(LeaseClosed, "lease-1", "tenant-1"),
				theirs(LeaseClosed, "lease-2", "tenant-2"),
				ours(LeaseClosed, "lease-3", "tenant-3"),
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "lease-1", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
				{Type: LeaseClosed, LeaseUUID: "lease-3", ProviderUUID: testProviderUUID, Tenant: "tenant-3"},
			},
		},
		{
			name:      "only the subscription's type is taken: create",
			eventType: LeaseCreated,
			events: []abciEvent{
				ours(LeaseCreated, "lease-created", "tenant-1"),
				ours(LeaseClosed, "lease-closed", "tenant-1"),
			},
			want: []LeaseEvent{
				{Type: LeaseCreated, LeaseUUID: "lease-created", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
			},
		},
		{
			name:      "only the subscription's type is taken: close",
			eventType: LeaseClosed,
			events: []abciEvent{
				ours(LeaseCreated, "lease-created", "tenant-1"),
				ours(LeaseClosed, "lease-closed", "tenant-1"),
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "lease-closed", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
			},
		},
		{
			name:      "an event without lease_uuid is skipped alone",
			eventType: LeaseClosed,
			events: []abciEvent{
				ours(LeaseClosed, "lease-1", "tenant-1"),
				leaseTestEvent(LeaseClosed, "tenant", "tenant-2", "provider_uuid", testProviderUUID),
				ours(LeaseClosed, "lease-3", "tenant-3"),
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "lease-1", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
				{Type: LeaseClosed, LeaseUUID: "lease-3", ProviderUUID: testProviderUUID, Tenant: "tenant-3"},
			},
		},
		{
			// The flattened attribute map would pair this provider with
			// lease-1 and skip lease-2.
			name:      "an event without provider_uuid is skipped alone",
			eventType: LeaseClosed,
			events: []abciEvent{
				leaseTestEvent(LeaseClosed, "lease_uuid", "lease-1", "tenant", "tenant-1"),
				ours(LeaseClosed, "lease-2", "tenant-2"),
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "lease-2", ProviderUUID: testProviderUUID, Tenant: "tenant-2"},
			},
		},
		{
			name:      "an event without tenant is kept",
			eventType: LeaseClosed,
			events: []abciEvent{
				leaseTestEvent(LeaseClosed, "lease_uuid", "lease-1", "provider_uuid", testProviderUUID),
				ours(LeaseClosed, "lease-2", "tenant-2"),
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "lease-1", ProviderUUID: testProviderUUID, Tenant: ""},
				{Type: LeaseClosed, LeaseUUID: "lease-2", ProviderUUID: testProviderUUID, Tenant: "tenant-2"},
			},
		},
		{
			name:      "auto-closes of every provider are kept",
			eventType: LeaseAutoClosed,
			events: []abciEvent{
				ours(LeaseAutoClosed, "lease-1", "tenant-1"),
				theirs(LeaseAutoClosed, "lease-2", "tenant-2"),
			},
			want: []LeaseEvent{
				{Type: LeaseAutoClosed, LeaseUUID: "lease-1", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
				{Type: LeaseAutoClosed, LeaseUUID: "lease-2", ProviderUUID: testProviderUUID2, Tenant: "tenant-2"},
			},
		},
		{
			name:      "an auto-close without provider_uuid is kept",
			eventType: LeaseAutoClosed,
			events: []abciEvent{
				leaseTestEvent(LeaseAutoClosed, "lease_uuid", "lease-1", "tenant", "tenant-1", "reason", "credit_exhausted"),
			},
			want: []LeaseEvent{
				{Type: LeaseAutoClosed, LeaseUUID: "lease-1", ProviderUUID: "", Tenant: "tenant-1"},
			},
		},
		{
			// One auto-close for exhausted credit makes the whole message
			// match the query. The others come with it.
			name:      "an auto-close for another reason is skipped alone",
			eventType: LeaseAutoClosed,
			events: []abciEvent{
				theirs(LeaseAutoClosed, "lease-1", "tenant-1"),
				leaseTestEvent(LeaseAutoClosed, "lease_uuid", "lease-2", "tenant", "tenant-2",
					"provider_uuid", testProviderUUID2, "reason", "another_reason"),
				ours(LeaseAutoClosed, "lease-3", "tenant-3"),
			},
			want: []LeaseEvent{
				{Type: LeaseAutoClosed, LeaseUUID: "lease-1", ProviderUUID: testProviderUUID2, Tenant: "tenant-1"},
				{Type: LeaseAutoClosed, LeaseUUID: "lease-3", ProviderUUID: testProviderUUID, Tenant: "tenant-3"},
			},
		},
		{
			name:      "an auto-close without reason is skipped alone",
			eventType: LeaseAutoClosed,
			events: []abciEvent{
				leaseTestEvent(LeaseAutoClosed, "lease_uuid", "lease-1", "tenant", "tenant-1", "provider_uuid", testProviderUUID2),
				theirs(LeaseAutoClosed, "lease-2", "tenant-2"),
			},
			want: []LeaseEvent{
				{Type: LeaseAutoClosed, LeaseUUID: "lease-2", ProviderUUID: testProviderUUID2, Tenant: "tenant-2"},
			},
		},
		{
			name:      "an auto-close without tenant is skipped alone",
			eventType: LeaseAutoClosed,
			events: []abciEvent{
				leaseTestEvent(LeaseAutoClosed, "lease_uuid", "lease-1", "provider_uuid", testProviderUUID2, "reason", "credit_exhausted"),
				theirs(LeaseAutoClosed, "lease-2", "tenant-2"),
			},
			want: []LeaseEvent{
				{Type: LeaseAutoClosed, LeaseUUID: "lease-2", ProviderUUID: testProviderUUID2, Tenant: "tenant-2"},
			},
		},
		{
			name:      "an auto-close and a close in one message: the auto-close subscription yields the auto-close",
			eventType: LeaseAutoClosed,
			events: []abciEvent{
				theirs(LeaseAutoClosed, "lease-auto-closed", "tenant-1"),
				ours(LeaseClosed, "lease-closed", "tenant-2"),
			},
			want: []LeaseEvent{
				{Type: LeaseAutoClosed, LeaseUUID: "lease-auto-closed", ProviderUUID: testProviderUUID2, Tenant: "tenant-1"},
			},
		},
		{
			name:      "an auto-close and a close in one message: the close subscription yields the close",
			eventType: LeaseClosed,
			events: []abciEvent{
				theirs(LeaseAutoClosed, "lease-auto-closed", "tenant-1"),
				ours(LeaseClosed, "lease-closed", "tenant-2"),
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "lease-closed", ProviderUUID: testProviderUUID, Tenant: "tenant-2"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, subscriptionOf(t, tt.eventType).parseEvents(tt.events))
		})
	}
}

func TestEventSubscriber_HandleMessage(t *testing.T) {
	sub, err := NewEventSubscriber(EventSubscriberConfig{
		URL:          "ws://localhost:26657/websocket",
		ProviderUUID: testProviderUUID,
	})
	require.NoError(t, err)

	created := leaseTestEvent(LeaseCreated, "lease_uuid", "lease-1", "tenant", "tenant-1", "provider_uuid", testProviderUUID)
	rawResponse := func(resp jsonRPCResponse) []byte {
		data, err := json.Marshal(resp)
		require.NoError(t, err)
		return data
	}

	tests := []struct {
		name        string
		message     []byte
		expectEvent bool
	}{
		{
			name:        "transaction message on its subscription",
			message:     txMessage(t, subscriptionIDLeaseCreated, created),
			expectEvent: true,
		},
		{
			name:    "subscription confirmation (no result)",
			message: rawResponse(jsonRPCResponse{JSONRPC: "2.0", ID: subscriptionIDLeaseCreated}),
		},
		{
			name:    "subscription confirmation (empty result)",
			message: rawResponse(jsonRPCResponse{JSONRPC: "2.0", ID: subscriptionIDLeaseCreated, Result: json.RawMessage(`{}`)}),
		},
		{
			name: "rpc error",
			message: rawResponse(jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      subscriptionIDLeaseCreated,
				Error:   &rpcError{Code: -1, Message: "some error"},
			}),
		},
		{
			name:    "message with the ID of no subscription",
			message: txMessage(t, 99, created),
		},
		{
			// A block subscription reads the block's events, and a
			// transaction message has none at that path.
			name:    "transaction message on a block subscription",
			message: txMessage(t, subscriptionIDLeaseExpired, leaseTestEvent(LeaseExpired, "lease_uuid", "lease-1", "tenant", "tenant-1", "provider_uuid", testProviderUUID)),
		},
		{
			name:    "invalid json",
			message: []byte("not json"),
		},
	}

	// Subscribe to receive events
	events := sub.Subscribe()
	defer sub.Unsubscribe(events)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_ = sub.handleMessage(tt.message)

			// Check if event was emitted
			select {
			case <-events:
				assert.True(t, tt.expectEvent)
			default:
				assert.False(t, tt.expectEvent)
			}
		})
	}

	// Test batch message: verify all events arrive in order with correct content
	t.Run("batch lease_closed emits multiple events in order", func(t *testing.T) {
		require.NoError(t, sub.handleMessage(txMessage(t, subscriptionIDLeaseClosed,
			leaseTestEvent(LeaseClosed, "lease_uuid", "uuid-1", "tenant", "tenant-1", "provider_uuid", testProviderUUID),
			leaseTestEvent(LeaseClosed, "lease_uuid", "uuid-2", "tenant", "tenant-2", "provider_uuid", testProviderUUID),
			leaseTestEvent(LeaseClosed, "lease_uuid", "uuid-3", "tenant", "tenant-3", "provider_uuid", testProviderUUID),
		)))

		var received []LeaseEvent
		for len(events) > 0 {
			received = append(received, <-events)
		}

		assert.Equal(t, []LeaseEvent{
			{Type: LeaseClosed, LeaseUUID: "uuid-1", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
			{Type: LeaseClosed, LeaseUUID: "uuid-2", ProviderUUID: testProviderUUID, Tenant: "tenant-2"},
			{Type: LeaseClosed, LeaseUUID: "uuid-3", ProviderUUID: testProviderUUID, Tenant: "tenant-3"},
		}, received)
	})
}

func TestEventSubscriber_TrackInvalidMessage(t *testing.T) {
	sub, err := NewEventSubscriber(EventSubscriberConfig{
		URL:          "ws://localhost:26657/websocket",
		ProviderUUID: testProviderUUID,
	})
	require.NoError(t, err)

	// Track multiple invalid messages
	for range 15 {
		sub.trackInvalidMessage("test_error", nil)
	}

	sub.mu.Lock()
	count := sub.invalidMsgCount
	sub.mu.Unlock()

	assert.Equal(t, 15, count)
}

func TestEventSubscriber_Close(t *testing.T) {
	sub, err := NewEventSubscriber(EventSubscriberConfig{
		URL:          "ws://localhost:26657/websocket",
		ProviderUUID: testProviderUUID,
	})
	require.NoError(t, err)

	// Close should not panic
	sub.Close()

	// Verify done channel is closed
	select {
	case <-sub.done:
		// Expected - channel is closed
	default:
		t.Error("Close() did not close done channel")
	}
}

func TestEventSubscriber_RunSessionSubscriptions(t *testing.T) {
	// Collect subscription requests sent by runSession
	type subRequest struct {
		ID    int
		Query string
	}

	subscriptions := make(chan subRequest, 10)

	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Logf("upgrade error: %v", err)
			return
		}
		defer conn.Close()

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}

			var req jsonRPCRequest
			if err := json.Unmarshal(msg, &req); err != nil {
				continue
			}

			if req.Method == "subscribe" {
				subscriptions <- subRequest{ID: req.ID, Query: req.Params["query"]}
				// Send subscription confirmation
				resp := jsonRPCResponse{JSONRPC: "2.0", ID: req.ID}
				if err := conn.WriteJSON(resp); err != nil {
					return
				}
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/websocket"

	sub, err := NewEventSubscriber(EventSubscriberConfig{
		URL:          wsURL,
		ProviderUUID: testProviderUUID,
		PingInterval: time.Hour, // avoid ping interference
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Run runSession in a goroutine
	errCh := make(chan error, 1)
	go func() {
		_, err := sub.runSession(ctx)
		errCh <- err
	}()

	// Collect all 5 subscription requests
	var subs []subRequest
	timeout := time.After(5 * time.Second)
	for len(subs) < 5 {
		select {
		case s := <-subscriptions:
			subs = append(subs, s)
		case <-timeout:
			t.Fatalf("timed out waiting for subscriptions, got %d of 5", len(subs))
		}
	}

	// Cancel context to stop runSession and wait for goroutine to exit
	cancel()
	select {
	case <-errCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for runSession to exit")
	}

	// Verify we got exactly 5 subscriptions
	require.Len(t, subs, 5)

	// Build a map by ID for easier assertion
	subByID := make(map[int]string)
	for _, s := range subs {
		subByID[s.ID] = s.Query
	}

	// An event a transaction emits is a Tx event; an event the chain emits from
	// its EndBlocker is a NewBlockEvents event.
	assert.Equal(t, map[int]string{
		subscriptionIDLeaseCreated:   "tm.event='Tx' AND lease_created.provider_uuid='" + testProviderUUID + "'",
		subscriptionIDAutoClose:      "tm.event='Tx' AND lease_auto_closed.reason='credit_exhausted'",
		subscriptionIDLeaseClosed:    "tm.event='Tx' AND lease_closed.provider_uuid='" + testProviderUUID + "'",
		subscriptionIDLeaseExpired:   "tm.event='NewBlockEvents' AND lease_expired.provider_uuid='" + testProviderUUID + "'",
		subscriptionIDAutoCloseBlock: "tm.event='NewBlockEvents' AND lease_auto_closed.reason='credit_exhausted'",
	}, subByID)
}

func TestEventSubscriber_Start_ReconnectsOnFailure(t *testing.T) {
	// Track how many times the server accepts a WebSocket connection.
	var connectCount atomic.Int32

	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connectCount.Add(1)
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		// Close immediately to trigger a read error in runSession,
		// which will cause Start() to reconnect.
		conn.Close()
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/websocket"

	sub, err := NewEventSubscriber(EventSubscriberConfig{
		URL:              wsURL,
		ProviderUUID:     testProviderUUID,
		PingInterval:     time.Hour, // avoid interference
		ReconnectInitial: 10 * time.Millisecond,
		ReconnectMax:     50 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- sub.Start(ctx)
	}()

	// Wait for at least 3 connections (initial + 2 reconnects).
	assert.Eventually(t, func() bool {
		return connectCount.Load() >= 3
	}, 5*time.Second, 10*time.Millisecond,
		"expected at least 3 connections, got %d", connectCount.Load())

	// Shut down via context cancellation
	cancel()

	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Start() to return")
	}
}

// TestEventSubscriber_Start_ReconnectsOnHalfOpenPeer verifies the read-deadline
// keepalive (ENG-593). The server accepts the connection and answers the four
// subscriptions, then goes SILENT — it stops reading, so gorilla never auto-pongs
// the client's pings, and it never closes, so there is no FIN/RST. Without a read
// deadline the client's ReadMessage would block indefinitely (liveness would fall
// back to the OS TCP timeout, minutes) and no reconnect would occur. With the
// deadline, a run of missing pongs forces a read error and reconnect, so the server
// sees repeated connection attempts.
func TestEventSubscriber_Start_ReconnectsOnHalfOpenPeer(t *testing.T) {
	var connectCount atomic.Int32

	// Released at test end so the silent handler goroutines don't leak.
	hold := make(chan struct{})
	defer close(hold)

	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		// Answer the subscription requests so runSession reaches its steady
		// read loop, then stop reading entirely (never auto-pong) and hold the
		// connection open (never send FIN/RST) — a classic half-open peer.
		for i := 0; i < 4; i++ {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var req jsonRPCRequest
			if err := json.Unmarshal(msg, &req); err != nil {
				t.Logf("half-open test server: unexpected unmarshal error: %v", err)
				continue
			}
			if req.Method == "subscribe" {
				if err := conn.WriteJSON(jsonRPCResponse{JSONRPC: "2.0", ID: req.ID}); err != nil {
					return
				}
			}
		}
		// Count only connections that reached the silent steady state, so a
		// reconnect for any unrelated reason cannot satisfy the assertion without
		// actually exercising the half-open path (Copilot review).
		connectCount.Add(1)
		<-hold
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/websocket"

	sub, err := NewEventSubscriber(EventSubscriberConfig{
		URL:              wsURL,
		ProviderUUID:     testProviderUUID,
		PingInterval:     100 * time.Millisecond, // read deadline = 2× = 200ms
		ReconnectInitial: 10 * time.Millisecond,
		ReconnectMax:     50 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() { errCh <- sub.Start(ctx) }()

	// A single connection would hang forever without the deadline; with it, the
	// dead peer is detected each cycle and reconnected.
	assert.Eventually(t, func() bool {
		return connectCount.Load() >= 2
	}, 5*time.Second, 20*time.Millisecond,
		"expected reconnect after half-open peer detected via read deadline, got %d connections", connectCount.Load())

	cancel()
	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Start() to return")
	}
}

func TestEventSubscriber_Start_StopsOnClose(t *testing.T) {
	var subscribeCount atomic.Int32

	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		// Read and respond to subscriptions, then hold connection open
		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var req jsonRPCRequest
			if json.Unmarshal(msg, &req) == nil && req.Method == "subscribe" {
				subscribeCount.Add(1)
				conn.WriteJSON(jsonRPCResponse{JSONRPC: "2.0", ID: req.ID})
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/websocket"

	sub, err := NewEventSubscriber(EventSubscriberConfig{
		URL:              wsURL,
		ProviderUUID:     testProviderUUID,
		PingInterval:     time.Hour,
		ReconnectInitial: 10 * time.Millisecond,
		ReconnectMax:     50 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx := t.Context()
	errCh := make(chan error, 1)
	go func() {
		errCh <- sub.Start(ctx)
	}()

	// Wait until all 4 subscriptions are established
	require.Eventually(t, func() bool {
		return subscribeCount.Load() >= 4
	}, 5*time.Second, 10*time.Millisecond, "timed out waiting for subscriptions")

	// Close should cause Start to return nil
	sub.Close()

	select {
	case err := <-errCh:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Start() to return after Close()")
	}
}

func TestLeaseEventType_String(t *testing.T) {
	tests := []struct {
		eventType LeaseEventType
		want      string
	}{
		{LeaseCreated, "lease_created"},
		{LeaseAcknowledged, "lease_acknowledged"},
		{LeaseRejected, "lease_rejected"},
		{LeaseClosed, "lease_closed"},
		{LeaseExpired, "lease_expired"},
		{LeaseAutoClosed, "lease_auto_closed"},
	}

	for _, tt := range tests {
		t.Run(string(tt.eventType), func(t *testing.T) {
			assert.Equal(t, tt.want, string(tt.eventType))
		})
	}
}

func TestEventSubscriber_BroadcastAndChannelRetirementShareOwnership(t *testing.T) {
	for range 100 {
		sub, err := NewEventSubscriber(EventSubscriberConfig{URL: "ws://localhost/websocket", ProviderUUID: testProviderUUID})
		require.NoError(t, err)
		first, second := sub.Subscribe(), sub.Subscribe()
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, action := range []func(){
			func() {
				for range 100 {
					sub.broadcast(LeaseEvent{})
				}
			},
			func() { sub.Unsubscribe(first) },
			func() { sub.Close() },
			func() { sub.Close() },
		} {
			wg.Go(func() { <-start; action() })
		}
		close(start)
		wg.Wait()
		for range first {
		}
		for range second {
		}
		require.Nil(t, sub.Subscribe())
	}
}

func TestBackoffStable(t *testing.T) {
	tests := []struct {
		name   string
		held   time.Duration
		window time.Duration
		want   bool
	}{
		{name: "never subscribed (zero held)", held: 0, window: time.Minute, want: false},
		{name: "negative held", held: -time.Second, window: time.Minute, want: false},
		{name: "flapping short session", held: 5 * time.Second, window: time.Minute, want: false},
		{name: "exact stability threshold", held: time.Minute, window: time.Minute, want: true},
		{name: "long healthy session", held: time.Hour, window: time.Minute, want: true},
		{name: "non-positive window fails closed", held: time.Hour, window: 0, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, backoffStable(tt.held, tt.window))
		})
	}
}

func TestEventSubscriber_RunSessionRefusedSubscriptionFailsUnstable(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var req jsonRPCRequest
			if err := json.Unmarshal(msg, &req); err != nil {
				continue
			}
			if req.Method == "subscribe" {
				_ = conn.WriteJSON(jsonRPCResponse{
					JSONRPC: "2.0",
					ID:      req.ID,
					Error:   &rpcError{Code: -32603, Message: "max subscriptions reached"},
				})
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/websocket"
	sub, err := NewEventSubscriber(EventSubscriberConfig{
		URL:          wsURL,
		ProviderUUID: testProviderUUID,
		PingInterval: time.Hour,
	})
	require.NoError(t, err)

	held, err := sub.runSession(t.Context())
	require.Error(t, err, "peer refusing a required subscription must fail the session")
	assert.Zero(t, held, "refused subscription must not report positive held duration or reset backoff")
}
