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

func TestSafeIndex(t *testing.T) {
	tests := []struct {
		name  string
		slice []string
		index int
		want  string
	}{
		{name: "valid index", slice: []string{"a", "b", "c"}, index: 1, want: "b"},
		{name: "first element", slice: []string{"a", "b"}, index: 0, want: "a"},
		{name: "out of bounds", slice: []string{"a"}, index: 5, want: ""},
		{name: "nil slice", slice: nil, index: 0, want: ""},
		{name: "empty slice", slice: []string{}, index: 0, want: ""},
		{name: "negative index", slice: []string{"a", "b"}, index: -1, want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := safeIndex(tt.slice, tt.index)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestEventSubscriber_ParseTxEvents(t *testing.T) {
	sub, err := NewEventSubscriber(EventSubscriberConfig{
		URL:          "ws://localhost:26657/websocket",
		ProviderUUID: testProviderUUID,
	})
	require.NoError(t, err)

	tests := []struct {
		name string
		// eventType is the event type of the subscription the message
		// arrived on.
		eventType LeaseEventType
		events    map[string][]string
		want      []LeaseEvent
	}{
		{
			name:      "single lease_created event",
			eventType: LeaseCreated,
			events: map[string][]string{
				"lease_created.lease_uuid":    {"lease-uuid-1"},
				"lease_created.provider_uuid": {testProviderUUID},
				"lease_created.tenant":        {"tenant-addr"},
			},
			want: []LeaseEvent{
				{Type: LeaseCreated, LeaseUUID: "lease-uuid-1", ProviderUUID: testProviderUUID, Tenant: "tenant-addr"},
			},
		},
		{
			name:      "event for different provider - ignored",
			eventType: LeaseCreated,
			events: map[string][]string{
				"lease_created.lease_uuid":    {"lease-uuid-3"},
				"lease_created.provider_uuid": {"other-provider"},
				"lease_created.tenant":        {"tenant-addr"},
			},
			want: nil,
		},
		{
			name:      "single auto_closed event",
			eventType: LeaseAutoClosed,
			events: map[string][]string{
				"lease_auto_closed.lease_uuid":    {"lease-uuid-4"},
				"lease_auto_closed.provider_uuid": {"any-provider"},
				"lease_auto_closed.tenant":        {"tenant-addr"},
				"lease_auto_closed.reason":        {"credit_exhausted"},
			},
			want: []LeaseEvent{
				{Type: LeaseAutoClosed, LeaseUUID: "lease-uuid-4", ProviderUUID: "any-provider", Tenant: "tenant-addr"},
			},
		},
		{
			name:      "no relevant events",
			eventType: LeaseCreated,
			events:    map[string][]string{},
			want:      nil,
		},
		// Batch scenarios
		{
			name:      "batch lease_closed - 3 events same provider",
			eventType: LeaseClosed,
			events: map[string][]string{
				"lease_closed.lease_uuid":    {"uuid-1", "uuid-2", "uuid-3"},
				"lease_closed.provider_uuid": {testProviderUUID, testProviderUUID, testProviderUUID},
				"lease_closed.tenant":        {"tenant-1", "tenant-2", "tenant-3"},
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "uuid-1", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
				{Type: LeaseClosed, LeaseUUID: "uuid-2", ProviderUUID: testProviderUUID, Tenant: "tenant-2"},
				{Type: LeaseClosed, LeaseUUID: "uuid-3", ProviderUUID: testProviderUUID, Tenant: "tenant-3"},
			},
		},
		{
			name:      "batch lease_closed - mixed providers filters correctly",
			eventType: LeaseClosed,
			events: map[string][]string{
				"lease_closed.lease_uuid":    {"uuid-1", "uuid-2", "uuid-3"},
				"lease_closed.provider_uuid": {testProviderUUID, testProviderUUID2, testProviderUUID},
				"lease_closed.tenant":        {"tenant-1", "tenant-2", "tenant-3"},
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "uuid-1", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
				{Type: LeaseClosed, LeaseUUID: "uuid-3", ProviderUUID: testProviderUUID, Tenant: "tenant-3"},
			},
		},
		{
			name:      "batch lease_closed - all other provider returns nil",
			eventType: LeaseClosed,
			events: map[string][]string{
				"lease_closed.lease_uuid":    {"uuid-1", "uuid-2"},
				"lease_closed.provider_uuid": {testProviderUUID2, testProviderUUID2},
				"lease_closed.tenant":        {"tenant-1", "tenant-2"},
			},
			want: nil,
		},
		{
			name:      "batch auto_closed - multiple events",
			eventType: LeaseAutoClosed,
			events: map[string][]string{
				"lease_auto_closed.lease_uuid":    {"uuid-1", "uuid-2"},
				"lease_auto_closed.provider_uuid": {"prov-1", "prov-2"},
				"lease_auto_closed.tenant":        {"tenant-1", "tenant-2"},
				"lease_auto_closed.reason":        {"credit_exhausted", "credit_exhausted"},
			},
			want: []LeaseEvent{
				{Type: LeaseAutoClosed, LeaseUUID: "uuid-1", ProviderUUID: "prov-1", Tenant: "tenant-1"},
				{Type: LeaseAutoClosed, LeaseUUID: "uuid-2", ProviderUUID: "prov-2", Tenant: "tenant-2"},
			},
		},
		{
			name:      "empty UUID in middle of batch - skipped",
			eventType: LeaseClosed,
			events: map[string][]string{
				"lease_closed.lease_uuid":    {"uuid-1", "", "uuid-3"},
				"lease_closed.provider_uuid": {testProviderUUID, testProviderUUID, testProviderUUID},
				"lease_closed.tenant":        {"tenant-1", "tenant-2", "tenant-3"},
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "uuid-1", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
				{Type: LeaseClosed, LeaseUUID: "uuid-3", ProviderUUID: testProviderUUID, Tenant: "tenant-3"},
			},
		},
		{
			name:      "mismatched tenant array - shorter than lease_uuid",
			eventType: LeaseClosed,
			events: map[string][]string{
				"lease_closed.lease_uuid":    {"uuid-1", "uuid-2", "uuid-3"},
				"lease_closed.provider_uuid": {testProviderUUID, testProviderUUID, testProviderUUID},
				"lease_closed.tenant":        {"tenant-1"},
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "uuid-1", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
				{Type: LeaseClosed, LeaseUUID: "uuid-2", ProviderUUID: testProviderUUID, Tenant: ""},
				{Type: LeaseClosed, LeaseUUID: "uuid-3", ProviderUUID: testProviderUUID, Tenant: ""},
			},
		},
		{
			name:      "mismatched provider_uuid array - shorter entries warned and skipped",
			eventType: LeaseClosed,
			events: map[string][]string{
				"lease_closed.lease_uuid":    {"uuid-1", "uuid-2", "uuid-3"},
				"lease_closed.provider_uuid": {testProviderUUID},
				"lease_closed.tenant":        {"tenant-1", "tenant-2", "tenant-3"},
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "uuid-1", ProviderUUID: testProviderUUID, Tenant: "tenant-1"},
			},
		},
		{
			name:      "auto_closed and lease_closed in same message - auto-close subscription yields the auto-close",
			eventType: LeaseAutoClosed,
			events: map[string][]string{
				"lease_auto_closed.lease_uuid":    {"uuid-ac"},
				"lease_auto_closed.provider_uuid": {"any-provider"},
				"lease_auto_closed.tenant":        {"tenant-ac"},
				"lease_auto_closed.reason":        {"credit_exhausted"},
				"lease_closed.lease_uuid":         {"uuid-lc"},
				"lease_closed.provider_uuid":      {testProviderUUID},
				"lease_closed.tenant":             {"tenant-lc"},
			},
			want: []LeaseEvent{
				{Type: LeaseAutoClosed, LeaseUUID: "uuid-ac", ProviderUUID: "any-provider", Tenant: "tenant-ac"},
			},
		},
		{
			name:      "auto_closed and lease_closed in same message - close subscription yields the close",
			eventType: LeaseClosed,
			events: map[string][]string{
				"lease_auto_closed.lease_uuid":    {"uuid-ac"},
				"lease_auto_closed.provider_uuid": {"any-provider"},
				"lease_auto_closed.tenant":        {"tenant-ac"},
				"lease_auto_closed.reason":        {"credit_exhausted"},
				"lease_closed.lease_uuid":         {"uuid-lc"},
				"lease_closed.provider_uuid":      {testProviderUUID},
				"lease_closed.tenant":             {"tenant-lc"},
			},
			want: []LeaseEvent{
				{Type: LeaseClosed, LeaseUUID: "uuid-lc", ProviderUUID: testProviderUUID, Tenant: "tenant-lc"},
			},
		},
		{
			name:      "auto_closed mismatched provider_uuid - events still emitted with warning",
			eventType: LeaseAutoClosed,
			events: map[string][]string{
				"lease_auto_closed.lease_uuid":    {"uuid-1", "uuid-2"},
				"lease_auto_closed.provider_uuid": {"prov-1"},
				"lease_auto_closed.tenant":        {"tenant-1", "tenant-2"},
				"lease_auto_closed.reason":        {"credit_exhausted", "credit_exhausted"},
			},
			want: []LeaseEvent{
				{Type: LeaseAutoClosed, LeaseUUID: "uuid-1", ProviderUUID: "prov-1", Tenant: "tenant-1"},
				{Type: LeaseAutoClosed, LeaseUUID: "uuid-2", ProviderUUID: "", Tenant: "tenant-2"},
			},
		},
		{
			name:      "auto_closed mismatched tenant - entries without tenant warned and skipped",
			eventType: LeaseAutoClosed,
			events: map[string][]string{
				"lease_auto_closed.lease_uuid":    {"uuid-1", "uuid-2"},
				"lease_auto_closed.provider_uuid": {"prov-1", "prov-2"},
				"lease_auto_closed.tenant":        {"tenant-1"},
				"lease_auto_closed.reason":        {"credit_exhausted"},
			},
			want: []LeaseEvent{
				{Type: LeaseAutoClosed, LeaseUUID: "uuid-1", ProviderUUID: "prov-1", Tenant: "tenant-1"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := sub.parseTxEvents(tt.events, tt.eventType)
			if tt.want == nil {
				assert.Empty(t, got)
				return
			}
			require.Len(t, got, len(tt.want))
			for i := range tt.want {
				assert.Equal(t, tt.want[i], got[i], "event at index %d", i)
			}
		})
	}
}

func TestEventSubscriber_HandleMessage(t *testing.T) {
	sub, err := NewEventSubscriber(EventSubscriberConfig{
		URL:          "ws://localhost:26657/websocket",
		ProviderUUID: testProviderUUID,
	})
	require.NoError(t, err)

	// Helper to create result JSON with events
	makeResultJSON := func(events map[string][]string) json.RawMessage {
		result := eventResult{Events: events}
		data, _ := json.Marshal(result)
		return data
	}

	tests := []struct {
		name        string
		message     string
		expectEvent bool
	}{
		{
			name: "valid lease_created message",
			message: func() string {
				resp := jsonRPCResponse{
					JSONRPC: "2.0",
					ID:      1,
					Result: makeResultJSON(map[string][]string{
						"lease_created.lease_uuid":    {"lease-uuid-1"},
						"lease_created.provider_uuid": {testProviderUUID},
						"lease_created.tenant":        {"tenant-addr"},
					}),
				}
				data, _ := json.Marshal(resp)
				return string(data)
			}(),
			expectEvent: true,
		},
		{
			name: "subscription confirmation (empty result)",
			message: func() string {
				resp := jsonRPCResponse{
					JSONRPC: "2.0",
					ID:      1,
					Result:  nil,
				}
				data, _ := json.Marshal(resp)
				return string(data)
			}(),
			expectEvent: false,
		},
		{
			name: "rpc error",
			message: func() string {
				resp := jsonRPCResponse{
					JSONRPC: "2.0",
					ID:      1,
					Error: &rpcError{
						Code:    -1,
						Message: "some error",
					},
				}
				data, _ := json.Marshal(resp)
				return string(data)
			}(),
			expectEvent: false,
		},
		{
			name: "message with the ID of no subscription",
			message: func() string {
				resp := jsonRPCResponse{
					JSONRPC: "2.0",
					ID:      99,
					Result: makeResultJSON(map[string][]string{
						"lease_created.lease_uuid":    {"lease-uuid-1"},
						"lease_created.provider_uuid": {testProviderUUID},
						"lease_created.tenant":        {"tenant-addr"},
					}),
				}
				data, _ := json.Marshal(resp)
				return string(data)
			}(),
			expectEvent: false,
		},
		{
			name:        "invalid json",
			message:     "not json",
			expectEvent: false,
		},
	}

	// Subscribe to receive events
	events := sub.Subscribe()
	defer sub.Unsubscribe(events)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Drain any existing events
			select {
			case <-events:
			default:
			}

			sub.handleMessage([]byte(tt.message))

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
		// Drain channel
		for len(events) > 0 {
			<-events
		}

		msg := func() []byte {
			resp := jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      3,
				Result: makeResultJSON(map[string][]string{
					"lease_closed.lease_uuid":    {"uuid-1", "uuid-2", "uuid-3"},
					"lease_closed.provider_uuid": {testProviderUUID, testProviderUUID, testProviderUUID},
					"lease_closed.tenant":        {"tenant-1", "tenant-2", "tenant-3"},
				}),
			}
			data, _ := json.Marshal(resp)
			return data
		}()

		sub.handleMessage(msg)

		var received []LeaseEvent
		for range 3 {
			select {
			case ev := <-events:
				received = append(received, ev)
			case <-time.After(100 * time.Millisecond):
				t.Fatalf("expected 3 events, got %d", len(received))
			}
		}

		require.Len(t, received, 3)
		for i, ev := range received {
			assert.Equal(t, LeaseClosed, ev.Type, "event %d type", i)
			assert.Equal(t, testProviderUUID, ev.ProviderUUID, "event %d provider", i)
		}
		assert.Equal(t, "uuid-1", received[0].LeaseUUID)
		assert.Equal(t, "tenant-1", received[0].Tenant)
		assert.Equal(t, "uuid-2", received[1].LeaseUUID)
		assert.Equal(t, "tenant-2", received[1].Tenant)
		assert.Equal(t, "uuid-3", received[2].LeaseUUID)
		assert.Equal(t, "tenant-3", received[2].Tenant)

		// Verify no extra events
		select {
		case ev := <-events:
			t.Fatalf("unexpected extra event: %+v", ev)
		default:
		}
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

func TestEventSubscriber_ConnectAndRunSubscriptions(t *testing.T) {
	// Collect subscription requests sent by connectAndRun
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

	// Run connectAndRun in a goroutine
	errCh := make(chan error, 1)
	go func() {
		errCh <- sub.connectAndRun(ctx)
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

	// Cancel context to stop connectAndRun and wait for goroutine to exit
	cancel()
	select {
	case <-errCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for connectAndRun to exit")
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
		// Close immediately to trigger a read error in connectAndRun,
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

		// Answer the four subscription requests so connectAndRun reaches its steady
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
