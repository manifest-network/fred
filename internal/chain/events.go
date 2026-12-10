package chain

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/manifest-network/fred/internal/metrics"
)

// LeaseEventType represents the type of lease event.
type LeaseEventType string

const (
	LeaseCreated      LeaseEventType = "lease_created"
	LeaseAcknowledged LeaseEventType = "lease_acknowledged"
	LeaseRejected     LeaseEventType = "lease_rejected"
	LeaseClosed       LeaseEventType = "lease_closed"
	LeaseExpired      LeaseEventType = "lease_expired"
	LeaseAutoClosed   LeaseEventType = "lease_auto_closed" // Credit exhaustion (any provider)
)

// droppedEvents is the fred_events_dropped_total series of an event type. An
// event of any other type is never published, so it has none.
func droppedEvents(eventType LeaseEventType) (prometheus.Counter, bool) {
	switch eventType {
	case LeaseCreated:
		return metrics.EventsDropped.Created, true
	case LeaseAcknowledged:
		return metrics.EventsDropped.Acknowledged, true
	case LeaseRejected:
		return metrics.EventsDropped.Rejected, true
	case LeaseClosed:
		return metrics.EventsDropped.Closed, true
	case LeaseExpired:
		return metrics.EventsDropped.Expired, true
	case LeaseAutoClosed:
		return metrics.EventsDropped.AutoClosed, true
	default:
		return nil, false
	}
}

const (
	// DefaultEventChannelCapacity is the default buffer size for subscriber channels.
	// If the channel fills up, events will be dropped with a warning log.
	// Monitor fred_events_dropped_total metric for capacity issues.
	DefaultEventChannelCapacity = 1000

	// invalidMsgThreshold is the count at which invalid message logging escalates to warning.
	invalidMsgThreshold = 10

	// readGoroutineCleanupTimeout is how long to wait for the read goroutine to finish during cleanup.
	readGoroutineCleanupTimeout = 5 * time.Second

	// WebSocket JSON-RPC subscription IDs. The node answers every message of a
	// subscription with the ID of its request, so the ID says which query a
	// message matched.
	subscriptionIDLeaseCreated   = 1 // Lease creation events for this provider
	subscriptionIDAutoClose      = 2 // Auto-closes of any provider, emitted by a transaction (x/billing v2)
	subscriptionIDLeaseClosed    = 3 // Lease closure events for this provider
	subscriptionIDLeaseExpired   = 4 // Lease expiry events for this provider, emitted by the EndBlocker
	subscriptionIDAutoCloseBlock = 5 // Auto-closes of any provider, emitted by the EndBlocker (x/billing v3)
)

// subscription is one CometBFT event query of the subscriber.
type subscription struct {
	id    int
	name  string
	query string

	// event is the one event type the subscription delivers. A message says
	// only that its query matched: a transaction's message carries every event
	// of the transaction and a block's every event of the block, so a message
	// that matches two queries arrives once per query. Each delivery yields
	// its own query's events, and no event is broadcast twice or left out.
	event LeaseEventType

	// block is true when the query matches a block's own events, those of its
	// BeginBlocker and EndBlocker, and false when it matches a transaction's.
	block bool
}

// leaseSubscriptions returns the queries a provider subscribes to.
//
// A CometBFT query matches one kind of message. An event a transaction emits
// is delivered with tm.event='Tx'; an event the chain emits from its
// EndBlocker belongs to no transaction and is delivered with
// tm.event='NewBlockEvents', one message per block. A Tx query never matches
// the second kind (ENG-450, ENG-2267).
//
// lease_auto_closed has a query of each kind: x/billing v2 emits it from the
// MsgWithdraw that finds the credit exhausted, x/billing v3 from the
// EndBlocker. Neither is filtered by provider, because the watcher reacts to
// the auto-closes of other providers.
//
// A node accepts max_subscriptions_per_client queries per connection, 5 by
// default. It refuses the next one with an RPC error and keeps the connection
// open, so a sixth query here would stay silent instead of failing.
func leaseSubscriptions(providerUUID string) []subscription {
	return []subscription{
		{
			id:    subscriptionIDLeaseCreated,
			name:  "lease created",
			query: fmt.Sprintf("tm.event='Tx' AND lease_created.provider_uuid='%s'", providerUUID),
			event: LeaseCreated,
		},
		{
			id:    subscriptionIDAutoClose,
			name:  "lease auto-closed by a transaction",
			query: "tm.event='Tx' AND lease_auto_closed.reason='credit_exhausted'",
			event: LeaseAutoClosed,
		},
		{
			id:    subscriptionIDLeaseClosed,
			name:  "lease closed",
			query: fmt.Sprintf("tm.event='Tx' AND lease_closed.provider_uuid='%s'", providerUUID),
			event: LeaseClosed,
		},
		{
			id:    subscriptionIDLeaseExpired,
			name:  "lease expired",
			query: fmt.Sprintf("tm.event='NewBlockEvents' AND lease_expired.provider_uuid='%s'", providerUUID),
			event: LeaseExpired,
			block: true,
		},
		{
			id:    subscriptionIDAutoCloseBlock,
			name:  "lease auto-closed by the EndBlocker",
			query: "tm.event='NewBlockEvents' AND lease_auto_closed.reason='credit_exhausted'",
			event: LeaseAutoClosed,
			block: true,
		},
	}
}

// LeaseEvent represents a lease-related event from the chain.
type LeaseEvent struct {
	Type         LeaseEventType
	LeaseUUID    string
	ProviderUUID string
	Tenant       string
}

// EventSubscriber handles WebSocket subscription to CometBFT events.
// It supports multiple consumers via Subscribe() - each subscriber gets
// its own channel and receives all events (fan-out pattern).
type EventSubscriber struct {
	url              string
	providerUUID     string
	subscriptions    []subscription
	pingInterval     time.Duration
	reconnectInitial time.Duration
	reconnectMax     time.Duration
	channelCapacity  int
	conn             *websocket.Conn
	done             chan struct{}
	mu               sync.Mutex

	// Fan-out: multiple subscribers each with their own channel
	subscribers   map[chan LeaseEvent]struct{}
	subscribersMu sync.RWMutex
	nextSubID     int // For logging/debugging

	// closed is set to 1 when Close() is called to prevent races between
	// broadcast() and Close(). Using atomic to avoid lock contention.
	closed atomic.Bool

	// Track invalid messages for escalated logging
	invalidMsgCount    int
	lastInvalidMsgTime time.Time
}

// EventSubscriberConfig holds configuration for the event subscriber.
type EventSubscriberConfig struct {
	URL              string
	ProviderUUID     string
	PingInterval     time.Duration
	ReconnectInitial time.Duration
	ReconnectMax     time.Duration
	ChannelCapacity  int // Buffer size for subscriber channels (default: 1000)
}

// NewEventSubscriber creates a new event subscriber.
func NewEventSubscriber(cfg EventSubscriberConfig) (*EventSubscriber, error) {
	// Validate provider UUID format to prevent query injection (defense in depth)
	// The UUID is interpolated into WebSocket subscription queries, so we must ensure
	// it contains only valid UUID characters (hex digits and dashes) to prevent injection.
	if _, err := uuid.Parse(cfg.ProviderUUID); err != nil {
		return nil, fmt.Errorf("invalid provider UUID format: %w", err)
	}

	// Apply defaults using cmp.Or (returns first non-zero value)
	pingInterval := cmp.Or(cfg.PingInterval, 30*time.Second)
	reconnectInitial := cmp.Or(cfg.ReconnectInitial, time.Second)
	reconnectMax := cmp.Or(cfg.ReconnectMax, 60*time.Second)
	channelCapacity := cmp.Or(max(cfg.ChannelCapacity, 0), DefaultEventChannelCapacity)

	return &EventSubscriber{
		url:              cfg.URL,
		providerUUID:     cfg.ProviderUUID,
		subscriptions:    leaseSubscriptions(cfg.ProviderUUID),
		pingInterval:     pingInterval,
		reconnectInitial: reconnectInitial,
		reconnectMax:     reconnectMax,
		channelCapacity:  channelCapacity,
		done:             make(chan struct{}),
		subscribers:      make(map[chan LeaseEvent]struct{}),
	}, nil
}

// Subscribe creates a new subscription and returns a channel that receives all events.
// Each subscriber gets its own buffered channel. Call Unsubscribe when done to avoid leaks.
// Returns a bidirectional channel so it can be passed to Unsubscribe for cleanup.
// Returns nil if the subscriber has been closed.
func (s *EventSubscriber) Subscribe() chan LeaseEvent {
	// Check closed state before subscribing
	if s.closed.Load() {
		slog.Warn("attempted to subscribe to closed event subscriber")
		return nil
	}

	ch := make(chan LeaseEvent, s.channelCapacity)

	s.subscribersMu.Lock()
	// Double-check closed state under lock
	if s.closed.Load() {
		s.subscribersMu.Unlock()
		slog.Warn("attempted to subscribe to closed event subscriber")
		return nil
	}
	s.subscribers[ch] = struct{}{}
	s.nextSubID++
	subID := s.nextSubID
	s.subscribersMu.Unlock()

	slog.Debug("new event subscriber registered", "subscriber_id", subID, "channel_capacity", s.channelCapacity)
	return ch
}

// Unsubscribe removes a subscription and closes its channel.
// Safe to call multiple times or with a nil channel.
func (s *EventSubscriber) Unsubscribe(ch chan LeaseEvent) {
	if ch == nil {
		return
	}

	s.subscribersMu.Lock()
	defer s.subscribersMu.Unlock()

	if _, exists := s.subscribers[ch]; exists {
		delete(s.subscribers, ch)
		close(ch)
		slog.Debug("event subscriber unregistered")
	}
}

// broadcast sends an event to all subscribers. Non-blocking: if a subscriber's
// channel is full, the event is dropped for that subscriber with a warning.
func (s *EventSubscriber) broadcast(event LeaseEvent) {
	// Sends are nonblocking, so the existing subscriber lock can own their
	// entire lifetime. Unsubscribe and Close take its write side before closing
	// channels; no separate admission counter or panic recovery is needed.
	s.subscribersMu.RLock()
	if s.closed.Load() {
		s.subscribersMu.RUnlock()
		return
	}
	var dropped int
	for ch := range s.subscribers {
		select {
		case ch <- event:
		default:
			dropped++
		}
	}
	s.subscribersMu.RUnlock()
	if dropped != 0 {
		if counter, ok := droppedEvents(event.Type); ok {
			counter.Add(float64(dropped))
		}
		slog.Warn("subscriber channels full, dropping event",
			"event_type", event.Type, "lease_uuid", event.LeaseUUID, "subscribers", dropped)
	}
}

// Start begins listening for events. It will automatically reconnect on failure.
func (s *EventSubscriber) Start(ctx context.Context) error {
	// Configure exponential backoff with jitter using cenkalti/backoff
	expBackoff := backoff.NewExponentialBackOff()
	expBackoff.InitialInterval = s.reconnectInitial
	expBackoff.MaxInterval = s.reconnectMax
	expBackoff.MaxElapsedTime = 0 // Never stop retrying
	expBackoff.RandomizationFactor = 0.25
	expBackoff.Multiplier = 2.0
	expBackoff.Reset()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return nil
		default:
		}

		// Connect and run until error
		err := s.connectAndRun(ctx)
		if err != nil {
			slog.Error("websocket error", "error", err)
		}

		// Check if we should stop
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return nil
		default:
		}

		// Get next backoff duration (includes jitter)
		wait := expBackoff.NextBackOff()
		slog.Info("reconnecting websocket", "backoff", wait)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return nil
		case <-time.After(wait):
		}
	}
}

// connectAndRun connects to the websocket and processes messages until an error occurs.
func (s *EventSubscriber) connectAndRun(ctx context.Context) error {
	// Connect
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}

	conn, _, err := dialer.DialContext(ctx, s.url, nil)
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}

	s.mu.Lock()
	s.conn = conn
	s.mu.Unlock()

	// Cleanup function to close connection and wait for read goroutine
	// We declare readDone here so we can reference it in the defer
	var readDone chan struct{}
	defer func() {
		// Close connection first to unblock any pending ReadMessage
		s.mu.Lock()
		if s.conn != nil {
			if err := s.conn.Close(); err != nil {
				slog.Debug("error closing websocket connection", "error", err)
			}
			s.conn = nil
		}
		s.mu.Unlock()

		// Wait for read goroutine to finish (if it was started)
		if readDone != nil {
			select {
			case <-readDone:
			case <-time.After(readGoroutineCleanupTimeout):
				slog.Warn("timeout waiting for read goroutine to finish")
			}
		}
	}()

	slog.Info("websocket connected", "url", s.url)

	// Keep the connection alive AND detect a silently-dropped (half-open) peer.
	// gorilla/websocket only surfaces a dead peer through a read deadline: with no
	// deadline the ping ticker below still writes pings, but a missing pong is never
	// observed, so ReadMessage blocks until the OS TCP retransmit timeout (minutes)
	// after a NAT idle-drop / peer crash / partition (no FIN/RST). During that window
	// chain lease events are missed and reconnect is delayed (ENG-593). Arm an initial
	// read deadline and reset it on every pong, so a run of missed pongs forces
	// ReadMessage to error and trigger reconnect within ~pingInterval..2*pingInterval.
	// Healthy event traffic does not need to reset it: we ping every pingInterval and
	// the server's pong pushes the deadline out well before it expires.
	readWait := 2 * s.pingInterval
	if err := conn.SetReadDeadline(time.Now().Add(readWait)); err != nil {
		return fmt.Errorf("failed to set initial read deadline: %w", err)
	}
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(readWait))
	})

	for _, sub := range s.subscriptions {
		if err := s.subscribe(conn, sub.query, sub.id); err != nil {
			return fmt.Errorf("failed to subscribe to %s events: %w", sub.name, err)
		}
		slog.Info("subscribed to chain events", "subscription", sub.name, "query", sub.query)
	}

	// Start ping ticker to keep connection alive
	pingTicker := time.NewTicker(s.pingInterval)
	defer pingTicker.Stop()

	// Channel to signal read errors and completion
	readErr := make(chan error, 1)
	readDone = make(chan struct{})

	// Read messages in a goroutine
	go func() {
		defer close(readDone)
		for {
			_, message, err := conn.ReadMessage()
			if err != nil {
				// Only send error if channel is not full (non-blocking)
				select {
				case readErr <- err:
				default:
				}
				return
			}
			s.handleMessage(message)
		}
	}()

	// Main loop: handle pings and wait for errors
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return nil
		case err := <-readErr:
			return fmt.Errorf("read error: %w", err)
		case <-pingTicker.C:
			if err := conn.WriteControl(websocket.PingMessage, []byte{}, time.Now().Add(10*time.Second)); err != nil {
				return fmt.Errorf("ping error: %w", err)
			}
		}
	}
}

// subscribe sends a subscription request.
func (s *EventSubscriber) subscribe(conn *websocket.Conn, query string, id int) error {
	req := jsonRPCRequest{
		JSONRPC: "2.0",
		Method:  "subscribe",
		ID:      id,
		Params: map[string]string{
			"query": query,
		},
	}

	return conn.WriteJSON(req)
}

// handleMessage processes a received WebSocket message.
func (s *EventSubscriber) handleMessage(message []byte) {
	var resp jsonRPCResponse
	if err := json.Unmarshal(message, &resp); err != nil {
		s.trackInvalidMessage("json_unmarshal_error", err)
		return
	}

	// Check for RPC errors
	if resp.Error != nil {
		slog.Warn("received RPC error",
			"id", resp.ID,
			"code", resp.Error.Code,
			"message", resp.Error.Message,
		)
		return
	}

	if len(resp.Result) == 0 {
		// This is normal for subscription confirmations
		return
	}

	// Parse the result to extract events
	var result eventResult
	if err := json.Unmarshal(resp.Result, &result); err != nil {
		s.trackInvalidMessage("result_unmarshal_error", err)
		return
	}

	if result.Events == nil {
		// This is normal - not all messages contain events
		return
	}

	// The ID says which query the message matched, and so which events to
	// take from it.
	sub, ok := s.subscriptionByID(resp.ID)
	if !ok {
		s.trackInvalidMessage("unknown_subscription_id", nil)
		return
	}

	// Reset invalid message counter on successful event processing
	s.mu.Lock()
	s.invalidMsgCount = 0
	s.mu.Unlock()

	// Extract lease events and broadcast to all subscribers.
	// A single TX can contain multiple lease operations (e.g. batch close),
	// and a single block several expiries and auto-closes, so we must iterate
	// all extracted events.
	var events []LeaseEvent
	if sub.block {
		events = s.parseBlockEvents(result.Data.Value.Events, sub.event)
	} else {
		events = s.parseTxEvents(result.Events, sub.event)
	}
	for _, event := range events {
		s.broadcast(event)
	}
}

// subscriptionByID returns the subscription whose request had this ID.
func (s *EventSubscriber) subscriptionByID(id int) (subscription, bool) {
	for _, sub := range s.subscriptions {
		if sub.id == id {
			return sub, true
		}
	}
	return subscription{}, false
}

// trackInvalidMessage tracks invalid messages and escalates logging if threshold exceeded.
func (s *EventSubscriber) trackInvalidMessage(reason string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.invalidMsgCount++
	s.lastInvalidMsgTime = time.Now()

	// Build log attributes
	attrs := []any{"reason", reason}
	if err != nil {
		attrs = append(attrs, "error", err)
	}

	switch {
	case s.invalidMsgCount == invalidMsgThreshold:
		// Escalate to warning at threshold
		slog.Warn("high rate of invalid WebSocket messages", append(attrs, "count", s.invalidMsgCount)...)
	case s.invalidMsgCount < invalidMsgThreshold:
		slog.Debug("invalid WebSocket message", attrs...)
	}
	// After threshold, stop logging to avoid spam
}

// parseTxEvents extracts the LeaseEvents of one type from a transaction's
// events.
//
// A single Cosmos TX can contain multiple lease operations (e.g. batch close),
// so event attributes are parallel arrays that must be iterated in lockstep.
//
// It keeps one event type because a transaction that matches several queries
// is delivered once per query, each time with every event of the transaction.
// A transaction that creates one lease of this provider and closes another
// arrives on the lease_created and on the lease_closed subscription: the first
// delivery yields the create and the second the close. Taking every type from
// every delivery would broadcast both twice; taking the first type found would
// broadcast the create twice and never the close.
//
// lease_auto_closed is kept for every provider; any other type only for this
// provider.
func (s *EventSubscriber) parseTxEvents(events map[string][]string, eventType LeaseEventType) []LeaseEvent {
	if eventType == LeaseAutoClosed {
		return s.parseAutoClosedEvents(events)
	}

	prefix := string(eventType)

	leaseUUIDs := events[prefix+".lease_uuid"]
	providerUUIDs := events[prefix+".provider_uuid"]
	tenants := events[prefix+".tenant"]

	var result []LeaseEvent
	for i, leaseUUID := range leaseUUIDs {
		if leaseUUID == "" {
			slog.Warn("skipping lease event: empty lease_uuid at index",
				"index", i, "event_type", eventType,
				"lease_uuid_array_len", len(leaseUUIDs),
			)
			continue
		}

		providerUUID := safeIndex(providerUUIDs, i)
		if providerUUID == "" {
			slog.Warn("skipping lease event: missing provider_uuid at index",
				"index", i, "lease_uuid", leaseUUID, "event_type", eventType,
				"provider_uuid_array_len", len(providerUUIDs),
				"lease_uuid_array_len", len(leaseUUIDs),
			)
			continue
		}
		if providerUUID != s.providerUUID {
			continue
		}

		tenant := safeIndex(tenants, i)
		if tenant == "" && i >= len(tenants) {
			slog.Warn("lease event has missing tenant at index",
				"index", i, "lease_uuid", leaseUUID, "event_type", eventType,
				"tenant_array_len", len(tenants),
				"lease_uuid_array_len", len(leaseUUIDs),
			)
		}

		slog.Info("received lease event",
			"type", eventType,
			"lease_uuid", leaseUUID,
			"provider_uuid", providerUUID,
			"tenant", tenant,
		)

		result = append(result, LeaseEvent{
			Type:         eventType,
			LeaseUUID:    leaseUUID,
			ProviderUUID: providerUUID,
			Tenant:       tenant,
		})
	}

	return result
}

// parseBlockEvents extracts the LeaseEvents of one type from a block's own
// events.
//
// It reads the typed event list, never the flattened attribute map. A block
// message carries every event its BeginBlocker and EndBlocker emitted, and the
// query only says that one of them matched: up to 100 auto-closes of any
// provider share a block with the expiries and with the events of other
// modules. The typed list keeps each event's attributes together.
//
// It keeps one event type because a block that matches both block queries is
// delivered once per query. Each delivery yields its own query's events, so no
// event is broadcast twice.
//
// lease_auto_closed is kept for every provider, as parseAutoClosedEvents does;
// any other type only for this provider.
func (s *EventSubscriber) parseBlockEvents(events []abciEvent, eventType LeaseEventType) []LeaseEvent {
	var result []LeaseEvent
	for _, event := range events {
		if event.Type != string(eventType) {
			continue
		}

		var leaseUUID, providerUUID, tenant string
		for _, attr := range event.Attributes {
			switch attr.Key {
			case "lease_uuid":
				leaseUUID = attr.Value
			case "provider_uuid":
				providerUUID = attr.Value
			case "tenant":
				tenant = attr.Value
			}
		}

		if leaseUUID == "" {
			slog.Warn("skipping block event: empty lease_uuid", "event_type", eventType)
			continue
		}
		if eventType == LeaseAutoClosed {
			if tenant == "" {
				slog.Warn("skipping auto-closed block event: missing tenant", "lease_uuid", leaseUUID)
				continue
			}
		} else if providerUUID != s.providerUUID {
			continue
		}

		slog.Info("received lease block event",
			"type", eventType,
			"lease_uuid", leaseUUID,
			"provider_uuid", providerUUID,
			"tenant", tenant,
		)

		result = append(result, LeaseEvent{
			Type:         eventType,
			LeaseUUID:    leaseUUID,
			ProviderUUID: providerUUID,
			Tenant:       tenant,
		})
	}
	return result
}

// parseAutoClosedEvents parses lease_auto_closed events (from any provider).
// A single TX can auto-close multiple leases (e.g. credit exhaustion).
// Events missing a tenant field are skipped with a warning log.
func (s *EventSubscriber) parseAutoClosedEvents(events map[string][]string) []LeaseEvent {
	prefix := string(LeaseAutoClosed)

	leaseUUIDs := events[prefix+".lease_uuid"]
	if len(leaseUUIDs) == 0 {
		return nil
	}

	tenants := events[prefix+".tenant"]
	providerUUIDs := events[prefix+".provider_uuid"]
	reasons := events[prefix+".reason"]

	var result []LeaseEvent
	for i, leaseUUID := range leaseUUIDs {
		if leaseUUID == "" {
			slog.Warn("skipping auto-closed event: empty lease_uuid at index",
				"index", i,
				"lease_uuid_array_len", len(leaseUUIDs),
			)
			continue
		}

		tenant := safeIndex(tenants, i)
		if tenant == "" {
			slog.Warn("skipping auto-closed event: missing tenant at index",
				"index", i, "lease_uuid", leaseUUID,
				"tenant_array_len", len(tenants),
				"lease_uuid_array_len", len(leaseUUIDs),
			)
			continue
		}

		providerUUID := safeIndex(providerUUIDs, i)
		if providerUUID == "" && i >= len(providerUUIDs) {
			slog.Warn("auto-closed event has missing provider_uuid at index",
				"index", i, "lease_uuid", leaseUUID,
				"provider_uuid_array_len", len(providerUUIDs),
				"lease_uuid_array_len", len(leaseUUIDs),
			)
		}
		reason := safeIndex(reasons, i)

		slog.Info("received lease auto-closed event",
			"lease_uuid", leaseUUID,
			"tenant", tenant,
			"provider_uuid", providerUUID,
			"reason", reason,
		)

		result = append(result, LeaseEvent{
			Type:         LeaseAutoClosed,
			LeaseUUID:    leaseUUID,
			ProviderUUID: providerUUID,
			Tenant:       tenant,
		})
	}

	return result
}

// safeIndex returns the element at index i, or "" if i is out of bounds.
// Used for safe parallel-array access when CometBFT event arrays may have
// mismatched lengths.
func safeIndex(s []string, i int) string {
	if i >= 0 && i < len(s) {
		return s[i]
	}
	return ""
}

// Close shuts down the event subscriber and closes all subscriber channels.
// Safe to call multiple times - subsequent calls are no-ops.
func (s *EventSubscriber) Close() {
	// Set closed flag first to stop any new broadcasts from starting.
	// Use CompareAndSwap to ensure Close() is idempotent.
	if !s.closed.CompareAndSwap(false, true) {
		return // Already closed
	}

	close(s.done)

	s.mu.Lock()
	if s.conn != nil {
		if err := s.conn.Close(); err != nil {
			slog.Debug("error closing websocket connection", "error", err)
		}
	}
	s.mu.Unlock()

	// The write lock waits for nonblocking fan-out and excludes Unsubscribe.
	s.subscribersMu.Lock()
	for ch := range s.subscribers {
		close(ch)
	}
	clear(s.subscribers)
	s.subscribersMu.Unlock()
}

// JSON-RPC types for CometBFT WebSocket.
type jsonRPCRequest struct {
	JSONRPC string            `json:"jsonrpc"`
	Method  string            `json:"method"`
	ID      int               `json:"id"`
	Params  map[string]string `json:"params"`
}

type jsonRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int             `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcError       `json:"error,omitempty"`
}

// eventResult is the result of a subscription message.
//
// Events is the flattened attribute map the node matched the query against:
// one "type.key" entry per attribute, holding that attribute's value in every
// event of the message. Data.Value.Events is the typed event list of a
// NewBlockEvents message; a Tx message has none at that path.
type eventResult struct {
	Events map[string][]string `json:"events"`
	Data   struct {
		Value struct {
			Events []abciEvent `json:"events"`
		} `json:"value"`
	} `json:"data"`
}

// abciEvent is one event of a block, with its attributes kept together.
type abciEvent struct {
	Type       string `json:"type"`
	Attributes []struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	} `json:"attributes"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}
