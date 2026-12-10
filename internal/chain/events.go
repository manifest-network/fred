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

// subscription is one CometBFT event query of the subscriber, with the way to
// read the events of a message the query matched.
//
// Build one with txSubscription or blockSubscription. They take the event type
// once and derive from it both the query and what a message yields, so the two
// cannot disagree. A query that names one kind of message and a decoder that
// reads the other would compile, subscribe without an error and then deliver
// nothing (ENG-450, ENG-2267).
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

	// condition is the attribute the query requires of an event. The decoder
	// requires it again of every event it takes; see attributeCondition.
	condition attributeCondition

	// events returns the typed event list the query was matched against.
	events func(*eventResult) []abciEvent
}

// txSubscription returns the subscription to the events of one type that
// transactions emit. condition restricts it by one attribute of the event.
func txSubscription(id int, name string, event LeaseEventType, condition attributeCondition) subscription {
	return subscription{
		id:        id,
		name:      name,
		query:     "tm.event='Tx' AND " + condition.query(event),
		event:     event,
		condition: condition,
		events: func(result *eventResult) []abciEvent {
			return result.Data.Value.TxResult.Result.Events
		},
	}
}

// blockSubscription returns the subscription to the events of one type that a
// block's BeginBlocker and EndBlocker emit. condition restricts it by one
// attribute of the event.
func blockSubscription(id int, name string, event LeaseEventType, condition attributeCondition) subscription {
	return subscription{
		id:        id,
		name:      name,
		query:     "tm.event='NewBlockEvents' AND " + condition.query(event),
		event:     event,
		condition: condition,
		events: func(result *eventResult) []abciEvent {
			return result.Data.Value.Events
		},
	}
}

// attributeCondition requires one attribute of an event to have one value,
// such as provider_uuid='…'.
//
// A subscription applies it twice: in its query, and to each event it decodes.
// The query alone selects messages, not events. The node matches it against
// the attributes of every event of a transaction or block taken together, so
// one event that satisfies it brings along every other event of its type,
// whatever their own attributes. Both uses read the same key and value, so
// the events a subscription delivers are the events its query asks for.
type attributeCondition struct {
	key   string
	value string
}

// query returns the condition as CometBFT query syntax for one event type.
func (c attributeCondition) query(event LeaseEventType) string {
	return fmt.Sprintf("%s.%s='%s'", event, c.key, c.value)
}

// ofProvider matches the events of one provider. providerUUID is a validated
// UUID, so it cannot break out of the quotes.
func ofProvider(providerUUID string) attributeCondition {
	return attributeCondition{key: "provider_uuid", value: providerUUID}
}

// ofExhaustedCredit matches the auto-closes for exhausted credit.
func ofExhaustedCredit() attributeCondition {
	return attributeCondition{key: "reason", value: "credit_exhausted"}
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
		txSubscription(subscriptionIDLeaseCreated, "lease created", LeaseCreated, ofProvider(providerUUID)),
		txSubscription(subscriptionIDAutoClose, "lease auto-closed by a transaction", LeaseAutoClosed, ofExhaustedCredit()),
		txSubscription(subscriptionIDLeaseClosed, "lease closed", LeaseClosed, ofProvider(providerUUID)),
		blockSubscription(subscriptionIDLeaseExpired, "lease expired", LeaseExpired, ofProvider(providerUUID)),
		blockSubscription(subscriptionIDAutoCloseBlock, "lease auto-closed by the EndBlocker", LeaseAutoClosed, ofExhaustedCredit()),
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

		// Connect and run until error. Reset backoff only if the connection stayed
		// subscribed for at least reconnectMax, so a peer that accepts and
		// immediately drops the socket still backs off.
		held, err := s.runSession(ctx)
		if err != nil {
			slog.Error("websocket error", "error", err)
		}
		if backoffStable(held, s.reconnectMax) {
			expBackoff.Reset()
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

// backoffStable reports whether a subscribed WebSocket session lasted long
// enough to reset reconnect backoff. A zero held duration (never subscribed)
// or non-positive threshold never resets backoff.
func backoffStable(held, stabilityWindow time.Duration) bool {
	return stabilityWindow > 0 && held >= stabilityWindow
}

// runSession connects to the websocket, subscribes, and processes messages
// until an error or shutdown occurs, returning how long the connection remained
// subscribed (zero if it failed before finishing subscriptions).
func (s *EventSubscriber) runSession(ctx context.Context) (time.Duration, error) {
	// Connect
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}

	conn, _, err := dialer.DialContext(ctx, s.url, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to connect: %w", err)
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
		return 0, fmt.Errorf("failed to set initial read deadline: %w", err)
	}
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(readWait))
	})

	for _, sub := range s.subscriptions {
		if err := s.subscribe(conn, sub.query, sub.id); err != nil {
			return 0, fmt.Errorf("failed to subscribe to %s events: %w", sub.name, err)
		}
		slog.Info("subscribed to chain events", "subscription", sub.name, "query", sub.query)
	}
	subscribedAt := time.Now()

	// Start ping ticker to keep connection alive
	pingTicker := time.NewTicker(s.pingInterval)
	defer pingTicker.Stop()

	// Channel to signal read errors, subscription refusals, and completion
	readErr := make(chan error, 1)
	subErr := make(chan error, 1)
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
			if err := s.handleMessage(message); err != nil {
				select {
				case subErr <- err:
				default:
				}
				return
			}
		}
	}()

	// Main loop: handle pings and wait for errors
	for {
		select {
		case <-ctx.Done():
			return time.Since(subscribedAt), ctx.Err()
		case <-s.done:
			return time.Since(subscribedAt), nil
		case err := <-subErr:
			// A required subscription was refused by the peer; return 0 held
			// duration so reconnect backoff does not reset on a peer that keeps
			// the socket open while rejecting subscriptions.
			return 0, err
		case err := <-readErr:
			return time.Since(subscribedAt), fmt.Errorf("read error: %w", err)
		case <-pingTicker.C:
			if err := conn.WriteControl(websocket.PingMessage, []byte{}, time.Now().Add(10*time.Second)); err != nil {
				return time.Since(subscribedAt), fmt.Errorf("ping error: %w", err)
			}
		}
	}
}

// subscribe sends a subscription request with a bounded write deadline so a
// stalled peer cannot hang the reconnect loop indefinitely.
func (s *EventSubscriber) subscribe(conn *websocket.Conn, query string, id int) error {
	req := jsonRPCRequest{
		JSONRPC: "2.0",
		Method:  "subscribe",
		ID:      id,
		Params: map[string]string{
			"query": query,
		},
	}

	if err := conn.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return err
	}
	defer func() { _ = conn.SetWriteDeadline(time.Time{}) }()
	return conn.WriteJSON(req)
}

// handleMessage processes a received WebSocket message. It returns a non-nil
// error only when the peer returns a JSON-RPC error for one of the required
// subscriptions, signalling runSession to tear down and reconnect.
func (s *EventSubscriber) handleMessage(message []byte) error {
	var resp jsonRPCResponse
	if err := json.Unmarshal(message, &resp); err != nil {
		s.trackInvalidMessage("json_unmarshal_error", err)
		return nil
	}

	// Check for RPC errors
	if resp.Error != nil {
		slog.Warn("received RPC error",
			"id", resp.ID,
			"code", resp.Error.Code,
			"message", resp.Error.Message,
		)
		if sub, ok := s.subscriptionByID(resp.ID); ok {
			return fmt.Errorf("subscription %q (id %d) rejected by RPC (code %d): %s",
				sub.name, resp.ID, resp.Error.Code, resp.Error.Message)
		}
		return nil
	}

	if len(resp.Result) == 0 {
		// This is normal for subscription confirmations
		return nil
	}

	// Parse the result to extract events
	var result eventResult
	if err := json.Unmarshal(resp.Result, &result); err != nil {
		s.trackInvalidMessage("result_unmarshal_error", err)
		return nil
	}

	// The ID says which query the message matched, and so which events to
	// take from it.
	sub, ok := s.subscriptionByID(resp.ID)
	if !ok {
		s.trackInvalidMessage("unknown_subscription_id", nil)
		return nil
	}

	// Reset invalid message counter on successful event processing
	s.mu.Lock()
	s.invalidMsgCount = 0
	s.mu.Unlock()

	// Extract lease events and broadcast to all subscribers.
	// A single TX can contain multiple lease operations (e.g. batch close),
	// and a single block several expiries and auto-closes, so we must iterate
	// all extracted events. A subscription confirmation has none.
	for _, event := range sub.parseEvents(sub.events(&result)) {
		s.broadcast(event)
	}
	return nil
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

// parseEvents extracts the LeaseEvents of one type from the events of a
// transaction or of a block.
//
// It reads the typed event list, never the flattened attribute map the node
// matched the query against. The map holds one array per "type.key", with the
// value of that attribute in every event of the message, so an event that
// lacks an attribute shifts the arrays: the provider of the second
// lease_closed would be paired with the lease of the first. The typed list
// keeps each event's attributes together, and an event that lacks one is
// skipped alone.
//
// It keeps one event type because a message that matches several queries is
// delivered once per query, each time with every event of its transaction or
// block. A transaction that creates one lease of this provider and closes
// another arrives on the lease_created and on the lease_closed subscription:
// the first delivery yields the create and the second the close. Taking every
// type from every delivery would broadcast both twice; taking the first type
// found would broadcast the create twice and never the close. A block carries
// up to 100 auto-closes of any provider next to the expiries and the events
// of other modules.
//
// An event is kept when it satisfies the subscription's condition: this
// provider for the types queried by provider, exhausted credit for
// lease_auto_closed, of any provider. An event that lacks the attribute
// satisfies nothing. lease_auto_closed is kept only with a tenant, which is
// what the watcher acts on.
func (sub subscription) parseEvents(events []abciEvent) []LeaseEvent {
	var result []LeaseEvent
	for _, event := range events {
		if event.Type != string(sub.event) {
			continue
		}

		var leaseUUID, providerUUID, tenant string
		var conditionValue string
		var hasConditionKey bool
		for _, attr := range event.Attributes {
			switch attr.Key {
			case "lease_uuid":
				leaseUUID = attr.Value
			case "provider_uuid":
				providerUUID = attr.Value
			case "tenant":
				tenant = attr.Value
			}
			if attr.Key == sub.condition.key {
				conditionValue, hasConditionKey = attr.Value, true
			}
		}

		if leaseUUID == "" {
			slog.Warn("skipping lease event: empty lease_uuid", "event_type", sub.event)
			continue
		}
		if !hasConditionKey {
			slog.Warn("skipping lease event: missing "+sub.condition.key,
				"lease_uuid", leaseUUID, "event_type", sub.event)
			continue
		}
		if conditionValue != sub.condition.value {
			continue
		}
		if sub.event == LeaseAutoClosed && tenant == "" {
			slog.Warn("skipping auto-closed event: missing tenant", "lease_uuid", leaseUUID)
			continue
		}

		slog.Info("received lease event",
			"type", sub.event,
			"lease_uuid", leaseUUID,
			"provider_uuid", providerUUID,
			"tenant", tenant,
		)

		result = append(result, LeaseEvent{
			Type:         sub.event,
			LeaseUUID:    leaseUUID,
			ProviderUUID: providerUUID,
			Tenant:       tenant,
		})
	}
	return result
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

// eventResult is the result of a subscription message: the typed events of
// what the query matched, each with its attributes kept together.
//
// A Tx message carries the transaction's events at
// Data.Value.TxResult.Result.Events and a NewBlockEvents message the block's
// at Data.Value.Events. Neither has anything at the other's path. The node
// also sends the flattened attribute map it matched the query against, which
// the subscriber does not read; see parseEvents.
type eventResult struct {
	Data struct {
		Value struct {
			Events   []abciEvent `json:"events"`
			TxResult struct {
				Result struct {
					Events []abciEvent `json:"events"`
				} `json:"result"`
			} `json:"TxResult"`
		} `json:"value"`
	} `json:"data"`
}

// abciEvent is one event of a transaction or of a block.
type abciEvent struct {
	Type       string          `json:"type"`
	Attributes []abciAttribute `json:"attributes"`
}

// abciAttribute is one attribute of an event.
type abciAttribute struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}
