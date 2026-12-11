package chain

import (
	"encoding/json"
	"testing"

	abci "github.com/cometbft/cometbft/abci/types"
	cmtpubsub "github.com/cometbft/cometbft/libs/pubsub"
	cmtquery "github.com/cometbft/cometbft/libs/pubsub/query"
	coretypes "github.com/cometbft/cometbft/rpc/core/types"
	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
	cmttypes "github.com/cometbft/cometbft/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file run the subscriber's queries through CometBFT's own
// event bus, query matcher and JSON encoding, the three things a hand-written
// message cannot check. A query that names the wrong kind of message compiles,
// subscribes without an error and then matches nothing: that is how the
// lease_expired subscription stayed dead from the day it was written (ENG-450),
// and how lease_auto_closed died when x/billing v3 moved it to the EndBlocker
// (ENG-2267).

// nodeSubscriptionLimit is CometBFT's default max_subscriptions_per_client.
const nodeSubscriptionLimit = 5

// testNode is the event side of a CometBFT node with the subscriber connected
// to it: the node's event bus, holding one subscription per query of the
// subscriber.
type testNode struct {
	t          *testing.T
	bus        *cmttypes.EventBus
	subscriber *EventSubscriber
	// out[i] is the node's subscription for subscriber.subscriptions[i].
	out []cmttypes.Subscription
}

const testNodeClient = "providerd"

func newTestNode(t *testing.T) *testNode {
	t.Helper()

	subscriber, err := NewEventSubscriber(EventSubscriberConfig{
		URL:          "ws://localhost:26657/websocket",
		ProviderUUID: testProviderUUID,
	})
	require.NoError(t, err)

	bus := cmttypes.NewEventBus()
	require.NoError(t, bus.Start())
	t.Cleanup(func() { _ = bus.Stop() })

	node := &testNode{t: t, bus: bus, subscriber: subscriber}
	for _, sub := range subscriber.subscriptions {
		query, err := cmtquery.New(sub.query)
		require.NoError(t, err, "the node must accept the %s query", sub.name)
		out, err := bus.Subscribe(t.Context(), testNodeClient, query, 16)
		require.NoError(t, err)
		node.out = append(node.out, out)
	}
	return node
}

// publishBlock publishes the events a block's BeginBlocker and EndBlocker
// emitted, as the node does once per block.
func (n *testNode) publishBlock(events ...abci.Event) {
	n.t.Helper()
	require.NoError(n.t, n.bus.PublishEventNewBlockEvents(cmttypes.EventDataNewBlockEvents{
		Height: 1871,
		Events: events,
	}))
}

// publishTx publishes the events one transaction emitted.
func (n *testNode) publishTx(events ...abci.Event) {
	n.t.Helper()
	require.NoError(n.t, n.bus.PublishEventTx(cmttypes.EventDataTx{TxResult: abci.TxResult{
		Height: 1871,
		Tx:     []byte("tx"),
		Result: abci.ExecTxResult{Events: events},
	}}))
}

// deliver sends the subscriber every message the node matched, encoded as the
// node's WebSocket endpoint encodes it, and returns the number of messages and
// the lease events the subscriber broadcast for them.
//
// The bus handles its commands in order, so ending the subscriptions after the
// publishes and waiting for that to take effect leaves every matched message in
// a subscription's buffer. A node is done after one call.
func (n *testNode) deliver() (messages int, events []LeaseEvent) {
	n.t.Helper()

	received := n.subscriber.Subscribe()
	defer n.subscriber.Unsubscribe(received)

	require.NoError(n.t, n.bus.UnsubscribeAll(n.t.Context(), testNodeClient))
	for i, out := range n.out {
		sub := n.subscriber.subscriptions[i]
		<-out.Canceled()
		require.ErrorIs(n.t, out.Err(), cmtpubsub.ErrUnsubscribed)

		for len(out.Out()) > 0 {
			msg := <-out.Out()
			// rpc/core/events.go builds exactly this response for a
			// subscription message.
			response := rpctypes.NewRPCSuccessResponse(
				rpctypes.JSONRPCIntID(sub.id),
				&coretypes.ResultEvent{Query: sub.query, Data: msg.Data(), Events: msg.Events()},
			)
			require.Nil(n.t, response.Error)
			wire, err := json.Marshal(response)
			require.NoError(n.t, err)

			require.NoError(n.t, n.subscriber.handleMessage(wire))
			messages++
		}
	}

	for len(received) > 0 {
		events = append(events, <-received)
	}
	return messages, events
}

func leaseABCIEvent(eventType LeaseEventType, leaseUUID, tenant, providerUUID string, extra ...abci.EventAttribute) abci.Event {
	return abci.Event{
		Type: string(eventType),
		Attributes: append([]abci.EventAttribute{
			{Key: "lease_uuid", Value: leaseUUID, Index: true},
			{Key: "tenant", Value: tenant, Index: true},
			{Key: "provider_uuid", Value: providerUUID, Index: true},
		}, extra...),
	}
}

func creditExhausted() abci.EventAttribute {
	return abci.EventAttribute{Key: "reason", Value: "credit_exhausted", Index: true}
}

// An unrelated event every block carries, emitted by another module.
func mintABCIEvent() abci.Event {
	return abci.Event{
		Type: "mint",
		Attributes: []abci.EventAttribute{
			{Key: "amount", Value: "1000", Index: true},
		},
	}
}

func TestEventSubscriber_NodeAcceptsEverySubscription(t *testing.T) {
	node := newTestNode(t) // compiles every query with the node's parser

	assert.LessOrEqual(t, len(node.subscriber.subscriptions), nodeSubscriptionLimit,
		"a node refuses the query past max_subscriptions_per_client and keeps the connection open")

	ids := make(map[int]struct{})
	queries := make(map[string]struct{})
	for _, sub := range node.subscriber.subscriptions {
		ids[sub.id] = struct{}{}
		queries[sub.query] = struct{}{}
	}
	assert.Len(t, ids, len(node.subscriber.subscriptions), "a message is attributed to its query by ID")
	assert.Len(t, queries, len(node.subscriber.subscriptions))
}

// x/billing v3 closes the leases of an exhausted stream from its EndBlocker.
func TestEventSubscriber_ReceivesAutoCloseFromEndBlocker(t *testing.T) {
	node := newTestNode(t)

	node.publishBlock(
		mintABCIEvent(),
		leaseABCIEvent(LeaseAutoClosed, "lease-ours-1", "tenant-a", testProviderUUID, creditExhausted()),
		leaseABCIEvent(LeaseAutoClosed, "lease-theirs", "tenant-b", testProviderUUID2, creditExhausted()),
		leaseABCIEvent(LeaseAutoClosed, "lease-ours-2", "tenant-c", testProviderUUID, creditExhausted()),
	)

	messages, events := node.deliver()

	assert.Equal(t, 1, messages)
	assert.Equal(t, []LeaseEvent{
		{Type: LeaseAutoClosed, LeaseUUID: "lease-ours-1", ProviderUUID: testProviderUUID, Tenant: "tenant-a"},
		{Type: LeaseAutoClosed, LeaseUUID: "lease-theirs", ProviderUUID: testProviderUUID2, Tenant: "tenant-b"},
		{Type: LeaseAutoClosed, LeaseUUID: "lease-ours-2", ProviderUUID: testProviderUUID, Tenant: "tenant-c"},
	}, events)
}

// The chain expires a pending lease from its EndBlocker, in every x/billing
// version.
func TestEventSubscriber_ReceivesExpiryFromEndBlocker(t *testing.T) {
	node := newTestNode(t)

	node.publishBlock(
		mintABCIEvent(),
		leaseABCIEvent(LeaseExpired, "lease-theirs", "tenant-b", testProviderUUID2),
		leaseABCIEvent(LeaseExpired, "lease-ours", "tenant-a", testProviderUUID),
	)

	messages, events := node.deliver()

	assert.Equal(t, 1, messages)
	assert.Equal(t, []LeaseEvent{
		{Type: LeaseExpired, LeaseUUID: "lease-ours", ProviderUUID: testProviderUUID, Tenant: "tenant-a"},
	}, events)
}

func TestEventSubscriber_IgnoresBlockWithoutOwnExpiry(t *testing.T) {
	node := newTestNode(t)

	node.publishBlock(
		mintABCIEvent(),
		leaseABCIEvent(LeaseExpired, "lease-theirs", "tenant-b", testProviderUUID2),
	)

	messages, events := node.deliver()

	assert.Zero(t, messages)
	assert.Empty(t, events)
}

// A block that holds an expiry and an auto-close matches both block queries,
// so the node sends it twice. Every event is still broadcast once.
func TestEventSubscriber_BlockMatchingBothQueriesIsNotDuplicated(t *testing.T) {
	node := newTestNode(t)

	node.publishBlock(
		leaseABCIEvent(LeaseExpired, "lease-expired", "tenant-a", testProviderUUID),
		leaseABCIEvent(LeaseAutoClosed, "lease-auto-closed", "tenant-b", testProviderUUID, creditExhausted()),
	)

	messages, events := node.deliver()

	assert.Equal(t, 2, messages)
	assert.ElementsMatch(t, []LeaseEvent{
		{Type: LeaseExpired, LeaseUUID: "lease-expired", ProviderUUID: testProviderUUID, Tenant: "tenant-a"},
		{Type: LeaseAutoClosed, LeaseUUID: "lease-auto-closed", ProviderUUID: testProviderUUID, Tenant: "tenant-b"},
	}, events)
}

// x/billing v2 closes the leases from the MsgWithdraw that finds the credit
// exhausted.
func TestEventSubscriber_ReceivesAutoCloseFromTransaction(t *testing.T) {
	node := newTestNode(t)

	node.publishTx(
		leaseABCIEvent(LeaseAutoClosed, "lease-ours", "tenant-a", testProviderUUID, creditExhausted()),
		leaseABCIEvent(LeaseAutoClosed, "lease-theirs", "tenant-b", testProviderUUID2, creditExhausted()),
	)

	messages, events := node.deliver()

	assert.Equal(t, 1, messages)
	assert.Equal(t, []LeaseEvent{
		{Type: LeaseAutoClosed, LeaseUUID: "lease-ours", ProviderUUID: testProviderUUID, Tenant: "tenant-a"},
		{Type: LeaseAutoClosed, LeaseUUID: "lease-theirs", ProviderUUID: testProviderUUID2, Tenant: "tenant-b"},
	}, events)
}

// The node matches the query against the attributes of every event of the
// transaction taken together, so the first auto-close alone makes this
// transaction match. The other two are not auto-closes for exhausted credit
// and must not reach the watcher as if they were.
func TestEventSubscriber_AutoCloseForAnotherReasonIsNotDelivered(t *testing.T) {
	node := newTestNode(t)

	node.publishTx(
		leaseABCIEvent(LeaseAutoClosed, "lease-exhausted", "tenant-a", testProviderUUID2, creditExhausted()),
		leaseABCIEvent(LeaseAutoClosed, "lease-without-reason", "tenant-b", testProviderUUID2),
		leaseABCIEvent(LeaseAutoClosed, "lease-other-reason", "tenant-c", testProviderUUID2,
			abci.EventAttribute{Key: "reason", Value: "another_reason", Index: true}),
	)

	messages, events := node.deliver()

	assert.Equal(t, 1, messages)
	assert.Equal(t, []LeaseEvent{
		{Type: LeaseAutoClosed, LeaseUUID: "lease-exhausted", ProviderUUID: testProviderUUID2, Tenant: "tenant-a"},
	}, events)
}

// On x/billing v3 a lease of a frozen stream that a MsgCloseLease closes
// before the EndBlocker reaches it is reported as lease_closed, with
// closed_by='credit_exhaustion'.
func TestEventSubscriber_ReceivesCreditExhaustionCloseFromTransaction(t *testing.T) {
	node := newTestNode(t)

	node.publishTx(leaseABCIEvent(LeaseClosed, "lease-ours", "tenant-a", testProviderUUID,
		abci.EventAttribute{Key: "closed_by", Value: "credit_exhaustion", Index: true},
	))

	messages, events := node.deliver()

	assert.Equal(t, 1, messages)
	assert.Equal(t, []LeaseEvent{
		{Type: LeaseClosed, LeaseUUID: "lease-ours", ProviderUUID: testProviderUUID, Tenant: "tenant-a"},
	}, events)
}

func TestEventSubscriber_ReceivesLeaseCreatedFromTransaction(t *testing.T) {
	node := newTestNode(t)

	node.publishTx(leaseABCIEvent(LeaseCreated, "lease-ours", "tenant-a", testProviderUUID))

	messages, events := node.deliver()

	assert.Equal(t, 1, messages)
	assert.Equal(t, []LeaseEvent{
		{Type: LeaseCreated, LeaseUUID: "lease-ours", ProviderUUID: testProviderUUID, Tenant: "tenant-a"},
	}, events)
}

// A tenant can create one lease and close another in one transaction. The
// transaction matches the lease_created and the lease_closed query, so the
// node delivers it twice, each time with both events.
func TestEventSubscriber_TransactionMatchingTwoQueriesYieldsEachEventOnce(t *testing.T) {
	node := newTestNode(t)

	node.publishTx(
		leaseABCIEvent(LeaseCreated, "lease-created", "tenant-a", testProviderUUID),
		leaseABCIEvent(LeaseClosed, "lease-closed", "tenant-a", testProviderUUID),
	)

	messages, events := node.deliver()

	assert.Equal(t, 2, messages)
	assert.ElementsMatch(t, []LeaseEvent{
		{Type: LeaseCreated, LeaseUUID: "lease-created", ProviderUUID: testProviderUUID, Tenant: "tenant-a"},
		{Type: LeaseClosed, LeaseUUID: "lease-closed", ProviderUUID: testProviderUUID, Tenant: "tenant-a"},
	}, events)
}

// On x/billing v2 the MsgWithdraw that auto-closes leases can share a
// transaction with a MsgCloseLease.
func TestEventSubscriber_TransactionWithAutoCloseAndCloseYieldsBoth(t *testing.T) {
	node := newTestNode(t)

	node.publishTx(
		leaseABCIEvent(LeaseAutoClosed, "lease-auto-closed", "tenant-a", testProviderUUID2, creditExhausted()),
		leaseABCIEvent(LeaseClosed, "lease-closed", "tenant-b", testProviderUUID),
	)

	messages, events := node.deliver()

	assert.Equal(t, 2, messages)
	assert.ElementsMatch(t, []LeaseEvent{
		{Type: LeaseAutoClosed, LeaseUUID: "lease-auto-closed", ProviderUUID: testProviderUUID2, Tenant: "tenant-a"},
		{Type: LeaseClosed, LeaseUUID: "lease-closed", ProviderUUID: testProviderUUID, Tenant: "tenant-b"},
	}, events)
}

// The node matches a query against a map that flattens the attributes of every
// event of the transaction, so the second close alone makes this transaction
// match. Read from that map, the provider of the second close would be paired
// with the lease of the first.
func TestEventSubscriber_CloseWithoutProviderDoesNotShiftTheNextClose(t *testing.T) {
	node := newTestNode(t)

	node.publishTx(
		abci.Event{Type: string(LeaseClosed), Attributes: []abci.EventAttribute{
			{Key: "lease_uuid", Value: "lease-without-provider", Index: true},
			{Key: "tenant", Value: "tenant-a", Index: true},
		}},
		leaseABCIEvent(LeaseClosed, "lease-ours", "tenant-b", testProviderUUID),
	)

	messages, events := node.deliver()

	assert.Equal(t, 1, messages)
	assert.Equal(t, []LeaseEvent{
		{Type: LeaseClosed, LeaseUUID: "lease-ours", ProviderUUID: testProviderUUID, Tenant: "tenant-b"},
	}, events)
}
