// Package chain provides clients for interacting with the Manifest blockchain.
//
// # Client
//
// The Client provides gRPC-based access to chain queries and transactions:
//
//   - Query leases by UUID, provider, or state; query credit accounts and
//     provider withdrawable balances
//   - Submit transactions: acknowledge / reject / close leases, withdraw
//     funds by provider
//   - Wait for transaction confirmation with retry logic
//   - Ping for health checks
//
// All query operations support context cancellation and include Prometheus metrics.
// Each chain write has one TxTimeout budget spanning signer acquisition, account
// lookup, simulation, broadcast, retries, and inclusion. Batched writes share that
// budget across sub-batches and retain partial committed results on failure.
// Withdrawal cursor lookup uses the same write budget.
//
// The signer pool owns cancellable account-sequence permits. Every primary and
// sub-signer transaction holds its signer through inclusion; primary grant and
// funding writes share that ownership with single-signer fallback batches.
//
// # EventSubscriber
//
// The EventSubscriber connects to CometBFT's WebSocket interface to receive
// real-time lease events:
//
//   - lease_created: New lease for this provider
//   - lease_closed: Lease of this provider closed by a transaction
//   - lease_expired: Pending lease of this provider expired
//   - lease_auto_closed: Lease of any provider closed for exhausted credit
//
// A subscription matches one kind of message. An event a transaction emits is
// a Tx event; an event the chain emits from its EndBlocker belongs to no
// transaction and is a NewBlockEvents event, delivered once per block with
// every other event of that block. lease_expired is a block event.
// lease_auto_closed is a block event on x/billing v3 and a Tx event on
// x/billing v2, so it has a subscription of each kind.
//
// A message carries every event of its transaction or block, and one that
// matches several queries is delivered once per query. The subscriber takes
// from each delivery only the event type of the query it answers, so a
// transaction that creates one lease and closes another yields both events,
// each once. It reads the message's typed event list, where each event keeps
// its own attributes, and requires of each event the attribute its query
// names: the node matches a query against the whole message, so one matching
// event brings along the others of its type.
//
// The subscriber uses a fan-out pattern where multiple consumers can subscribe
// independently. Each consumer gets its own buffered channel.
//
// # Signer
//
// The Signer handles transaction signing using the Cosmos SDK keyring:
//
//   - Loads keys from file, OS keychain, or test backend
//   - Signs transactions with proper chain ID and account info
//   - Provides the provider's bech32 address
//
// # Error Handling
//
// The package defines ChainTxError for wrapping Cosmos SDK transaction errors.
// This enables error inspection with errors.Is() for specific error codes
// like insufficient funds or invalid sequence.
//
// # Reconnection
//
// The EventSubscriber implements automatic reconnection with exponential backoff:
//
//	Initial: 1 second
//	Max: 60 seconds
//	Multiplier: 2x
//
// The Client uses retry logic for transient gRPC errors (Unavailable, Unknown).
package chain
