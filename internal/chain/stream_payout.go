package chain

import (
	"strings"

	sdktypes "github.com/cosmos/cosmos-sdk/types"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
)

// A gas simulation can miss a stream payout that the transaction then makes.
//
// Since x/billing consensus version 3 the chain settles what a tenant owes a
// provider per stream, one per (provider, tenant, denom). Acknowledging or
// closing a lease settles the lease's stream first, and a withdrawal settles
// the provider's streams. A settlement that finds something due transfers it to
// the provider's payout address, and that transfer costs gas.
//
// Simulate runs on the state and the block time of the last committed block. A
// stream that was settled in that block has accrued nothing at that time, so
// the simulation transfers nothing for it. The transaction itself executes in a
// later block, where the stream has accrued again, and pays for the transfer
// the simulation left out. That happens whenever one tenant's leases are
// acknowledged in consecutive blocks, and gas_adjustment alone does not cover
// it for a small transaction (ENG-2213).
//
// simulateGas therefore adds streamPayoutGas to the simulated gas for every
// payout the simulation may have missed, before gas_adjustment is applied: the
// estimate becomes what the simulation would have reported one block later.

// streamPayoutGas is the gas one stream payout adds to a transaction: the
// provider read and the bank transfer. It measured about 28,400 on a v3 chain;
// the value is rounded up because the transfer's cost grows with the length of
// the balances it writes.
const streamPayoutGas uint64 = 30_000

// eventTypeStreamSettled is the type of the event x/billing emits for each
// stream payout. The manifest-ledger release this module is built against
// predates settlement streams and has no constant for it.
const eventTypeStreamSettled = "stream_settled"

// unseenStreamPayouts returns how many stream payouts the transaction may make
// that its simulation, whose result is given, did not. A simulation that
// returned no result counts none.
//
// An acknowledgement or a close settles one stream per tenant of its leases
// (the simulation names each lease's tenant in a lease event), and the
// simulation paid the tenants it emitted a stream_settled event for. Every
// other tenant counts as one unseen payout. That over-counts a tenant whose
// stream has nothing to pay in the transaction either, such as a tenant's
// first lease with the provider, and under-counts a tenant whose leases are
// priced in several denoms.
//
// A withdrawal settles streams the simulation does not name unless it paid
// them, so the streams it left out cannot be counted. One is assumed. A
// withdrawal simulated in the block after several of the provider's streams
// were settled can still run out of gas; the out-of-gas retry covers that.
//
// A chain that still settles per lease (consensus version 2) emits no
// stream_settled event, so every acknowledgement, close and withdrawal gets the
// allowance there. An acknowledgement pays nothing on such a chain and does not
// need it.
func unseenStreamPayouts(sim *sdktypes.Result) uint64 {
	if sim == nil {
		return 0
	}
	settled := make(map[string]struct{}) // tenants whose stream the transaction settles
	paid := make(map[string]struct{})    // tenants whose stream the simulation paid
	withdrawal := false
	for _, ev := range sim.GetEvents() {
		switch ev.Type {
		case billingtypes.EventTypeLeaseAcknowledged, billingtypes.EventTypeLeaseClosed:
			if tenant, ok := eventTenant(ev); ok {
				settled[tenant] = struct{}{}
			}
		case eventTypeStreamSettled:
			if tenant, ok := eventTenant(ev); ok {
				paid[tenant] = struct{}{}
			}
		case billingtypes.EventTypeBatchWithdraw:
			withdrawal = true
		}
	}

	var unseen uint64
	for tenant := range settled {
		if _, ok := paid[tenant]; !ok {
			unseen++
		}
	}
	if withdrawal {
		unseen++
	}
	return unseen
}

// eventTenant returns the tenant an x/billing event names, in lower case. A
// lease event carries the tenant as the lease stores it, which may be the
// upper-case bech32 spelling, while stream_settled carries the canonical
// lower-case one.
func eventTenant(ev sdktypes.Event) (string, bool) {
	for _, attr := range ev.Attributes {
		if attr.Key == billingtypes.AttributeKeyTenant && attr.Value != "" {
			return strings.ToLower(attr.Value), true
		}
	}
	return "", false
}
