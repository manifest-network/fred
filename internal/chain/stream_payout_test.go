package chain

import (
	"context"
	stdmath "math"
	"strings"
	"testing"

	sdktypes "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/tx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
)

const (
	testTenantA = "manifest1tenantaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testTenantB = "manifest1tenantbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func leaseEvent(eventType, tenant string) sdktypes.Event {
	return sdktypes.NewEvent(eventType,
		sdktypes.NewAttribute(billingtypes.AttributeKeyLeaseUUID, "0191a1b2-0000-7000-8000-000000000001"),
		sdktypes.NewAttribute(billingtypes.AttributeKeyTenant, tenant),
	)
}

func streamSettledEvent(tenant string) sdktypes.Event {
	return sdktypes.NewEvent(eventTypeStreamSettled,
		sdktypes.NewAttribute(billingtypes.AttributeKeyProviderUUID, "0191a1b2-0000-7000-8000-0000000000aa"),
		sdktypes.NewAttribute(billingtypes.AttributeKeyTenant, tenant),
		sdktypes.NewAttribute(billingtypes.AttributeKeyAmount, "12upwr"),
	)
}

func batchWithdrawEvent() sdktypes.Event {
	return sdktypes.NewEvent(billingtypes.EventTypeBatchWithdraw,
		sdktypes.NewAttribute(billingtypes.AttributeKeyProviderUUID, "0191a1b2-0000-7000-8000-0000000000aa"),
	)
}

func simResult(events ...sdktypes.Event) *sdktypes.Result {
	return &sdktypes.Result{Events: sdktypes.Events(events).ToABCIEvents()}
}

// simulateWith returns a SimulateFn that reports gasUsed and the given events.
func simulateWith(gasUsed uint64, events ...sdktypes.Event) func(context.Context, *tx.SimulateRequest, ...grpc.CallOption) (*tx.SimulateResponse, error) {
	return func(context.Context, *tx.SimulateRequest, ...grpc.CallOption) (*tx.SimulateResponse, error) {
		return &tx.SimulateResponse{GasInfo: &sdktypes.GasInfo{GasUsed: gasUsed}, Result: simResult(events...)}, nil
	}
}

func TestUnseenStreamPayouts(t *testing.T) {
	tests := []struct {
		name string
		sim  *sdktypes.Result
		want uint64
	}{
		{name: "no result", sim: nil, want: 0},
		{name: "no events", sim: simResult(), want: 0},
		{
			name: "events of another module",
			sim:  simResult(sdktypes.NewEvent("transfer", sdktypes.NewAttribute("recipient", testTenantA))),
			want: 0,
		},
		{
			name: "acknowledgement the simulation did not pay for",
			sim:  simResult(leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA)),
			want: 1,
		},
		{
			name: "acknowledgement the simulation paid for",
			sim: simResult(
				streamSettledEvent(testTenantA),
				leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA),
			),
			want: 0,
		},
		{
			name: "several leases of one tenant share a stream",
			sim: simResult(
				leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA),
				leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA),
				leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA),
			),
			want: 1,
		},
		{
			name: "two tenants, neither paid",
			sim: simResult(
				leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA),
				leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantB),
			),
			want: 2,
		},
		{
			name: "two tenants, one paid",
			sim: simResult(
				streamSettledEvent(testTenantB),
				leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA),
				leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantB),
			),
			want: 1,
		},
		{
			name: "lease stored with an upper-case tenant, paid",
			sim: simResult(
				streamSettledEvent(testTenantA),
				leaseEvent(billingtypes.EventTypeLeaseAcknowledged, strings.ToUpper(testTenantA)),
			),
			want: 0,
		},
		{
			name: "upper-case and lower-case spellings are one tenant",
			sim: simResult(
				leaseEvent(billingtypes.EventTypeLeaseAcknowledged, strings.ToUpper(testTenantA)),
				leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA),
			),
			want: 1,
		},
		{
			name: "close the simulation did not pay for",
			sim:  simResult(leaseEvent(billingtypes.EventTypeLeaseClosed, testTenantA)),
			want: 1,
		},
		{
			name: "close the simulation paid for",
			sim: simResult(
				streamSettledEvent(testTenantA),
				leaseEvent(billingtypes.EventTypeLeaseClosed, testTenantA),
			),
			want: 0,
		},
		{
			name: "a rejection settles no stream",
			sim:  simResult(leaseEvent(billingtypes.EventTypeLeaseRejected, testTenantA)),
			want: 0,
		},
		{
			name: "lease event without a tenant",
			sim: simResult(sdktypes.NewEvent(billingtypes.EventTypeLeaseAcknowledged,
				sdktypes.NewAttribute(billingtypes.AttributeKeyLeaseUUID, "0191a1b2-0000-7000-8000-000000000001"))),
			want: 0,
		},
		{
			name: "withdrawal that paid nothing in the simulation",
			sim:  simResult(batchWithdrawEvent()),
			want: 1,
		},
		{
			name: "withdrawal that paid streams in the simulation still assumes one",
			sim: simResult(
				streamSettledEvent(testTenantA),
				streamSettledEvent(testTenantB),
				batchWithdrawEvent(),
			),
			want: 1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, unseenStreamPayouts(tc.sim))
		})
	}
}

// An acknowledgement simulated in the block that settled the tenant's stream
// reported about 130,600 gas on a v3 chain and then used up to about 178,400,
// because it paid the stream. 1.3 times the simulated gas (169,780) is below
// that; the estimate has to cover it.
func TestClient_simulateGas_coversUnseenStreamPayout(t *testing.T) {
	const simulated, used = 130_600, 178_410
	c, signer := newTestClientWithGas(t, 1_500_000, 0, 1.3)
	c.txService = &mockTxService{SimulateFn: simulateWith(simulated,
		leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA),
	)}

	gas, _, err := c.simulateGas(context.Background(), signer, []sdktypes.Msg{newTestMsg(signer.Address())})
	require.NoError(t, err)
	assert.Equal(t, uint64(208_780), gas, "floor(1.3 * (simulated + one stream payout))")
	assert.Greater(t, gas, uint64(used))
}

// A simulation that already paid the stream measured the payout: nothing is added.
func TestClient_simulateGas_noAllowanceWhenSimulationPaid(t *testing.T) {
	c, signer := newTestClientWithGas(t, 1_500_000, 0, 1.3)
	c.txService = &mockTxService{SimulateFn: simulateWith(159_000,
		streamSettledEvent(testTenantA),
		leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA),
	)}

	gas, _, err := c.simulateGas(context.Background(), signer, []sdktypes.Msg{newTestMsg(signer.Address())})
	require.NoError(t, err)
	assert.Equal(t, uint64(206_700), gas, "floor(1.3 * simulated)")
}

func TestClient_simulateGas_withdrawalAssumesOneUnseenPayout(t *testing.T) {
	c, signer := newTestClientWithGas(t, 1_500_000, 0, 1.3)
	c.txService = &mockTxService{SimulateFn: simulateWith(201_900,
		streamSettledEvent(testTenantA),
		batchWithdrawEvent(),
	)}

	gas, _, err := c.simulateGas(context.Background(), signer, []sdktypes.Msg{newTestMsg(signer.Address())})
	require.NoError(t, err)
	assert.Equal(t, uint64(301_470), gas, "floor(1.3 * (simulated + one stream payout))")
}

// The allowance is part of the estimate max_gas_limit is checked against:
// 1.3 * 130,600 fits under the cap, 1.3 * (130,600 + 30,000) does not.
func TestClient_simulateGas_allowanceCountsTowardCap(t *testing.T) {
	c, signer := newTestClientWithGas(t, 150_000, 200_000, 1.3)
	c.txService = &mockTxService{SimulateFn: simulateWith(130_600,
		leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA),
	)}

	_, _, err := c.simulateGas(context.Background(), signer, []sdktypes.Msg{newTestMsg(signer.Address())})
	require.ErrorIs(t, err, errGasExceedsCap)
}

func TestClient_simulateGas_allowanceOverflow(t *testing.T) {
	c, signer := newTestClientWithGas(t, 1_500_000, 0, 1.0)
	c.txService = &mockTxService{SimulateFn: simulateWith(stdmath.MaxUint64-streamPayoutGas+1,
		leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA),
	)}

	_, acct, err := c.simulateGas(context.Background(), signer, []sdktypes.Msg{newTestMsg(signer.Address())})
	require.ErrorContains(t, err, "gas overflow")
	require.NotErrorIs(t, err, errGasExceedsCap, "an overflow is a failed simulation, not a refusal")
	assert.NotNil(t, acct, "the account is still returned for the fallback attempt")
}

// The transaction is signed with the estimate that includes the allowance.
func TestClient_broadcast_signsWithStreamPayoutAllowance(t *testing.T) {
	c, signer := newTestClientWithGas(t, 1_500_000, 0, 1.3)
	var signedGas uint64
	c.txService = &mockTxService{
		SimulateFn: simulateWith(130_600,
			leaseEvent(billingtypes.EventTypeLeaseAcknowledged, testTenantA),
		),
		BroadcastTxFn: captureGas(t, &signedGas, c, signer),
		GetTxFn:       okGetTx(),
	}

	_, err := broadcastWithSignerForTest(c, context.Background(), signer, []sdktypes.Msg{newTestMsg(signer.Address())}, defaultBroadcastOpts())
	require.NoError(t, err)
	assert.Equal(t, uint64(208_780), signedGas)
}
