package chain

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cosmossdk.io/math"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/tx"
	authtypes "github.com/cosmos/cosmos-sdk/x/auth/types"
	"github.com/cosmos/cosmos-sdk/x/authz"
	banktypes "github.com/cosmos/cosmos-sdk/x/bank/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// mockAuthzQuerier implements authzQuerier for tests.
type mockAuthzQuerier struct {
	grantsFn func(ctx context.Context, in *authz.QueryGrantsRequest, opts ...grpc.CallOption) (*authz.QueryGrantsResponse, error)
}

func (m *mockAuthzQuerier) Grants(ctx context.Context, in *authz.QueryGrantsRequest, opts ...grpc.CallOption) (*authz.QueryGrantsResponse, error) {
	if m.grantsFn != nil {
		return m.grantsFn(ctx, in, opts...)
	}
	return &authz.QueryGrantsResponse{}, nil
}

// mockBankQuerier implements bankQuerier for tests.
type mockBankQuerier struct {
	balanceFn func(ctx context.Context, in *banktypes.QueryBalanceRequest, opts ...grpc.CallOption) (*banktypes.QueryBalanceResponse, error)
}

func (m *mockBankQuerier) Balance(ctx context.Context, in *banktypes.QueryBalanceRequest, opts ...grpc.CallOption) (*banktypes.QueryBalanceResponse, error) {
	if m.balanceFn != nil {
		return m.balanceFn(ctx, in, opts...)
	}
	return &banktypes.QueryBalanceResponse{
		Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(100_000_000)},
	}, nil
}

// mockTxBroadcaster implements txBroadcaster for tests.
type mockTxBroadcaster struct {
	broadcastTxFn       func(ctx context.Context, msg sdk.Msg) (string, error)
	broadcastMultiMsgFn func(ctx context.Context, msgs []sdk.Msg) (string, error)
}

func (m *mockTxBroadcaster) broadcastTx(ctx context.Context, msg sdk.Msg) (string, error) {
	if m.broadcastTxFn != nil {
		return m.broadcastTxFn(ctx, msg)
	}
	return "tx-hash", nil
}

func (m *mockTxBroadcaster) broadcastMultiMsgTx(ctx context.Context, msgs []sdk.Msg) (string, error) {
	if m.broadcastMultiMsgFn != nil {
		return m.broadcastMultiMsgFn(ctx, msgs)
	}
	return "tx-hash", nil
}

func TestEnsureGrants_AllGrantsMissing(t *testing.T) {
	pool := newTestSignerPool(t, 3)
	var broadcastCount atomic.Int32

	authzQ := &mockAuthzQuerier{} // returns empty grants (all missing)
	broadcaster := &mockTxBroadcaster{
		broadcastMultiMsgFn: func(ctx context.Context, msgs []sdk.Msg) (string, error) {
			broadcastCount.Add(1)
			// 3 sub-signers × 3 msg types = 9 grants
			assert.Len(t, msgs, 9)
			return "tx-hash", nil
		},
	}

	err := EnsureGrants(t.Context(), authzQ, broadcaster, pool)
	require.NoError(t, err)
	assert.Equal(t, int32(1), broadcastCount.Load(), "should batch all grants in one tx")
}

func TestEnsureGrants_AllGrantsExist(t *testing.T) {
	pool := newTestSignerPool(t, 3)
	var broadcastCount atomic.Int32

	authzQ := &mockAuthzQuerier{
		grantsFn: func(ctx context.Context, in *authz.QueryGrantsRequest, opts ...grpc.CallOption) (*authz.QueryGrantsResponse, error) {
			// All grants exist
			return &authz.QueryGrantsResponse{
				Grants: []*authz.Grant{{}},
			}, nil
		},
	}
	broadcaster := &mockTxBroadcaster{
		broadcastMultiMsgFn: func(ctx context.Context, msgs []sdk.Msg) (string, error) {
			broadcastCount.Add(1)
			return "tx-hash", nil
		},
	}

	err := EnsureGrants(t.Context(), authzQ, broadcaster, pool)
	require.NoError(t, err)
	assert.Equal(t, int32(0), broadcastCount.Load(), "should not broadcast when all grants exist")
}

func TestEnsureGrants_BatchFails_FallbackToIndividual(t *testing.T) {
	pool := newTestSignerPool(t, 1)
	var individualCount atomic.Int32

	authzQ := &mockAuthzQuerier{} // all missing
	broadcaster := &mockTxBroadcaster{
		broadcastMultiMsgFn: func(ctx context.Context, msgs []sdk.Msg) (string, error) {
			return "", errors.New("batch failed")
		},
		broadcastTxFn: func(ctx context.Context, msg sdk.Msg) (string, error) {
			individualCount.Add(1)
			return "tx-hash", nil
		},
	}

	err := EnsureGrants(t.Context(), authzQ, broadcaster, pool)
	require.NoError(t, err)
	assert.Equal(t, int32(3), individualCount.Load(), "should fall back to 3 individual grants")
}

func TestEnsureGrants_NoSubSigners(t *testing.T) {
	pool := newTestSignerPool(t, 0)

	err := EnsureGrants(t.Context(), &mockAuthzQuerier{}, &mockTxBroadcaster{}, pool)
	require.NoError(t, err) // no-op
}

func TestEnsureFunding_SubSignersBelowMinimum(t *testing.T) {
	pool := newTestSignerPool(t, 3)
	var broadcastCount atomic.Int32
	subAddrs := pool.SubSignerAddresses()

	bankQ := &mockBankQuerier{
		balanceFn: func(ctx context.Context, in *banktypes.QueryBalanceRequest, opts ...grpc.CallOption) (*banktypes.QueryBalanceResponse, error) {
			if in.Address == pool.ProviderAddress() {
				return &banktypes.QueryBalanceResponse{
					Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(500_000_000)},
				}, nil
			}
			// Sub-signers 1 and 2 are below minimum, sub-signer 3 is funded
			if in.Address == subAddrs[0] || in.Address == subAddrs[1] {
				return &banktypes.QueryBalanceResponse{
					Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(1_000)},
				}, nil
			}
			return &banktypes.QueryBalanceResponse{
				Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(50_000_000)},
			}, nil
		},
	}
	broadcaster := &mockTxBroadcaster{
		broadcastMultiMsgFn: func(ctx context.Context, msgs []sdk.Msg) (string, error) {
			broadcastCount.Add(1)
			assert.Len(t, msgs, 2, "should fund 2 sub-signers")
			return "tx-hash", nil
		},
	}

	minBalance := sdk.NewCoin("umfx", math.NewInt(10_000_000))
	topUp := sdk.NewCoin("umfx", math.NewInt(50_000_000))

	err := EnsureFunding(t.Context(), bankQ, broadcaster, pool, minBalance, topUp)
	require.NoError(t, err)
	assert.Equal(t, int32(1), broadcastCount.Load())
}

func TestEnsureFunding_AllSubSignersFunded(t *testing.T) {
	pool := newTestSignerPool(t, 3)
	var broadcastCount atomic.Int32

	bankQ := &mockBankQuerier{} // default returns 100 MFX for all
	broadcaster := &mockTxBroadcaster{
		broadcastMultiMsgFn: func(ctx context.Context, msgs []sdk.Msg) (string, error) {
			broadcastCount.Add(1)
			return "tx-hash", nil
		},
	}

	minBalance := sdk.NewCoin("umfx", math.NewInt(10_000_000))
	topUp := sdk.NewCoin("umfx", math.NewInt(50_000_000))

	err := EnsureFunding(t.Context(), bankQ, broadcaster, pool, minBalance, topUp)
	require.NoError(t, err)
	assert.Equal(t, int32(0), broadcastCount.Load(), "no funding needed")
}

func TestEnsureFunding_ProviderInsufficientBalance(t *testing.T) {
	pool := newTestSignerPool(t, 3)

	bankQ := &mockBankQuerier{
		balanceFn: func(ctx context.Context, in *banktypes.QueryBalanceRequest, opts ...grpc.CallOption) (*banktypes.QueryBalanceResponse, error) {
			if in.Address == pool.ProviderAddress() {
				return &banktypes.QueryBalanceResponse{
					Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(100)}, // very low
				}, nil
			}
			return &banktypes.QueryBalanceResponse{
				Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(0)}, // sub-signers empty
			}, nil
		},
	}
	broadcaster := &mockTxBroadcaster{}

	minBalance := sdk.NewCoin("umfx", math.NewInt(10_000_000))
	topUp := sdk.NewCoin("umfx", math.NewInt(50_000_000))

	err := EnsureFunding(t.Context(), bankQ, broadcaster, pool, minBalance, topUp)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "insufficient")
}

func TestEnsureGrants_AuthzNotFoundTreatedAsMissing(t *testing.T) {
	// The authz module returns an error (not empty grants) when no grant exists.
	// grantExists must treat "authorization not found" as false, not as an error.
	pool := newTestSignerPool(t, 1)
	var broadcastCount atomic.Int32

	authzQ := &mockAuthzQuerier{
		grantsFn: func(ctx context.Context, in *authz.QueryGrantsRequest, opts ...grpc.CallOption) (*authz.QueryGrantsResponse, error) {
			return nil, errors.New("codespace authz code 2: authorization not found: authorization not found for /liftedinit.billing.v1.MsgAcknowledgeLease type")
		},
	}
	broadcaster := &mockTxBroadcaster{
		broadcastMultiMsgFn: func(ctx context.Context, msgs []sdk.Msg) (string, error) {
			broadcastCount.Add(1)
			return "tx-hash", nil
		},
	}

	err := EnsureGrants(t.Context(), authzQ, broadcaster, pool)
	require.NoError(t, err)
	assert.Equal(t, int32(1), broadcastCount.Load(), "should create grants when authz returns not-found error")
}

func TestEnsureGrants_QueryError(t *testing.T) {
	pool := newTestSignerPool(t, 1)

	authzQ := &mockAuthzQuerier{
		grantsFn: func(ctx context.Context, in *authz.QueryGrantsRequest, opts ...grpc.CallOption) (*authz.QueryGrantsResponse, error) {
			return nil, errors.New("authz query unavailable")
		},
	}
	broadcaster := &mockTxBroadcaster{}

	err := EnsureGrants(t.Context(), authzQ, broadcaster, pool)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to query grant")
	assert.ErrorIs(t, err, ErrGrantsUnverified,
		"a failed grant QUERY must report ErrGrantsUnverified: it says nothing about whether the grants exist (ENG-688)")
}

// TestEnsureGrants_CreateFailure_IsNotUnverified is the other half of the
// ENG-688 discriminator. Asserting only that a query error carries the sentinel
// would still pass if EnsureGrants wrapped *every* error with it, which would
// disable the caller's fallback entirely.
func TestEnsureGrants_CreateFailure_IsNotUnverified(t *testing.T) {
	pool := newTestSignerPool(t, 1)

	// Queries succeed and report every grant missing — a positive fact.
	authzQ := &mockAuthzQuerier{}
	broadcaster := &mockTxBroadcaster{
		broadcastMultiMsgFn: func(ctx context.Context, msgs []sdk.Msg) (string, error) {
			return "", errors.New("batch broadcast failed")
		},
		broadcastTxFn: func(ctx context.Context, msg sdk.Msg) (string, error) {
			return "", errors.New("individual broadcast failed")
		},
	}

	err := EnsureGrants(t.Context(), authzQ, broadcaster, pool)
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrGrantsUnverified,
		"grants known-missing and uncreatable is a positive fact, not an unverified read")
}

func TestEnsureGrantsWithRetry_RecoversAfterTransientQueryError(t *testing.T) {
	pool := newTestSignerPool(t, 1)
	var queryCalls atomic.Int32

	authzQ := &mockAuthzQuerier{
		grantsFn: func(ctx context.Context, in *authz.QueryGrantsRequest, opts ...grpc.CallOption) (*authz.QueryGrantsResponse, error) {
			if queryCalls.Add(1) == 1 {
				return nil, errors.New("rpc error: code = Unavailable desc = i/o timeout")
			}
			return &authz.QueryGrantsResponse{Grants: []*authz.Grant{{}}}, nil
		},
	}
	broadcaster := &mockTxBroadcaster{
		broadcastMultiMsgFn: func(ctx context.Context, msgs []sdk.Msg) (string, error) {
			t.Error("no grant should be broadcast: the second attempt found them all present")
			return "", nil
		},
	}

	err := EnsureGrantsWithRetry(t.Context(), authzQ, broadcaster, pool)
	require.NoError(t, err, "a transient query failure must not be fatal")
	// Attempt 1 aborts on its first query; attempt 2 runs all len(grantedMsgTypes) queries.
	assert.Equal(t, int32(1+len(grantedMsgTypes)), queryCalls.Load(),
		"expected one aborted attempt followed by one complete attempt")
}

func TestEnsureGrantsWithRetry_ExhaustsAttempts_PreservesSentinel(t *testing.T) {
	pool := newTestSignerPool(t, 1)
	var queryCalls atomic.Int32

	authzQ := &mockAuthzQuerier{
		grantsFn: func(ctx context.Context, in *authz.QueryGrantsRequest, opts ...grpc.CallOption) (*authz.QueryGrantsResponse, error) {
			queryCalls.Add(1)
			return nil, errors.New("rpc error: code = Unavailable desc = i/o timeout")
		},
	}

	err := EnsureGrantsWithRetry(t.Context(), authzQ, &mockTxBroadcaster{}, pool)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrGrantsUnverified,
		"the retry wrapper must not swallow the sentinel; losing it here silently restores the demote-on-failed-read bug")
	// Each attempt aborts on its first query.
	assert.Equal(t, int32(grantMaxRetries), queryCalls.Load())
}

func TestEnsureGrantsWithRetry_HonoursContextBudget(t *testing.T) {
	pool := newTestSignerPool(t, 1)

	// Far shorter than grantInitialBackoff, so the loop must abandon inside the
	// backoff sleep rather than serving out the whole ladder.
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	authzQ := &mockAuthzQuerier{
		grantsFn: func(ctx context.Context, in *authz.QueryGrantsRequest, opts ...grpc.CallOption) (*authz.QueryGrantsResponse, error) {
			return nil, errors.New("rpc error: code = Unavailable desc = i/o timeout")
		},
	}

	start := time.Now()
	err := EnsureGrantsWithRetry(ctx, authzQ, &mockTxBroadcaster{}, pool)
	elapsed := time.Since(start)

	require.Error(t, err)
	assert.Less(t, elapsed, grantInitialBackoff,
		"must abandon on the caller's deadline instead of sleeping out the backoff ladder")
	assert.ErrorIs(t, err, ErrGrantsUnverified,
		"an expired budget must still report WHY the grants are unverified, or the caller demotes on a timeout")
}

func TestEnsureFunding_BatchFails_FallbackToIndividual(t *testing.T) {
	pool := newTestSignerPool(t, 2)
	var individualCount atomic.Int32

	bankQ := &mockBankQuerier{
		balanceFn: func(ctx context.Context, in *banktypes.QueryBalanceRequest, opts ...grpc.CallOption) (*banktypes.QueryBalanceResponse, error) {
			if in.Address == pool.ProviderAddress() {
				return &banktypes.QueryBalanceResponse{
					Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(500_000_000)},
				}, nil
			}
			return &banktypes.QueryBalanceResponse{
				Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(0)}, // needs funding
			}, nil
		},
	}
	broadcaster := &mockTxBroadcaster{
		broadcastMultiMsgFn: func(ctx context.Context, msgs []sdk.Msg) (string, error) {
			if len(msgs) > 1 {
				return "", &txUnexecutedError{err: errors.New("batch failed")}
			}
			individualCount.Add(1)
			return "tx-hash", nil
		},
		broadcastTxFn: func(ctx context.Context, msg sdk.Msg) (string, error) {
			t.Fatal("individual funding fallback must use single-attempt broadcastMultiMsgTx, not retrying broadcastTx")
			return "", nil
		},
	}

	minBalance := sdk.NewCoin("umfx", math.NewInt(10_000_000))
	topUp := sdk.NewCoin("umfx", math.NewInt(50_000_000))

	err := EnsureFunding(t.Context(), bankQ, broadcaster, pool, minBalance, topUp)
	require.NoError(t, err)
	assert.Equal(t, int32(2), individualCount.Load(), "should fall back to 2 individual sends")
}

func TestEnsureFunding_BalanceQueryFailure_SkipsSubSigner(t *testing.T) {
	pool := newTestSignerPool(t, 2)
	subAddrs := pool.SubSignerAddresses()
	var broadcastCount atomic.Int32

	bankQ := &mockBankQuerier{
		balanceFn: func(ctx context.Context, in *banktypes.QueryBalanceRequest, opts ...grpc.CallOption) (*banktypes.QueryBalanceResponse, error) {
			if in.Address == pool.ProviderAddress() {
				return &banktypes.QueryBalanceResponse{
					Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(500_000_000)},
				}, nil
			}
			// First sub-signer: query fails
			if in.Address == subAddrs[0] {
				return nil, errors.New("rpc unavailable")
			}
			// Second sub-signer: needs funding
			return &banktypes.QueryBalanceResponse{
				Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(0)},
			}, nil
		},
	}
	broadcaster := &mockTxBroadcaster{
		broadcastMultiMsgFn: func(ctx context.Context, msgs []sdk.Msg) (string, error) {
			broadcastCount.Add(1)
			// Only sub-signer 2 should need funding (sub-signer 1 was skipped)
			assert.Len(t, msgs, 1)
			return "tx-hash", nil
		},
	}

	minBalance := sdk.NewCoin("umfx", math.NewInt(10_000_000))
	topUp := sdk.NewCoin("umfx", math.NewInt(50_000_000))

	err := EnsureFunding(t.Context(), bankQ, broadcaster, pool, minBalance, topUp)
	require.NoError(t, err)
	assert.Equal(t, int32(1), broadcastCount.Load(), "should fund only the sub-signer whose balance was queryable")
}

// ---------------------------------------------------------------------------
// Task 11: Grant/funding sim-coverage assertion (AC#9 / §8.16)
// ---------------------------------------------------------------------------

func TestEnsureGrants_batchCarriesSimulatedGas(t *testing.T) {
	// EnsureGrants no-ops on a zero-sub-signer pool (signer_setup.go:47), so use a
	// pool WITH a sub-signer; then it actually broadcasts a MsgGrant batch whose
	// declared gas we capture. Assert it == 216000 (floor(1.2*180000)), not static.
	pool := newTestSignerPool(t, 1) // 1 sub-signer so EnsureGrants doesn't early-return
	primary := pool.primary
	primary.gasAdjustment, _ = math.LegacyNewDecFromStr("1.2") // 180000 sim → 216000 declared
	addr, err := sdk.AccAddressFromBech32(primary.Address())
	if err != nil {
		t.Fatalf("addr: %v", err)
	}
	acct := newTestAccountAny(t, addr, 1, 1)
	var declaredGas uint64
	c := newMockClient(func(c *Client) {
		c.signerPool = pool
		c.authQuery = &mockAuthQuery{AccountFn: func(context.Context, *authtypes.QueryAccountRequest, ...grpc.CallOption) (*authtypes.QueryAccountResponse, error) {
			return &authtypes.QueryAccountResponse{Account: acct}, nil
		}}
	})
	c.txService = &mockTxService{SimulateFn: okSimulate(180000), BroadcastTxFn: captureGas(t, &declaredGas, c, primary), GetTxFn: okGetTx()}
	// mockAuthzQuerier reporting no existing grants → EnsureGrants broadcasts a MsgGrant batch.
	authzQ := &mockAuthzQuerier{grantsFn: func(context.Context, *authz.QueryGrantsRequest, ...grpc.CallOption) (*authz.QueryGrantsResponse, error) {
		return &authz.QueryGrantsResponse{}, nil // empty → all grants missing
	}}
	if err := EnsureGrants(context.Background(), authzQ, c, pool); err != nil {
		t.Fatalf("EnsureGrants: %v", err)
	}
	if declaredGas != 216000 {
		t.Fatalf("grant batch declared gas = %d, want 216000 (simulated, not static gas_limit)", declaredGas)
	}
}

func TestCheckedCoinBalance_RejectsMalformedCoinsWithoutPanicking(t *testing.T) {
	tests := []struct {
		name    string
		resp    *banktypes.QueryBalanceResponse
		wantErr bool
	}{
		{name: "nil response", resp: nil, wantErr: true},
		{name: "nil balance", resp: &banktypes.QueryBalanceResponse{}, wantErr: true},
		{name: "nil math.Int amount", resp: &banktypes.QueryBalanceResponse{Balance: &sdk.Coin{Denom: "umfx"}}, wantErr: true},
		{name: "negative amount", resp: &banktypes.QueryBalanceResponse{Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(-1)}}, wantErr: true},
		{name: "wrong denom", resp: &banktypes.QueryBalanceResponse{Balance: &sdk.Coin{Denom: "uatom", Amount: math.NewInt(10)}}, wantErr: true},
		{name: "valid coin", resp: &banktypes.QueryBalanceResponse{Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(42)}}, wantErr: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			amt, err := checkedCoinBalance(tt.resp, "umfx")
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.True(t, amt.Equal(math.NewInt(42)))
		})
	}
}

func TestEnsureFunding_AmbiguousBatchRefusesDuplicateIndividualFallback(t *testing.T) {
	pool := newTestSignerPool(t, 2)
	var individualCalls atomic.Int32

	bankQ := &mockBankQuerier{
		balanceFn: func(ctx context.Context, in *banktypes.QueryBalanceRequest, opts ...grpc.CallOption) (*banktypes.QueryBalanceResponse, error) {
			if in.Address == pool.ProviderAddress() {
				return &banktypes.QueryBalanceResponse{Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(500_000_000)}}, nil
			}
			return &banktypes.QueryBalanceResponse{Balance: &sdk.Coin{Denom: "umfx", Amount: math.ZeroInt()}}, nil
		},
	}
	broadcaster := &mockTxBroadcaster{
		broadcastMultiMsgFn: func(ctx context.Context, msgs []sdk.Msg) (string, error) {
			if len(msgs) == 1 {
				individualCalls.Add(1)
				return "dup-hash", nil
			}
			return "", &TxOutcomeUnknownError{TxHash: "BATCH-HASH-123", Err: errors.New("confirmation timed out")}
		},
		broadcastTxFn: func(ctx context.Context, msg sdk.Msg) (string, error) {
			t.Fatal("EnsureFunding must not call retrying broadcastTx")
			return "", nil
		},
	}

	err := EnsureFunding(t.Context(), bankQ, broadcaster, pool, sdk.NewCoin("umfx", math.NewInt(10_000_000)), sdk.NewCoin("umfx", math.NewInt(50_000_000)))
	require.Error(t, err)
	assert.Zero(t, individualCalls.Load(), "ambiguous batch outcome must never trigger duplicate individual transfers")
	var unknownErr *TxOutcomeUnknownError
	require.ErrorAs(t, err, &unknownErr)
	assert.Equal(t, "BATCH-HASH-123", unknownErr.TxHash, "original tx hash must be preserved for reconciliation")
}

func TestEnsureFunding_UnexecutedBatchAllowsIndividualFallback(t *testing.T) {
	pool := newTestSignerPool(t, 2)
	var individualCalls atomic.Int32

	bankQ := &mockBankQuerier{
		balanceFn: func(ctx context.Context, in *banktypes.QueryBalanceRequest, opts ...grpc.CallOption) (*banktypes.QueryBalanceResponse, error) {
			if in.Address == pool.ProviderAddress() {
				return &banktypes.QueryBalanceResponse{Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(500_000_000)}}, nil
			}
			return &banktypes.QueryBalanceResponse{Balance: &sdk.Coin{Denom: "umfx", Amount: math.ZeroInt()}}, nil
		},
	}
	broadcaster := &mockTxBroadcaster{
		broadcastMultiMsgFn: func(ctx context.Context, msgs []sdk.Msg) (string, error) {
			if len(msgs) > 1 {
				return "", &txUnexecutedError{err: &ChainTxError{Code: 11, Codespace: "sdk", RawLog: "out of gas"}}
			}
			individualCalls.Add(1)
			return "indiv-hash", nil
		},
		broadcastTxFn: func(ctx context.Context, msg sdk.Msg) (string, error) {
			t.Fatal("individual funding fallback must use single-attempt broadcastMultiMsgTx, not retrying broadcastTx")
			return "", nil
		},
	}

	err := EnsureFunding(t.Context(), bankQ, broadcaster, pool, sdk.NewCoin("umfx", math.NewInt(10_000_000)), sdk.NewCoin("umfx", math.NewInt(50_000_000)))
	require.NoError(t, err)
	assert.Equal(t, int32(2), individualCalls.Load(), "definitively unexecuted batch rejection authorizes individual fallback")
}

func TestEnsureFunding_ProductionSigner_GasCapFallbackSendsIndividually(t *testing.T) {
	pool := newTestSignerPool(t, 2)
	pool.primary.gasLimit = 500_000
	pool.primary.maxGasLimit = 1_000_000
	pool.primary.gasAdjustment = math.LegacyOneDec()

	providerAccAddr, err := sdk.AccAddressFromBech32(pool.ProviderAddress())
	require.NoError(t, err)

	var seq atomic.Uint64
	var mu sync.Mutex
	var recipients []string
	var broadcastCalls atomic.Int32

	decodeSendMsgs := func(t *testing.T, txBytes []byte) []*banktypes.MsgSend {
		t.Helper()
		var raw tx.TxRaw
		require.NoError(t, raw.Unmarshal(txBytes))
		var body tx.TxBody
		require.NoError(t, body.Unmarshal(raw.BodyBytes))
		out := make([]*banktypes.MsgSend, 0, len(body.Messages))
		for _, anyMsg := range body.Messages {
			var sendMsg banktypes.MsgSend
			require.NoError(t, sendMsg.Unmarshal(anyMsg.Value))
			out = append(out, &sendMsg)
		}
		return out
	}

	txSvc := &mockTxService{
		SimulateFn: func(ctx context.Context, req *tx.SimulateRequest, opts ...grpc.CallOption) (*tx.SimulateResponse, error) {
			msgs := decodeSendMsgs(t, req.TxBytes)
			return &tx.SimulateResponse{
				GasInfo: &sdk.GasInfo{GasUsed: 600_000 * uint64(len(msgs))},
			}, nil
		},
		BroadcastTxFn: func(ctx context.Context, req *tx.BroadcastTxRequest, opts ...grpc.CallOption) (*tx.BroadcastTxResponse, error) {
			msgs := decodeSendMsgs(t, req.TxBytes)
			require.Len(t, msgs, 1, "gas-capped batch must never be broadcast; only single transfers")
			mu.Lock()
			recipients = append(recipients, msgs[0].ToAddress)
			mu.Unlock()
			n := broadcastCalls.Add(1)
			seq.Add(1)
			return &tx.BroadcastTxResponse{
				TxResponse: &sdk.TxResponse{Code: 0, TxHash: fmt.Sprintf("HASH-%d", n)},
			}, nil
		},
		GetTxFn: func(ctx context.Context, req *tx.GetTxRequest, opts ...grpc.CallOption) (*tx.GetTxResponse, error) {
			return &tx.GetTxResponse{TxResponse: &sdk.TxResponse{Code: 0, TxHash: req.Hash}}, nil
		},
	}

	client := newMockClient(func(c *Client) {
		c.signerPool = pool
		c.txService = txSvc
		c.authQuery = &mockAuthQuery{
			AccountFn: func(ctx context.Context, req *authtypes.QueryAccountRequest, opts ...grpc.CallOption) (*authtypes.QueryAccountResponse, error) {
				acc := authtypes.NewBaseAccount(providerAccAddr, nil, 1, seq.Load())
				anyAcc, packErr := codectypes.NewAnyWithValue(acc)
				require.NoError(t, packErr)
				return &authtypes.QueryAccountResponse{Account: anyAcc}, nil
			},
		}
	})

	bankQ := &mockBankQuerier{
		balanceFn: func(ctx context.Context, in *banktypes.QueryBalanceRequest, opts ...grpc.CallOption) (*banktypes.QueryBalanceResponse, error) {
			if in.Address == pool.ProviderAddress() {
				return &banktypes.QueryBalanceResponse{Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(500_000_000)}}, nil
			}
			return &banktypes.QueryBalanceResponse{Balance: &sdk.Coin{Denom: "umfx", Amount: math.ZeroInt()}}, nil
		},
	}

	err = EnsureFunding(t.Context(), bankQ, client, pool, sdk.NewCoin("umfx", math.NewInt(10_000_000)), sdk.NewCoin("umfx", math.NewInt(50_000_000)))
	require.NoError(t, err)
	assert.Equal(t, int32(2), broadcastCalls.Load(), "each sub-signer must be funded individually once")
	mu.Lock()
	defer mu.Unlock()
	assert.ElementsMatch(t, pool.SubSignerAddresses(), recipients)
}

func TestEnsureFunding_ProductionSigner_LostIndividualReplyDoesNotDoublePay(t *testing.T) {
	pool := newTestSignerPool(t, 2)
	pool.primary.gasLimit = 500_000
	pool.primary.maxGasLimit = 1_000_000
	pool.primary.gasAdjustment = math.LegacyOneDec()

	providerAccAddr, err := sdk.AccAddressFromBech32(pool.ProviderAddress())
	require.NoError(t, err)

	var seq atomic.Uint64
	var acceptedBroadcasts atomic.Int32

	txSvc := &mockTxService{
		SimulateFn: func(ctx context.Context, req *tx.SimulateRequest, opts ...grpc.CallOption) (*tx.SimulateResponse, error) {
			var raw tx.TxRaw
			require.NoError(t, raw.Unmarshal(req.TxBytes))
			var body tx.TxBody
			require.NoError(t, body.Unmarshal(raw.BodyBytes))
			return &tx.SimulateResponse{
				GasInfo: &sdk.GasInfo{GasUsed: 600_000 * uint64(len(body.Messages))},
			}, nil
		},
		BroadcastTxFn: func(ctx context.Context, req *tx.BroadcastTxRequest, opts ...grpc.CallOption) (*tx.BroadcastTxResponse, error) {
			// Simulate the node accepting and committing the transfer, then losing
			// the RPC reply before the client receives it.
			acceptedBroadcasts.Add(1)
			seq.Add(1)
			return nil, status.Error(codes.Unavailable, "connection reset after commit")
		},
	}

	client := newMockClient(func(c *Client) {
		c.signerPool = pool
		c.txService = txSvc
		c.authQuery = &mockAuthQuery{
			AccountFn: func(ctx context.Context, req *authtypes.QueryAccountRequest, opts ...grpc.CallOption) (*authtypes.QueryAccountResponse, error) {
				acc := authtypes.NewBaseAccount(providerAccAddr, nil, 1, seq.Load())
				anyAcc, packErr := codectypes.NewAnyWithValue(acc)
				require.NoError(t, packErr)
				return &authtypes.QueryAccountResponse{Account: anyAcc}, nil
			},
		}
	})

	bankQ := &mockBankQuerier{
		balanceFn: func(ctx context.Context, in *banktypes.QueryBalanceRequest, opts ...grpc.CallOption) (*banktypes.QueryBalanceResponse, error) {
			if in.Address == pool.ProviderAddress() {
				return &banktypes.QueryBalanceResponse{Balance: &sdk.Coin{Denom: "umfx", Amount: math.NewInt(500_000_000)}}, nil
			}
			return &banktypes.QueryBalanceResponse{Balance: &sdk.Coin{Denom: "umfx", Amount: math.ZeroInt()}}, nil
		},
	}

	err = EnsureFunding(t.Context(), bankQ, client, pool, sdk.NewCoin("umfx", math.NewInt(10_000_000)), sdk.NewCoin("umfx", math.NewInt(50_000_000)))
	require.Error(t, err, "lost RPC reply on an individual transfer must return an error")
	assert.Equal(t, int32(1), acceptedBroadcasts.Load(),
		"single-attempt individual send must not re-sign and double-pay after a lost RPC reply")
}

func TestSigner_EmptyAccountAnyRejectedWithoutPanicking(t *testing.T) {
	signer := newTestSigner(t)
	emptyAny := &codectypes.Any{}

	_, err := signer.BuildSimTx(nil, emptyAny, simDeclaredGas)
	require.Error(t, err, "BuildSimTx must reject empty-type-URL Any without panicking")

	_, err = signer.signTxInternal(t.Context(), nil, emptyAny, nil, nil)
	require.Error(t, err, "signTxInternal must reject empty-type-URL Any without panicking")
}
