package placement

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	"github.com/cosmos/cosmos-sdk/client/grpc/cmtservice"
	"github.com/cosmos/cosmos-sdk/codec"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	cryptocodec "github.com/cosmos/cosmos-sdk/crypto/codec"
	"github.com/cosmos/cosmos-sdk/crypto/keyring"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/tx"
	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/manifest-network/fred/internal/chain"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

// Test the actual reader through the composition boundary. No placement
// double can mint a chain observation. Only the local node supplies data.
type creationNode struct {
	lookup   migrationCreationLookup
	target   string
	raw      []byte
	created  time.Time
	requests atomic.Int32
	pending  *pendingNode
}

func newCreationNode(t *testing.T) *creationNode {
	t.Helper()
	f := itemFixture(t)
	f.plan.Source.Intent.ProviderUUID = freshTestProviderUUID
	raw := []byte("registered creation")
	hash := sha256.Sum256(raw)
	return &creationNode{
		lookup: migrationCreationLookup{
			final: migration.Transfer{Source: f.plan.Source, DestinationFence: 4,
				LayoutSHA256: strings.Repeat("5", 64), Volume: 2, Epoch: 3},
			network: "test-1", transactionSHA256: hex.EncodeToString(hash[:]),
			manifestSHA256: strings.Repeat("c", 64), target: f.plan.Target,
		},
		target: f.plan.CreatedLease, raw: raw, created: time.Now().Add(-time.Second).UTC(),
	}
}

func (n *creationNode) rpc(ctx context.Context, req any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
	request := n.requests.Add(1)
	l := n.lookup
	switch r := req.(type) {
	case *tx.GetTxRequest:
		if r.Hash != strings.ToUpper(l.transactionSHA256) {
			return nil, status.Error(codes.NotFound, "unindexed")
		}
		target := n.target
		if request > 2 && n.pending != nil && n.pending.repeatTarget != "" {
			target = n.pending.repeatTarget
		}
		event := abci.Event{Type: billingtypes.EventTypeLeaseCreated, Attributes: []abci.EventAttribute{
			{Key: billingtypes.AttributeKeyLeaseUUID, Value: target},
			{Key: billingtypes.AttributeKeyTenant, Value: l.final.Source.Intent.Tenant},
			{Key: billingtypes.AttributeKeyProviderUUID, Value: freshTestProviderUUID},
			{Key: billingtypes.AttributeKeyMetaHash, Value: l.manifestSHA256},
			{Key: billingtypes.AttributeKeyItemCount, Value: "2"},
		}}
		return &tx.GetTxResponse{TxResponse: &sdk.TxResponse{TxHash: r.Hash, Height: 51, Events: []abci.Event{event}}}, nil
	case *cmtservice.GetBlockByHeightRequest:
		if r.Height != 51 {
			return nil, status.Error(codes.NotFound, "wrong height")
		}
		b := &cmtservice.Block{Header: cmtservice.Header{Height: r.Height, ChainID: l.network, Time: n.created}}
		b.Data.Txs = [][]byte{n.raw}
		h := sha256.Sum256([]byte("creation block"))
		return &cmtservice.GetBlockByHeightResponse{SdkBlock: b, BlockId: &cmtproto.BlockID{Hash: h[:]}}, nil
	default:
		if n.pending != nil {
			return n.pending.rpc(ctx, req)
		}
		return nil, status.Error(codes.Unimplemented, "unexpected method")
	}
}

// The production reader binds a client's configured network. Use a
// throwaway test keyring. Neither this helper nor the reader signs.
func (n *creationNode) client(t *testing.T) *chain.Client {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.UnaryInterceptor(n.rpc))
	tx.RegisterServiceServer(server, &tx.UnimplementedServiceServer{})
	cmtservice.RegisterServiceServer(server, &cmtservice.UnimplementedServiceServer{})
	billingtypes.RegisterQueryServer(server, &billingtypes.UnimplementedQueryServer{})
	done := make(chan error, 1)
	go func() { done <- server.Serve(lis) }()
	t.Cleanup(func() { server.Stop(); require.NoError(t, <-done) })
	dir := t.TempDir()
	reg := codectypes.NewInterfaceRegistry()
	cryptocodec.RegisterInterfaces(reg)
	kr, err := keyring.New("manifest", "test", dir, nil, codec.NewProtoCodec(reg))
	require.NoError(t, err)
	algos, _ := kr.SupportedAlgorithms()
	_, _, err = kr.NewMnemonic("test", keyring.English, sdk.FullFundraiserPath, keyring.DefaultBIP39Passphrase, algos[0])
	require.NoError(t, err)
	pool, err := chain.NewSignerPool(chain.SignerPoolConfig{SignerConfig: chain.SignerConfig{
		KeyringBackend: "test", KeyringDir: dir, KeyName: "test", ChainID: n.lookup.network,
	}})
	require.NoError(t, err)
	client, err := chain.NewClient(chain.ClientConfig{Endpoint: lis.Addr().String()}, pool)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client
}

func boundCreationReader(t *testing.T, client *chain.Client) *ExecutionCoordinator {
	t.Helper()
	store := newTestStore(t, WithCallbackRouteFactory(testCallbackRoutes(t)))
	require.NoError(t, configureBackendTopologyForTest(store, []string{"src", "dst"}))
	c, err := newOperationCoordinator(store, operation.NewRegistryWithCountObserver(nil))
	require.NoError(t, err)
	selector := &readerBindingControl{testProviderControlPlane: &testProviderControlPlane{provider: store.providerUUID}, issuer: client}
	e, err := c.BindBackendRuntime(executionRuntime("src", "dst"), selector, NoBillingOnlySKUs())
	require.NoError(t, err)
	selector.issuer = nil
	t.Cleanup(func() { require.Equal(t, 1, selector.reads) })
	return e
}

func TestMigrationCreationObservation(t *testing.T) {
	n := newCreationNode(t)
	client := n.client(t)
	e := boundCreationReader(t, client)
	l := n.lookup
	got, err := e.observeMigrationCreation(t.Context(), l)
	require.NoError(t, err)
	require.Equal(t, n.target, got.created.LeaseUUID())
	require.Equal(t, int64(51), got.created.BlockHeight())
	require.True(t, got.matches(e, l))
	require.False(t, got.matches(nil, l))
	require.False(t, got.matches(&ExecutionCoordinator{}, l))
	require.False(t, migrationCreationObservation{}.matches(e, l))
	require.False(t, got.matches(boundCreationReader(t, client), l))
	for _, change := range []func(*migrationCreationLookup){
		func(x *migrationCreationLookup) { x.final.Epoch++ },
		func(x *migrationCreationLookup) { x.final.Volume-- },
		func(x *migrationCreationLookup) { x.final.Source.SourceFence++ },
		func(x *migrationCreationLookup) { x.final.Source.Generation++ },
		func(x *migrationCreationLookup) { x.final.Source.Intent.PlacementRevision++ },
		func(x *migrationCreationLookup) { x.final.DestinationFence++ },
		func(x *migrationCreationLookup) { x.final.LayoutSHA256 = strings.Repeat("e", 64) },
		func(x *migrationCreationLookup) { x.target.Items[0].Quantity++ },
		func(x *migrationCreationLookup) { x.network = "other" },
		func(x *migrationCreationLookup) { x.transactionSHA256 = strings.Repeat("6", 64) },
		func(x *migrationCreationLookup) { x.manifestSHA256 = strings.Repeat("7", 64) },
	} {
		other := l
		other.target.Items = slices.Clone(l.target.Items)
		change(&other)
		require.False(t, got.matches(e, other))
	}
	require.True(t, got.matches(e, l))
	require.Equal(t, int32(2), n.requests.Load())
}

func TestMigrationCreationRefusals(t *testing.T) {
	n := newCreationNode(t)
	e := boundCreationReader(t, n.client(t))
	reject := func(c *ExecutionCoordinator, ctx context.Context, l migrationCreationLookup, want error) {
		t.Helper()
		v, err := c.observeMigrationCreation(ctx, l)
		require.ErrorIs(t, err, want)
		require.Zero(t, v)
	}
	for _, change := range []func(*migrationCreationLookup){
		func(x *migrationCreationLookup) { x.network = "other" },
		func(x *migrationCreationLookup) { x.final.Epoch = 0 },
		func(x *migrationCreationLookup) { x.final.Source.Intent.ProviderUUID = n.target },
		func(x *migrationCreationLookup) { x.manifestSHA256 = strings.ToUpper(x.manifestSHA256) },
		func(x *migrationCreationLookup) { x.transactionSHA256 = strings.ToUpper(x.transactionSHA256) },
		func(x *migrationCreationLookup) { x.manifestSHA256 = strings.Repeat("0", 64) },
		func(x *migrationCreationLookup) { x.transactionSHA256 = strings.Repeat("0", 64) },
		func(x *migrationCreationLookup) { x.transactionSHA256 = x.transactionSHA256[:62] },
		func(x *migrationCreationLookup) { x.transactionSHA256 = strings.Repeat("z", 64) },
		func(x *migrationCreationLookup) { slices.Reverse(x.target.Items) },
		func(x *migrationCreationLookup) { x.target.PolicyRevision++ },
		func(x *migrationCreationLookup) {
			x.target.LayoutBytes = 0
			digest, err := x.target.Digest()
			require.NoError(t, err)
			x.final.Source.Intent.IntentSHA256 = digest
		},
	} {
		l := n.lookup
		l.target.Items = slices.Clone(l.target.Items)
		change(&l)
		reject(e, t.Context(), l, chain.ErrInvalidCreationQuery)
	}
	for _, unbound := range []*ExecutionCoordinator{nil, {}} {
		v, err := unbound.observeMigrationCreation(t.Context(), n.lookup)
		require.Error(t, err)
		require.Zero(t, v)
	}
	reject(boundCreationReader(t, nil), t.Context(), n.lookup, chain.ErrInvalidCreationQuery)
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	reject(e, stopped, n.lookup, context.Canceled)
	require.Zero(t, n.requests.Load())
	other := n.lookup
	other.transactionSHA256 = strings.Repeat("e", 64)
	reject(e, t.Context(), other, chain.ErrCreationUnavailable)
	other = n.lookup
	other.manifestSHA256 = strings.Repeat("e", 64)
	reject(e, t.Context(), other, chain.ErrCreationMismatch)
	require.Equal(t, int32(2), n.requests.Load())
}
