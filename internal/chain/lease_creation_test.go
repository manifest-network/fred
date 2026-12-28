package chain

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	"github.com/cosmos/cosmos-sdk/client/grpc/cmtservice"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/tx"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
)

const createdTarget = "43bc5290-368f-43f3-a2ac-3cdfbec8eecb"

type creationFixture struct {
	query                   LeaseCreationQuery
	client                  *Client
	result                  *sdk.TxResponse
	block                   *cmtservice.Block
	lookups, reads          int
	resultErr, blockErr     error
	afterResult, afterBlock func()
	id                      *cmtproto.BlockID
	extraRead               func(context.Context, string, any, any, ...grpc.CallOption) error
}

// Exercise the actual generated clients. The unary interceptor satisfies
// every RPC locally. Only the pair tests accept additional read methods.
func newCreationFixture(t *testing.T) *creationFixture {
	t.Helper()
	raw := []byte{0x0a, 0x00, 0x12, 0x00, 0x1a, 0x02, 0x91, 0xfa}
	q := LeaseCreationQuery{
		ChainID: "fred-test-1", TxSHA256: sha256.Sum256(raw),
		SourceLease:  "39e1ab85-1c18-492b-a89a-59878305a3e5",
		ProviderUUID: "e4f33a71-e92f-4717-a4f6-18c607d64985", Tenant: "tenant",
		ManifestSHA256: sha256.Sum256([]byte("retained manifest")), ItemCount: 2,
	}
	f := &creationFixture{query: q}
	f.result = &sdk.TxResponse{Height: 51, TxHash: hex.EncodeToString(q.TxSHA256[:]), Events: []abci.Event{
		{Type: "message"},
		{Type: billingtypes.EventTypeLeaseCreated, Attributes: []abci.EventAttribute{
			{Key: billingtypes.AttributeKeyLeaseUUID, Value: createdTarget},
			{Key: billingtypes.AttributeKeyProviderUUID, Value: q.ProviderUUID},
			{Key: billingtypes.AttributeKeyTenant, Value: q.Tenant},
			{Key: billingtypes.AttributeKeyItemCount, Value: "2"},
			{Key: billingtypes.AttributeKeyMetaHash, Value: hex.EncodeToString(q.ManifestSHA256[:])},
			{Key: billingtypes.AttributeKeyCreatedBy, Value: "delegate"},
		}},
	}}
	hash := sha256.Sum256([]byte("creation block"))
	f.id = &cmtproto.BlockID{Hash: hash[:]}
	f.block = &cmtservice.Block{Header: cmtservice.Header{Height: f.result.Height, ChainID: q.ChainID, Time: time.Now().Add(-8 * time.Second).UTC()}}
	f.block.Data.Txs = [][]byte{[]byte("another"), raw, []byte("last")}
	var deadline time.Time
	intercept := func(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		by, ok := ctx.Deadline()
		require.True(t, ok)
		require.LessOrEqual(t, time.Until(by), 5*time.Second)
		switch method {
		case "/cosmos.tx.v1beta1.Service/GetTx":
			f.lookups++
			deadline = by
			require.Equal(t, strings.ToUpper(hex.EncodeToString(f.query.TxSHA256[:])), req.(*tx.GetTxRequest).Hash)
			reply.(*tx.GetTxResponse).TxResponse = f.result
			if f.afterResult != nil {
				f.afterResult()
			}
			return f.resultErr
		case "/cosmos.base.tendermint.v1beta1.Service/GetBlockByHeight":
			f.reads++
			require.Equal(t, deadline, by)
			require.Equal(t, f.result.Height, req.(*cmtservice.GetBlockByHeightRequest).Height)
			reply.(*cmtservice.GetBlockByHeightResponse).SdkBlock = f.block
			reply.(*cmtservice.GetBlockByHeightResponse).BlockId = f.id
			if f.afterBlock != nil {
				f.afterBlock()
			}
			return f.blockErr
		default:
			if f.extraRead != nil {
				return f.extraRead(ctx, method, req, reply, opts...)
			}
			t.Fatalf("unexpected RPC %s", method)
			return nil
		}
	}
	conn, err := grpc.NewClient("passthrough:///local-only", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(intercept))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	f.client = &Client{conn: conn, txService: tx.NewServiceClient(conn), signerPool: &SignerPool{primary: &Signer{chainID: q.ChainID}}}
	return f
}

// The event supplies a fresh UUID and the result supplies the height.
// Neither is a hint from the caller. Keep the observation detached from
// subsequent changes to the protobuf result and the returned block.
func TestLeaseCreationSecondTarget(t *testing.T) {
	f := newCreationFixture(t)
	const different = "c9970175-97a9-4993-a976-70b98480ac59"
	f.result.Height = 942
	f.block.Header.Height = 942
	f.result.Events[1].Attributes[0].Value = different
	got, err := f.client.MigrationReader().LookupLeaseCreation(t.Context(), f.query)
	require.NoError(t, err)
	f.result.Events[1].Attributes[0].Value = createdTarget
	f.result.Height = 0
	f.block.Header.Height = 0
	f.block.Data.Txs[1][0] ^= 1
	require.True(t, got.Matches(f.client.MigrationReader(), f.query))
	require.Equal(t, different, got.LeaseUUID())
	require.Equal(t, int64(942), got.BlockHeight())
}

func TestLeaseCreationRead(t *testing.T) {
	require.False(t, LeaseCreation{}.Matches(MigrationReader{}, LeaseCreationQuery{}))
	f := newCreationFixture(t)
	q := f.query
	for i := range 2 {
		if i == 1 {
			f.result.TxHash = strings.ToUpper(f.result.TxHash)
		}
		got, err := f.client.MigrationReader().LookupLeaseCreation(t.Context(), q)
		require.NoError(t, err)
		require.Equal(t, createdTarget, got.LeaseUUID())
		require.Equal(t, int64(51), got.BlockHeight())
		require.True(t, got.Matches(f.client.MigrationReader(), q))
		require.False(t, got.Matches((&Client{}).MigrationReader(), q))
		require.False(t, got.Matches(MigrationReader{}, q))
		require.False(t, LeaseCreation{}.Matches(f.client.MigrationReader(), q))
		for _, mutate := range []func(*LeaseCreationQuery){
			func(q *LeaseCreationQuery) { q.ChainID += "2" },
			func(q *LeaseCreationQuery) { q.Tenant += "2" },
			func(q *LeaseCreationQuery) { q.SourceLease = createdTarget },
			func(q *LeaseCreationQuery) { q.ProviderUUID = createdTarget },
			func(q *LeaseCreationQuery) { q.ManifestSHA256[4] ^= 1 },
			func(q *LeaseCreationQuery) { q.TxSHA256[2] ^= 1 },
			func(q *LeaseCreationQuery) { q.ItemCount++ },
		} {
			other := q
			mutate(&other)
			require.False(t, got.Matches(f.client.MigrationReader(), other))
		}
	}
	require.Equal(t, 2, f.lookups)
	require.Equal(t, 2, f.reads)
}

func (f *creationFixture) refuses(t *testing.T, ctx context.Context, want error, lookups, reads int) {
	t.Helper()
	got, err := f.client.MigrationReader().LookupLeaseCreation(ctx, f.query)
	require.ErrorIs(t, err, want)
	require.Equal(t, want.Error(), err.Error())
	require.Zero(t, got)
	require.Equal(t, lookups, f.lookups)
	require.Equal(t, reads, f.reads)
}

func TestLeaseCreationRejectsInvalidInput(t *testing.T) {
	f := newCreationFixture(t)
	valid := f.query
	for _, invalidate := range []func(*LeaseCreationQuery){
		func(q *LeaseCreationQuery) { q.ChainID = "" },
		func(q *LeaseCreationQuery) { q.ChainID = "\xff" },
		func(q *LeaseCreationQuery) { q.ChainID = " network" },
		func(q *LeaseCreationQuery) { q.ChainID = strings.Repeat("n", 51) },
		func(q *LeaseCreationQuery) { q.Tenant = "" },
		func(q *LeaseCreationQuery) { q.Tenant = "a " },
		func(q *LeaseCreationQuery) { q.Tenant = "\xff" },
		func(q *LeaseCreationQuery) { q.ProviderUUID = "bad" },
		func(q *LeaseCreationQuery) { q.SourceLease = strings.ToUpper(q.SourceLease) },
		func(q *LeaseCreationQuery) { q.TxSHA256 = [32]byte{} },
		func(q *LeaseCreationQuery) { q.ManifestSHA256 = [32]byte{} },
		func(q *LeaseCreationQuery) { q.ItemCount = 0 },
		func(q *LeaseCreationQuery) { q.ItemCount = billingtypes.MaxItemsPerLeaseHardLimit + 1 },
	} {
		f.query = valid
		invalidate(&f.query)
		// Match even a malformed network name so the separate issuer
		// comparison cannot hide a missing query validation check.
		f.client.signerPool.primary.chainID = f.query.ChainID
		f.refuses(t, t.Context(), ErrInvalidCreationQuery, 0, 0)
	}
	f.query = valid
	f.client.signerPool.primary.chainID = valid.ChainID
	type absent struct{ context.Context }
	f.refuses(t, (*absent)(nil), ErrInvalidCreationQuery, 0, 0)
	f.refuses(t, nil, ErrInvalidCreationQuery, 0, 0)
	for _, client := range []*Client{
		nil, {},
		{txService: f.client.txService, signerPool: f.client.signerPool},
		{conn: f.client.conn, txService: (*mockTxService)(nil), signerPool: f.client.signerPool},
	} {
		f.client = client
		f.refuses(t, t.Context(), ErrInvalidCreationQuery, 0, 0)
	}
}

func TestLeaseCreationRequiresUniqueResult(t *testing.T) {
	for name, mutate := range map[string]func(*sdk.TxResponse){
		"hash":         func(r *sdk.TxResponse) { r.TxHash = strings.Repeat("1", 64) },
		"invalid-hash": func(r *sdk.TxResponse) { r.TxHash = strings.Repeat("z", 64) },
		"empty-hash":   func(r *sdk.TxResponse) { r.TxHash = "" },
		"negative":     func(r *sdk.TxResponse) { r.Height = -1 },
		"height":       func(r *sdk.TxResponse) { r.Height = 0 },
		"failed":       func(r *sdk.TxResponse) { r.Code = 1 },
		"no-event":     func(r *sdk.TxResponse) { r.Events = r.Events[:1] },
		"other-event":  func(r *sdk.TxResponse) { r.Events[1].Type = "other" },
		"two-events":   func(r *sdk.TxResponse) { r.Events = append(r.Events, r.Events[1]) },
		"unrelated-event": func(r *sdk.TxResponse) {
			r.Events = append([]abci.Event{{Type: billingtypes.EventTypeLeaseCreated}}, r.Events...)
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newCreationFixture(t)
			mutate(f.result)
			f.refuses(t, t.Context(), ErrCreationMismatch, 1, 0)
		})
	}
	for index, replacement := range []string{"39e1ab85-1c18-492b-a89a-59878305a3e5", createdTarget, "different-tenant", "02", strings.Repeat("2", 64)} {
		for _, fault := range []string{"different", "duplicate", "empty", "missing", "other-event"} {
			t.Run(strconv.Itoa(index)+"/"+fault, func(t *testing.T) {
				f := newCreationFixture(t)
				created := &f.result.Events[1]
				attrs := created.Attributes
				switch fault {
				case "different":
					attrs[index].Value = replacement
				case "duplicate":
					created.Attributes = append(attrs, attrs[index])
				case "empty":
					attrs[index].Value = ""
				case "missing":
					attrs[index].Key = "unrelated"
				case "other-event":
					f.result.Events[0].Attributes = []abci.EventAttribute{attrs[index]}
					attrs[index].Key = "unrelated"
				}
				f.refuses(t, t.Context(), ErrCreationMismatch, 1, 0)
			})
		}
	}
	for _, bad := range []string{strings.ToUpper(createdTarget), strings.ReplaceAll(createdTarget, "-", ""), "00000000-0000-0000-0000-000000000000", "bad"} {
		f := newCreationFixture(t)
		f.result.Events[1].Attributes[0].Value = bad
		f.refuses(t, t.Context(), ErrCreationMismatch, 1, 0)
	}
}

func TestLeaseCreationRequiresExactBlock(t *testing.T) {
	for name, mutate := range map[string]func(*cmtservice.Block){
		"missing-time":  func(b *cmtservice.Block) { b.Header.Time = time.Time{} },
		"other-height":  func(b *cmtservice.Block) { b.Header.Height++ },
		"other-chain":   func(b *cmtservice.Block) { b.Header.ChainID += "2" },
		"missing":       func(b *cmtservice.Block) { b.Data.Txs = nil },
		"changed-bytes": func(b *cmtservice.Block) { b.Data.Txs[1][0] ^= 1 },
		"duplicate":     func(b *cmtservice.Block) { b.Data.Txs = append(b.Data.Txs, b.Data.Txs[1]) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newCreationFixture(t)
			mutate(f.block)
			f.refuses(t, t.Context(), ErrCreationMismatch, 1, 1)
		})
	}
	f := newCreationFixture(t)
	f.block.Data.Txs[1] = nil
	f.query.TxSHA256 = sha256.Sum256(nil)
	f.result.TxHash = hex.EncodeToString(f.query.TxSHA256[:])
	f.refuses(t, t.Context(), ErrCreationMismatch, 1, 1)
}

// Suppress automatic delivery to a derived context so the read must
// observe the original caller, including at the final RPC boundary.
type creationCaller struct{ context.Context }

func (creationCaller) Value(any) any                { return nil }
func (creationCaller) AfterFunc(func()) func() bool { return func() bool { return true } }

func TestLeaseCreationReadInterrupted(t *testing.T) {
	for _, at := range []string{"before", "after-result", "after-block", "expired"} {
		t.Run(at, func(t *testing.T) {
			f := newCreationFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			lookups, reads := 0, 0
			want := context.Canceled
			switch at {
			case "before":
				cancel()
			case "after-result":
				lookups = 1
				f.afterResult = cancel
			case "after-block":
				lookups, reads = 1, 1
				f.afterBlock = cancel
			case "expired":
				expired, stop := context.WithDeadline(t.Context(), time.Unix(1, 0))
				defer stop()
				ctx = expired
				want = context.DeadlineExceeded
			}
			f.refuses(t, creationCaller{ctx}, want, lookups, reads)
		})
	}
}

func TestLeaseCreationUnavailableIsNotAReplacement(t *testing.T) {
	for _, fault := range []string{"no-result", "error-with-result", "no-block", "error-with-block"} {
		t.Run(fault, func(t *testing.T) {
			f := newCreationFixture(t)
			unavailable := errors.New("sensitive upstream diagnostics")
			result, block := f.result, f.block
			reads := 0
			switch fault {
			case "no-result":
				f.result = nil
			case "error-with-result":
				f.resultErr = unavailable
			case "no-block":
				reads = 1
				f.block = nil
			case "error-with-block":
				reads = 1
				f.blockErr = unavailable
			}
			f.refuses(t, t.Context(), ErrCreationUnavailable, 1, reads)
			f.resultErr, f.blockErr = nil, nil
			f.result, f.block = result, block
			got, err := f.client.MigrationReader().LookupLeaseCreation(t.Context(), f.query)
			require.NoError(t, err)
			require.True(t, got.Matches(f.client.MigrationReader(), f.query))
			require.Equal(t, 2, f.lookups)
			require.Equal(t, reads+1, f.reads)
		})
	}
}

type elapsedLeaseRead struct{ context.Context }

func (elapsedLeaseRead) Deadline() (time.Time, bool) { return time.Unix(1, 0), true }

func TestLeaseCreationBlockAndCaller(t *testing.T) {
	f := newCreationFixture(t)
	f.id = nil
	f.refuses(t, t.Context(), ErrCreationUnavailable, 1, 1)
	f = newCreationFixture(t)
	clear(f.id.Hash)
	f.refuses(t, t.Context(), ErrCreationMismatch, 1, 1)
	f = newCreationFixture(t)
	hash := &f.result.Events[1].Attributes[4].Value
	*hash = strings.ToUpper(*hash)
	f.refuses(t, t.Context(), ErrCreationMismatch, 1, 0)
	late := elapsedLeaseRead{t.Context()}
	require.ErrorIs(t, checkLeaseRead(t.Context(), late, ErrCreationUnavailable), ErrCreationUnavailable)
	require.ErrorIs(t, checkLeaseRead(late, late, ErrCreationUnavailable), context.DeadlineExceeded)
	require.ErrorIs(t, checkLeaseRead(t.Context(), late, nil), context.DeadlineExceeded)
}
