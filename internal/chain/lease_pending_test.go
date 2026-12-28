package chain

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"math/big"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	"github.com/cosmos/cosmos-sdk/client/grpc/cmtservice"
	sdk "github.com/cosmos/cosmos-sdk/types"
	grpctypes "github.com/cosmos/cosmos-sdk/types/grpc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
)

type pendingFixture struct {
	*creationFixture
	created     LeaseCreation
	plan        PendingBudget
	first, last cmtservice.GetLatestBlockResponse
	params      billingtypes.Params
	from, to    billingtypes.Lease
	calls       int
	until       time.Time
	after       func(int)
	fail        int
	heightFault func(int, string) []string
}

// Run the generated Cosmos and billing clients through a single local
// interceptor. No node, signer or external clock service is involved.
func newPendingFixture(t *testing.T) *pendingFixture {
	t.Helper()
	f := &pendingFixture{creationFixture: newCreationFixture(t)}
	o, err := f.client.MigrationReader().LookupLeaseCreation(t.Context(), f.query)
	require.NoError(t, err)
	f.created = o
	now := time.Now().UTC()
	f.plan = PendingBudget{Activate: 5 * time.Second, Ready: 8 * time.Second, Callback: 2 * time.Second,
		Acknowledge: 4 * time.Second, Margin: 10 * time.Second, Cutoff: now.Add(2 * time.Minute)}
	f.params.PendingTimeout = billingtypes.MinPendingTimeout
	hash := sha256.Sum256([]byte("latest block"))
	f.first = cmtservice.GetLatestBlockResponse{BlockId: &cmtproto.BlockID{Hash: hash[:]},
		SdkBlock: &cmtservice.Block{Header: cmtservice.Header{Height: 64, ChainID: f.query.ChainID, Time: now}}}
	f.last = cmtservice.GetLatestBlockResponse{BlockId: &cmtproto.BlockID{Hash: append([]byte(nil), hash[:]...)},
		SdkBlock: &cmtservice.Block{Header: f.first.SdkBlock.Header}}
	items := func() []billingtypes.LeaseItem {
		return []billingtypes.LeaseItem{
			{SkuUuid: "0196b316-fbb8-7179-b8e4-f57147ce36a1", Quantity: 2, ServiceName: "web", CustomDomain: "app.example", LockedPrice: sdk.NewInt64Coin("umfx", 13)},
			{SkuUuid: "0196b316-fbb8-7179-b8e4-f57147ce36a2", Quantity: 1, ServiceName: "db", LockedPrice: sdk.NewInt64Coin("umfx", 29)},
		}
	}
	closed := o.block.at.Add(-time.Minute)
	f.from = billingtypes.Lease{Uuid: f.query.SourceLease, Tenant: f.query.Tenant, ProviderUuid: f.query.ProviderUUID,
		Items: items(), State: billingtypes.LEASE_STATE_CLOSED, CreatedAt: closed.Add(-time.Hour), ClosedAt: &closed,
		MetaHash: []byte("old lease before a retained update")}
	f.from.Items[1].SkuUuid = "0196b316-fbb8-7179-b8e4-f57147ce36a3"
	f.to = billingtypes.Lease{Uuid: o.LeaseUUID(), Tenant: f.query.Tenant, ProviderUuid: f.query.ProviderUUID,
		Items: items(), State: billingtypes.LEASE_STATE_PENDING, CreatedAt: o.block.at, LastSettledAt: o.block.at,
		MetaHash: append([]byte(nil), f.query.ManifestSHA256[:]...)}
	f.extraRead = func(ctx context.Context, method string, req, reply any, opts ...grpc.CallOption) error {
		f.calls++
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		if f.calls == 1 {
			f.until = deadline
		}
		require.Equal(t, f.until, deadline)
		md, _ := metadata.FromOutgoingContext(ctx)
		if f.calls == 1 || f.calls == 5 {
			require.Empty(t, md.Get(grpctypes.GRPCBlockHeightHeader))
			require.Equal(t, "/cosmos.base.tendermint.v1beta1.Service/GetLatestBlock", method)
			tip := f.first
			if f.calls == 5 {
				tip = f.last
			}
			*reply.(*cmtservice.GetLatestBlockResponse) = tip
		} else {
			expected := strconv.FormatInt(f.first.SdkBlock.Header.Height, 10)
			require.Equal(t, []string{expected}, md.Get(grpctypes.GRPCBlockHeightHeader))
			headers := []string{expected}
			if f.heightFault != nil {
				headers = f.heightFault(f.calls, expected)
			}
			var supplied bool
			for _, opt := range opts {
				if h, ok := opt.(grpc.HeaderCallOption); ok {
					require.False(t, supplied)
					supplied = true
					*h.HeaderAddr = metadata.MD{grpctypes.GRPCBlockHeightHeader: headers}
				}
			}
			require.True(t, supplied)
			switch f.calls {
			case 2:
				require.Equal(t, "/liftedinit.billing.v1.Query/Params", method)
				reply.(*billingtypes.QueryParamsResponse).Params = f.params
			case 3, 4:
				require.Equal(t, "/liftedinit.billing.v1.Query/Lease", method)
				wanted, lease := f.query.SourceLease, f.from
				if f.calls == 4 {
					wanted, lease = f.created.LeaseUUID(), f.to
				}
				require.Equal(t, wanted, req.(*billingtypes.QueryLeaseRequest).LeaseUuid)
				reply.(*billingtypes.QueryLeaseResponse).Lease = lease
			default:
				t.Fatalf("unexpected pending RPC %s", method)
			}
		}
		if f.after != nil {
			f.after(f.calls)
		}
		if f.fail == f.calls {
			return errors.New("private upstream details")
		}
		return nil
	}
	return f
}

func (f *pendingFixture) refuse(t *testing.T, ctx context.Context, want error, calls int) {
	t.Helper()
	got, err := f.client.MigrationReader().ObservePendingPair(ctx, f.created, f.plan)
	require.ErrorIs(t, err, want)
	require.NotContains(t, err.Error(), "private upstream")
	require.Zero(t, got)
	require.Equal(t, calls, f.calls)
}

func TestPendingPairPinnedAndDetached(t *testing.T) {
	for _, state := range []billingtypes.LeaseState{billingtypes.LEASE_STATE_CLOSED, billingtypes.LEASE_STATE_REJECTED, billingtypes.LEASE_STATE_EXPIRED} {
		t.Run(state.String(), func(t *testing.T) {
			f := newPendingFixture(t)
			f.from.State = state
			switch state {
			case billingtypes.LEASE_STATE_REJECTED:
				f.from.RejectedAt, f.from.ClosedAt = f.from.ClosedAt, nil
				f.from.RejectionReason = "rejected"
			case billingtypes.LEASE_STATE_EXPIRED:
				f.from.ExpiredAt, f.from.ClosedAt = f.from.ClosedAt, nil
			case billingtypes.LEASE_STATE_CLOSED:
				ack := f.from.CreatedAt.Add(time.Minute)
				f.from.AcknowledgedAt = &ack
				f.from.ClosureReason = "closed"
			}
			old, next := copyPendingLease(f.from), copyPendingLease(f.to)
			closedAt := f.created.block.at.Add(-time.Minute)
			wantEnd := f.created.block.at.Add(time.Minute)
			pair, err := f.client.MigrationReader().ObservePendingPair(t.Context(), f.created, f.plan)
			require.NoError(t, err)
			require.Equal(t, 5, f.calls)
			require.Equal(t, int64(64), pair.BlockHeight())
			require.Equal(t, wantEnd, pair.Deadline())

			// Neither the RPC buffers nor the first delivery can change
			// what a second comparison sees.
			mutate := func(a, b billingtypes.Lease) {
				a.Items[0].Quantity++
				b.Items[0].CustomDomain = "changed.example"
				b.Items[1].LockedPrice.Amount.BigIntMut().SetUint64(75)
				a.MetaHash[0] ^= 1
				b.MetaHash[0] ^= 1
				for _, stamp := range []*time.Time{a.ClosedAt, a.RejectedAt, a.ExpiredAt, a.AcknowledgedAt} {
					if stamp != nil {
						*stamp = time.Time{}
					}
				}
			}
			mutate(f.from, f.to)
			f.first.BlockId.Hash[0] ^= 1
			for range 2 {
				a, b, err := pair.CheckedLeases(f.client.MigrationReader(), f.created, f.plan)
				require.NoError(t, err)
				require.Equal(t, old, a)
				require.Equal(t, next, b)
				require.Equal(t, "29", b.Items[1].LockedPrice.Amount.String())
				require.Equal(t, f.query.ManifestSHA256[:], b.MetaHash)
				require.Equal(t, "app.example", b.Items[0].CustomDomain)
				require.Equal(t, uint64(2), a.Items[0].Quantity)
				for _, stamp := range []*time.Time{a.ClosedAt, a.RejectedAt, a.ExpiredAt} {
					if stamp != nil {
						require.Equal(t, closedAt, *stamp)
					}
				}
				mutate(a, b)
			}
		})
	}
}

func TestPendingPairInvalidQuery(t *testing.T) {
	t.Run("missing connection on original issuer", func(t *testing.T) {
		f := newPendingFixture(t)
		f.client.conn = nil
		require.True(t, f.created.Matches(f.client.MigrationReader(), f.query))
		f.refuse(t, t.Context(), ErrInvalidPendingQuery, 0)
	})
	f := newPendingFixture(t)
	var noClient *Client
	for _, c := range []*Client{noClient, {}, newPendingFixture(t).client} {
		got, err := c.MigrationReader().ObservePendingPair(t.Context(), f.created, f.plan)
		require.ErrorIs(t, err, ErrInvalidPendingQuery)
		require.Zero(t, got)
	}
	valid := f.plan
	for _, change := range []func(*PendingBudget){
		func(b *PendingBudget) { b.Activate = 0 },
		func(b *PendingBudget) { b.Ready = -time.Second },
		func(b *PendingBudget) { b.Callback = 0 },
		func(b *PendingBudget) { b.Acknowledge = 0 },
		func(b *PendingBudget) { b.Margin = 0 },
		func(b *PendingBudget) { b.Cutoff = time.Time{} },
		func(b *PendingBudget) { b.Ready = math.MaxInt64 },
		func(b *PendingBudget) { b.Callback = 24*time.Hour - b.Activate - b.Ready - b.Acknowledge - b.Margin },
	} {
		f.plan = valid
		change(&f.plan)
		f.refuse(t, t.Context(), ErrInvalidPendingQuery, 0)
	}
	f.plan = valid
	f.refuse(t, metadata.AppendToOutgoingContext(t.Context(), grpctypes.GRPCBlockHeightHeader, "64"), ErrInvalidPendingQuery, 0)
	type nilCaller struct{ context.Context }
	f.refuse(t, (*nilCaller)(nil), ErrInvalidPendingQuery, 0)
	origin := f.created
	for _, change := range []func(*LeaseCreation){
		func(o *LeaseCreation) { o.block.at = time.Time{} },
		func(o *LeaseCreation) { clear(o.block.id[:]) },
		func(o *LeaseCreation) { o.lease = o.query.SourceLease },
		func(o *LeaseCreation) { o.lease = "not-a-uuid" },
		func(o *LeaseCreation) { o.query.ItemCount = 0 },
	} {
		f.created = origin
		change(&f.created)
		f.refuse(t, t.Context(), ErrInvalidPendingQuery, 0)
	}
	f.created = LeaseCreation{}
	f.refuse(t, t.Context(), ErrInvalidPendingQuery, 0)
}

func TestPendingPairCancellationAndRPCFailures(t *testing.T) {
	for at := 1; at <= 5; at++ {
		t.Run(strconv.Itoa(at), func(t *testing.T) {
			f := newPendingFixture(t)
			f.fail = at
			f.refuse(t, t.Context(), ErrPendingUnavailable, at)
			for _, fail := range []int{0, at} {
				f = newPendingFixture(t)
				ctx, stop := context.WithCancel(t.Context())
				f.after = func(i int) {
					if at == i {
						stop()
					}
				}
				f.fail = fail
				f.refuse(t, creationCaller{ctx}, context.Canceled, at)
				stop()
			}
		})
	}
	f := newPendingFixture(t)
	ctx, stop := context.WithCancel(t.Context())
	stop()
	f.refuse(t, ctx, context.Canceled, 0)
	expired, release := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer release()
	f.refuse(t, expired, context.DeadlineExceeded, 0)
}

func TestPendingPairRequiresOneExactHeight(t *testing.T) {
	for at := 2; at <= 4; at++ {
		for _, bad := range [][]string{nil, {"0"}, {"063"}, {"064"}, {"63"}, {"65"}, {"64", "64"}, {"64", "65"}} {
			t.Run(strconv.Itoa(at)+"/"+strings.Join(bad, "-"), func(t *testing.T) {
				f := newPendingFixture(t)
				f.heightFault = func(i int, pin string) []string {
					if i == at {
						return bad
					}
					return []string{pin}
				}
				f.refuse(t, t.Context(), ErrPendingUnavailable, at)
			})
		}
	}
}

func TestPendingPairTipContinuity(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(*pendingFixture)
		calls  int
		want   error
	}{
		"reused-creation-block": {func(f *pendingFixture) {
			f.first.BlockId, f.last.BlockId = f.id, f.id
		}, 1, ErrPendingMismatch},
		"reused-at-confirm": {func(f *pendingFixture) { f.last.BlockId = f.id }, 5, ErrPendingUnavailable},
		"no-tip":            {func(f *pendingFixture) { f.first.SdkBlock = nil }, 1, ErrPendingUnavailable},
		"no-hash":           {func(f *pendingFixture) { f.first.BlockId = nil }, 1, ErrPendingUnavailable},
		"short-hash":        {func(f *pendingFixture) { f.first.BlockId.Hash = f.first.BlockId.Hash[:31] }, 1, ErrPendingMismatch},
		"zero-hash":         {func(f *pendingFixture) { clear(f.first.BlockId.Hash) }, 1, ErrPendingMismatch},
		"other-chain":       {func(f *pendingFixture) { f.first.SdkBlock.Header.ChainID += "x" }, 1, ErrPendingMismatch},
		"old-height":        {func(f *pendingFixture) { f.first.SdkBlock.Header.Height = f.created.BlockHeight() - 1 }, 1, ErrPendingMismatch},
		"fork-at-creation":  {func(f *pendingFixture) { f.first.SdkBlock.Header = f.block.Header }, 1, ErrPendingMismatch},
		"wrong-time-at-creation": {func(f *pendingFixture) {
			f.first.SdkBlock.Header = f.block.Header
			f.first.SdkBlock.Header.Time = f.block.Header.Time.Add(time.Nanosecond)
			f.first.BlockId = f.id
		}, 1, ErrPendingMismatch},
		"absent-time":  {func(f *pendingFixture) { f.first.SdkBlock.Header.Time = time.Time{} }, 1, ErrPendingMismatch},
		"before-birth": {func(f *pendingFixture) { f.first.SdkBlock.Header.Time = f.block.Header.Time.Add(-time.Nanosecond) }, 1, ErrPendingMismatch},
		"stale": {func(f *pendingFixture) {
			f.plan.Margin = time.Second
			f.first.SdkBlock.Header.Time = f.block.Header.Time
		}, 1, ErrPendingUnavailable},
		"future":  {func(f *pendingFixture) { f.first.SdkBlock.Header.Time = f.first.SdkBlock.Header.Time.Add(time.Hour) }, 1, ErrPendingUnavailable},
		"advance": {func(f *pendingFixture) { f.last.SdkBlock.Header.Height++ }, 5, ErrPendingUnavailable},
		"replace": {func(f *pendingFixture) { f.last.BlockId.Hash[0] ^= 1 }, 5, ErrPendingUnavailable},
		"clock-changed": {func(f *pendingFixture) {
			f.last.SdkBlock.Header.Time = f.last.SdkBlock.Header.Time.Add(time.Nanosecond)
		}, 5, ErrPendingUnavailable},
		"changed-chain": {func(f *pendingFixture) { f.last.SdkBlock.Header.ChainID += "x" }, 5, ErrPendingUnavailable},
		"missing-last":  {func(f *pendingFixture) { f.last.SdkBlock = nil }, 5, ErrPendingUnavailable},
		"zero-timeout":  {func(f *pendingFixture) { f.params.PendingTimeout = 0 }, 2, ErrPendingMismatch},
		"short-timeout": {func(f *pendingFixture) { f.params.PendingTimeout = billingtypes.MinPendingTimeout - 1 }, 2, ErrPendingMismatch},
		"over-timeout":  {func(f *pendingFixture) { f.params.PendingTimeout = billingtypes.MaxPendingTimeout + 1 }, 2, ErrPendingMismatch},
		"overflow":      {func(f *pendingFixture) { f.params.PendingTimeout = math.MaxUint64 }, 2, ErrPendingMismatch},
	} {
		t.Run(name, func(t *testing.T) {
			f := newPendingFixture(t)
			tc.mutate(f)
			f.refuse(t, t.Context(), tc.want, tc.calls)
		})
	}
	synctest.Test(t, func(t *testing.T) {
		f := newPendingFixture(t)
		f.first.SdkBlock, f.first.BlockId = f.block, f.id
		f.last = f.first
		pair, err := f.client.MigrationReader().ObservePendingPair(t.Context(), f.created, f.plan)
		require.NoError(t, err)
		require.Equal(t, f.created.BlockHeight(), pair.BlockHeight())
	})
}

func TestPendingPairLeaseContradictions(t *testing.T) {
	t.Run("source-end-after-target", func(t *testing.T) {
		f := newPendingFixture(t)
		*f.from.ClosedAt = f.created.block.at.Add(time.Nanosecond)
		f.refuse(t, t.Context(), ErrPendingMismatch, 3)
	})
	for name, mutate := range map[string]func(*billingtypes.Lease){
		"identity":          func(l *billingtypes.Lease) { l.Uuid = createdTarget + "x" },
		"tenant":            func(l *billingtypes.Lease) { l.Tenant += "x" },
		"provider":          func(l *billingtypes.Lease) { l.ProviderUuid += "x" },
		"unknown-state":     func(l *billingtypes.Lease) { l.State = billingtypes.LeaseState(1000) },
		"active":            func(l *billingtypes.Lease) { l.State = billingtypes.LEASE_STATE_ACTIVE },
		"missing-created":   func(l *billingtypes.Lease) { l.CreatedAt = time.Time{} },
		"future-created":    func(l *billingtypes.Lease) { l.CreatedAt = time.Now().Add(time.Hour) },
		"no-items":          func(l *billingtypes.Lease) { l.Items = nil },
		"invalid-sku":       func(l *billingtypes.Lease) { l.Items[1].SkuUuid = "other" },
		"duplicate-service": func(l *billingtypes.Lease) { l.Items[1].ServiceName = l.Items[0].ServiceName },
		"zero-quantity":     func(l *billingtypes.Lease) { l.Items[1].Quantity = 0 },
		"huge-quantity":     func(l *billingtypes.Lease) { l.Items[1].Quantity = math.MaxUint64 },
		"bad-price":         func(l *billingtypes.Lease) { l.Items[1].LockedPrice = sdk.Coin{} },
		"huge-price":        func(l *billingtypes.Lease) { l.Items[1].LockedPrice.Amount.BigIntMut().Lsh(big.NewInt(1), 300) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newPendingFixture(t)
			mutate(&f.from)
			f.refuse(t, t.Context(), ErrPendingMismatch, 3)
			f = newPendingFixture(t)
			mutate(&f.to)
			f.refuse(t, t.Context(), ErrPendingMismatch, 4)
		})
	}
	for name, mutate := range map[string]func(*billingtypes.Lease){
		"closed-with-rejection": func(l *billingtypes.Lease) { l.RejectionReason = "wrong" },
		"rejected-with-closure": func(l *billingtypes.Lease) {
			l.State, l.RejectedAt, l.ClosedAt = billingtypes.LEASE_STATE_REJECTED, l.ClosedAt, nil
			l.ClosureReason = "wrong"
		},
		"expired-with-rejection": func(l *billingtypes.Lease) {
			l.State, l.ExpiredAt, l.ClosedAt = billingtypes.LEASE_STATE_EXPIRED, l.ClosedAt, nil
			l.RejectionReason = "wrong"
		},
		"expired-with-closure": func(l *billingtypes.Lease) {
			l.State, l.ExpiredAt, l.ClosedAt = billingtypes.LEASE_STATE_EXPIRED, l.ClosedAt, nil
			l.ClosureReason = "wrong"
		},
		"unconfirmed":         func(l *billingtypes.Lease) { l.ClosedAt = nil },
		"unsettled":           func(l *billingtypes.Lease) { l.State = billingtypes.LEASE_STATE_PENDING },
		"contradictory":       func(l *billingtypes.Lease) { l.RejectedAt = l.ClosedAt },
		"end-before-creation": func(l *billingtypes.Lease) { *l.ClosedAt = l.CreatedAt.Add(-time.Second) },
		"rejected-after-ack": func(l *billingtypes.Lease) {
			l.State, l.RejectedAt, l.ClosedAt = billingtypes.LEASE_STATE_REJECTED, l.ClosedAt, nil
			l.AcknowledgedAt = &l.CreatedAt
		},
		"expired-after-ack": func(l *billingtypes.Lease) {
			l.State, l.ExpiredAt, l.ClosedAt = billingtypes.LEASE_STATE_EXPIRED, l.ClosedAt, nil
			l.AcknowledgedAt = &l.CreatedAt
		},
		"ack-after-end": func(l *billingtypes.Lease) { stamp := l.ClosedAt.Add(time.Nanosecond); l.AcknowledgedAt = &stamp },
	} {
		t.Run("source-"+name, func(t *testing.T) {
			f := newPendingFixture(t)
			mutate(&f.from)
			f.refuse(t, t.Context(), ErrPendingMismatch, 3)
		})
	}
	for name, mutate := range map[string]func(*billingtypes.Lease){
		"created": func(l *billingtypes.Lease) {
			l.CreatedAt = l.CreatedAt.Add(time.Nanosecond)
			l.LastSettledAt = l.CreatedAt
		},
		"settled":        func(l *billingtypes.Lease) { l.LastSettledAt = l.LastSettledAt.Add(time.Nanosecond) },
		"missing-digest": func(l *billingtypes.Lease) { l.MetaHash = nil },
		"wrong-digest":   func(l *billingtypes.Lease) { l.MetaHash[0] ^= 1 },
		"count":          func(l *billingtypes.Lease) { l.Items = l.Items[:1] },
		"acknowledged":   func(l *billingtypes.Lease) { l.AcknowledgedAt = &l.CreatedAt },
		"expired":        func(l *billingtypes.Lease) { l.ExpiredAt = &l.CreatedAt },
		"rejected":       func(l *billingtypes.Lease) { l.RejectedAt = &l.CreatedAt },
		"closed":         func(l *billingtypes.Lease) { l.ClosedAt = &l.CreatedAt },
		"rejection":      func(l *billingtypes.Lease) { l.RejectionReason = "rejected" },
		"closure":        func(l *billingtypes.Lease) { l.ClosureReason = "closed" },
	} {
		t.Run("target-"+name, func(t *testing.T) {
			f := newPendingFixture(t)
			mutate(&f.to)
			f.refuse(t, t.Context(), ErrPendingMismatch, 4)
		})
	}
}

func TestPendingPairWindowAndReuse(t *testing.T) {
	f := newPendingFixture(t)
	f.plan.Cutoff = f.first.SdkBlock.Header.Time.Add(40 * time.Second)
	pair, err := f.client.MigrationReader().ObservePendingPair(t.Context(), f.created, f.plan)
	require.NoError(t, err)
	require.Equal(t, f.plan.Cutoff, pair.Deadline())
	for _, change := range []func(*PendingPair){
		func(p *PendingPair) { *p = PendingPair{} },
		func(p *PendingPair) { p.origin.reader = newPendingFixture(t).client.MigrationReader() },
		func(p *PendingPair) { p.origin.query.TxSHA256[0] ^= 1 },
		func(p *PendingPair) { p.origin.block.id[0] ^= 1 },
		func(p *PendingPair) { p.budget.Cutoff = p.budget.Cutoff.Add(time.Nanosecond) },
		func(p *PendingPair) { p.budget.Activate++; p.budget.Callback-- },
	} {
		altered := pair
		change(&altered)
		a, b, err := altered.CheckedLeases(f.client.MigrationReader(), f.created, f.plan)
		require.ErrorIs(t, err, ErrInvalidPendingQuery)
		require.Zero(t, a)
		require.Zero(t, b)
	}
	old := pair
	old.started = time.Now().Add(-2 * old.budget.Margin)
	a, b, err := old.CheckedLeases(f.client.MigrationReader(), f.created, f.plan)
	require.ErrorIs(t, err, ErrPendingUnavailable)
	require.Zero(t, a)
	require.Zero(t, b)

	// Exact equality must withhold the observation even before expiry.
	for _, skew := range []time.Duration{-time.Second, 0, time.Second} {
		at := time.Unix(100, 0)
		p := pair
		p.started = at
		p.block.at = at.Add(skew)
		p.deadline = at.Add(max(skew, 0) + p.needed + 3*time.Second)
		require.NoError(t, p.checkWindow(at.Add(3*time.Second-time.Nanosecond)))
		require.ErrorIs(t, p.checkWindow(at.Add(3*time.Second)), ErrPendingWindow)
		require.ErrorIs(t, p.checkWindow(at.Add(-time.Second)), ErrPendingUnavailable)
	}
	f = newPendingFixture(t)
	f.plan.Activate = time.Minute
	f.refuse(t, t.Context(), ErrPendingWindow, 5)
	f = newPendingFixture(t)
	f.plan.Cutoff = f.first.SdkBlock.Header.Time.Add(-time.Second)
	f.refuse(t, t.Context(), ErrPendingWindow, 5)
}

func TestPendingPairCannotMixHeightsOnRetry(t *testing.T) {
	f := newPendingFixture(t)
	f.last.SdkBlock.Header.Height++
	f.refuse(t, t.Context(), ErrPendingUnavailable, 5)
	f.first.SdkBlock.Header.Height++
	f.params.PendingTimeout = billingtypes.MaxPendingTimeout
	f.calls = 0
	p, err := f.client.MigrationReader().ObservePendingPair(t.Context(), f.created, f.plan)
	require.NoError(t, err)
	require.Equal(t, 5, f.calls)
	require.Equal(t, int64(65), p.BlockHeight())
	require.Equal(t, f.plan.Cutoff, p.Deadline())
}

// The SDK response contains slices, pointers and the price's big integer.
// The next RPC must not be able to rewrite a previous response.
func TestPendingPairFreezesEachReply(t *testing.T) {
	f := newPendingFixture(t)
	f.after = func(step int) {
		switch step {
		case 4:
			*f.from.ClosedAt = time.Time{}
			f.from.Items[0].Quantity = 0
		case 5:
			f.to.Items[1].LockedPrice.Amount.BigIntMut().SetUint64(100)
			clear(f.to.MetaHash)
		}
	}
	got, err := f.client.MigrationReader().ObservePendingPair(t.Context(), f.created, f.plan)
	require.NoError(t, err)
	src, dst, err := got.CheckedLeases(f.client.MigrationReader(), f.created, f.plan)
	require.NoError(t, err)
	require.False(t, src.ClosedAt.IsZero())
	require.Equal(t, uint64(2), src.Items[0].Quantity)
	require.Equal(t, "29", dst.Items[1].LockedPrice.Amount.String())
	require.Equal(t, f.query.ManifestSHA256[:], dst.MetaHash)
}

func TestPendingPairTimeoutSource(t *testing.T) {
	live := t.Context()
	late := elapsedLeaseRead{live}
	stopped, stop := context.WithCancel(live)
	stop()
	for _, tc := range []struct {
		caller, work context.Context
		want         error
	}{
		{live, late, ErrPendingUnavailable},
		{live, stopped, ErrPendingUnavailable},
		{late, live, context.DeadlineExceeded},
		{stopped, late, context.Canceled},
		{late, stopped, context.DeadlineExceeded},
	} {
		read := pendingRead{caller: tc.caller, work: tc.work}
		require.ErrorIs(t, read.checkContext(), tc.want)
	}
}

func TestPendingPairIndependentClocks(t *testing.T) {
	start := time.Unix(100, 0).UTC()
	const margin = 5 * time.Second
	p := PendingPair{
		started: start, block: leaseBlock{at: start},
		budget: PendingBudget{Margin: margin}, needed: 10 * time.Second,
	}
	p.deadline = start.Add(p.needed + 2*time.Second)
	// A backwards wall step cannot refund time. A forward step within the
	// skew allowance still consumes the strict deadline.
	require.NoError(t, p.checkBudget(start.Add(-time.Second), 2*time.Second-time.Nanosecond))
	require.ErrorIs(t, p.checkBudget(start.Add(-time.Second), 2*time.Second), ErrPendingWindow)
	require.ErrorIs(t, p.checkBudget(start.Add(2*time.Second), time.Second), ErrPendingWindow)
	require.ErrorIs(t, p.checkBudget(start, margin+time.Nanosecond), ErrPendingUnavailable)
	p.deadline = start.Add(time.Minute)
	for _, direction := range []time.Duration{-1, 1} {
		p.block.at = start.Add(direction * margin)
		require.NoError(t, p.checkBudget(start, margin))
		require.ErrorIs(t, p.checkBudget(start.Add(-direction*time.Nanosecond), time.Second), ErrPendingUnavailable)
	}
}
