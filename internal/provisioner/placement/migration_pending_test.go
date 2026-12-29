package placement

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	"github.com/cosmos/cosmos-sdk/client/grpc/cmtservice"
	sdk "github.com/cosmos/cosmos-sdk/types"
	grpctypes "github.com/cosmos/cosmos-sdk/types/grpc"
	"github.com/google/uuid"
	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/chain"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

type pendingNode struct {
	tip          cmtservice.GetLatestBlockResponse
	from, to     billingtypes.Lease
	beforeReply  func(context.Context) error
	repeatTarget string
	billingOnly  []string
}

func (n *pendingNode) rpc(ctx context.Context, req any) (any, error) {
	const height = grpctypes.GRPCBlockHeightHeader
	md, _ := metadata.FromIncomingContext(ctx)
	if _, ok := req.(*cmtservice.GetLatestBlockRequest); ok {
		if len(md.Get(height)) != 0 {
			return nil, status.Error(codes.InvalidArgument, "pinned latest")
		}
		return &n.tip, nil
	}
	if !slices.Equal(md.Get(height), []string{"64"}) {
		return nil, status.Error(codes.InvalidArgument, "missing height")
	}
	if err := grpc.SetHeader(ctx, metadata.Pairs(height, "64")); err != nil {
		return nil, err
	}
	switch r := req.(type) {
	case *billingtypes.QueryParamsRequest:
		return &billingtypes.QueryParamsResponse{Params: billingtypes.Params{PendingTimeout: billingtypes.MinPendingTimeout}}, nil
	case *billingtypes.QueryLeaseRequest:
		switch r.LeaseUuid {
		case n.from.Uuid:
			return &billingtypes.QueryLeaseResponse{Lease: n.from}, nil
		case n.to.Uuid:
			if n.beforeReply != nil {
				if err := n.beforeReply(ctx); err != nil {
					return nil, err
				}
			}
			return &billingtypes.QueryLeaseResponse{Lease: n.to}, nil
		}
	}
	return nil, status.Error(codes.InvalidArgument, "unexpected query")
}

type pendingReadFixture struct {
	migrationPlacementFixture
	e    *ExecutionCoordinator
	node *creationNode
	read migrationPendingRead
}

func pendingItems(items []backend.LeaseItem) []billingtypes.LeaseItem {
	out := make([]billingtypes.LeaseItem, len(items))
	for i, v := range items {
		out[i] = billingtypes.LeaseItem{SkuUuid: v.SKU, Quantity: uint64(v.Quantity), CustomDomain: v.CustomDomain,
			ServiceName: v.ServiceName, LockedPrice: sdk.NewInt64Coin("umfx", 31)}
	}
	return out
}

// Build both ordinary durable placement rows and the matching chain
// replies. Only the real chain reader can issue the creation observation.
func pendingFixture(t *testing.T, setup func(*pendingNode)) *pendingReadFixture {
	t.Helper()
	f := &pendingReadFixture{migrationPlacementFixture: newMigrationPlacement(t), node: newCreationNode(t)}
	n := f.node
	i := &f.plan.intent
	// The chain enforces UUIDv7 for SKU identities. Upgrade the database,
	// keep the web SKU and reorder both services on the target.
	n.lookup.target.Items[0].SKU = uuid.Must(uuid.NewV7()).String()
	n.lookup.target.Items[1].SKU = f.plan.original.Items()[0].SKU
	digest, err := n.lookup.target.Digest()
	require.NoError(t, err)
	i.IntentSHA256 = digest
	n.lookup.final.Source.Intent = *i
	current, err := f.migrationPlacementFixture.read()
	require.NoError(t, err)
	require.Equal(t, f.plan, current)
	f.store.releaseRestoreSource(f.held)
	c, err := f.store.BindOperationCoordinator(nil)
	require.NoError(t, err)
	now := time.Now().UTC()
	h := sha256.Sum256([]byte("latest block"))
	closed := n.created.Add(-time.Minute)
	hash, err := hex.DecodeString(n.lookup.manifestSHA256)
	require.NoError(t, err)
	n.pending = &pendingNode{
		tip: cmtservice.GetLatestBlockResponse{BlockId: &cmtproto.BlockID{Hash: h[:]},
			SdkBlock: &cmtservice.Block{Header: cmtservice.Header{Height: 64, ChainID: n.lookup.network, Time: now}}},
		from: billingtypes.Lease{Uuid: i.SourceLease, Tenant: i.Tenant, ProviderUuid: i.ProviderUUID,
			CreatedAt: closed.Add(-time.Hour), ClosedAt: &closed, State: billingtypes.LEASE_STATE_CLOSED,
			Items: pendingItems(current.original.Items())},
		to: billingtypes.Lease{Uuid: n.target, Tenant: i.Tenant, ProviderUuid: i.ProviderUUID,
			CreatedAt: n.created, LastSettledAt: n.created, State: billingtypes.LEASE_STATE_PENDING,
			Items: pendingItems(n.lookup.target.Items), MetaHash: hash},
	}
	if setup != nil {
		setup(n.pending)
	}
	control := &readerBindingControl{testProviderControlPlane: &testProviderControlPlane{provider: f.store.providerUUID}, issuer: n.client(t)}
	policy, err := NewBillingPolicy(n.pending.billingOnly)
	require.NoError(t, err)
	f.e, err = c.BindBackendRuntime(executionRuntime("backend-a", "backend-b", "backend-c"), control, policy)
	require.NoError(t, err)
	created, err := f.e.observeMigrationCreation(t.Context(), n.lookup)
	require.NoError(t, err)
	f.read = migrationPendingRead{lookup: n.lookup, creation: created, source: current,
		budget: chain.PendingBudget{Activate: time.Second, Ready: time.Second, Callback: time.Second, Acknowledge: time.Second,
			Margin: 15 * time.Second, Cutoff: now.Add(time.Minute)}}
	return f
}

func (f *pendingReadFixture) inspect(ctx context.Context) (migrationPendingTiming, error) {
	return f.e.inspectMigrationPending(ctx, f.baseline, f.read)
}

func (f *pendingReadFixture) released(t *testing.T) {
	t.Helper()
	ops := f.e.coordinator.operations
	pair, outcome := ops.TryClaimLeasePairNow(f.plan.intent.SourceLease, f.node.target)
	require.Equal(t, operation.LeasePairAcquired, outcome)
	require.True(t, ops.ReleaseLeasePair(pair))
	f.store.mu.RLock()
	defer f.store.mu.RUnlock()
	require.False(t, f.store.restoreSourceClaimedLocked(f.plan.intent.SourceLease))
}

func TestMigrationPendingInspection(t *testing.T) {
	f := pendingFixture(t, nil)
	for range 2 {
		got, err := f.inspect(t.Context())
		require.NoError(t, err)
		require.Equal(t, int64(64), got.height)
		expected := f.node.created.Add(time.Duration(billingtypes.MinPendingTimeout) * time.Second)
		if f.read.budget.Cutoff.Before(expected) {
			expected = f.read.budget.Cutoff
		}
		require.True(t, got.deadline.Equal(expected))
		f.released(t)
		f.read.budget.Cutoff = got.deadline.Add(-time.Second)
	}
	require.Equal(t, int32(2+2*7), f.node.requests.Load())
	require.Equal(t, StateAbsent, f.store.Lookup(f.node.target).State())
}

func TestMigrationPendingTargetRows(t *testing.T) {
	for _, what := range []string{"placement", "lifecycle", "pending", "nested-pending", "nested-placement", "nested-lifecycle"} {
		t.Run(what, func(t *testing.T) {
			f := pendingFixture(t, nil)
			want := ErrRestoreTargetUnavailable
			require.NoError(t, f.store.db.Update(func(tx *bolt.Tx) error {
				b := tx.Bucket(bucketName)
				switch what {
				case "lifecycle", "nested-lifecycle":
					b = tx.Bucket(lifecycleCapabilityBucketName)
				case "pending", "nested-pending":
					pending, _, err := maintenanceCommandBuckets(tx)
					if err != nil {
						return err
					}
					b = pending
					want = ErrMaintenanceCommandConflict
					if what == "nested-pending" {
						want = ErrMaintenanceJournalCorrupt
					}
				}
				k := []byte(f.node.target)
				switch what {
				case "nested-pending", "nested-placement", "nested-lifecycle":
					_, err := b.CreateBucket(k)
					return err
				}
				return b.Put(k, []byte{})
			}))
			got, err := f.inspect(t.Context())
			require.ErrorIs(t, err, want)
			require.Zero(t, got)
			require.Equal(t, int32(2), f.node.requests.Load())
			f.released(t)
		})
	}
}

func TestMigrationPendingRefusals(t *testing.T) {
	f := pendingFixture(t, nil)
	ops := f.e.coordinator.operations
	check := func(ctx context.Context, read migrationPendingRead, want error) {
		t.Helper()
		got, err := f.e.inspectMigrationPending(ctx, f.baseline, read)
		require.ErrorIs(t, err, want)
		require.Zero(t, got)
		require.Equal(t, int32(2), f.node.requests.Load())
	}
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	check(stopped, f.read, context.Canceled)
	elapsed, cancelElapsed := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer cancelElapsed()
	check(elapsed, f.read, context.DeadlineExceeded)
	foreign := pendingFixture(t, nil)
	mismatched := f.read
	mismatched.creation.owner = foreign.read.creation.owner
	check(t.Context(), mismatched, chain.ErrInvalidPendingQuery)
	mismatched = f.read
	mismatched.lookup.target.Items = slices.Clone(f.read.lookup.target.Items)
	mismatched.lookup.target.Items[0].Quantity++
	check(t.Context(), mismatched, chain.ErrInvalidPendingQuery)
	check(t.Context(), migrationPendingRead{}, chain.ErrInvalidPendingQuery)
	other := f.read
	other.lookup.final.Epoch++
	check(t.Context(), other, chain.ErrInvalidPendingQuery)
	other = f.read
	other.source.generation = lifecycleIDFromOperation(t, requireOperationID(t, "6254"))
	check(t.Context(), other, ErrRestoreSourceUnavailable)
	other = f.read
	other.source.original = BackendRequestSnapshot{}
	check(t.Context(), other, ErrRestoreSourceUnavailable)
	for lease, want := range map[string]error{
		f.plan.intent.SourceLease: ErrRestoreSourceClaimed,
		f.node.target:             ErrRestoreTargetClaimed,
	} {
		claim := ops.TryClaimLeaseNow(lease)
		require.True(t, claim.Acquired())
		check(t.Context(), f.read, want)
		require.True(t, ops.ReleaseLease(claim.Claim()))
		f.released(t)
	}
}

func TestMigrationPendingReadsBothPlans(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*pendingNode)
		want  error
	}{
		{"new-event", func(n *pendingNode) { n.repeatTarget = uuid.NewString() }, chain.ErrCreationMismatch},
		{"changed-source", func(n *pendingNode) { n.from.Items[0].Quantity++ }, ErrMigrationItems},
		{"changed-target", func(n *pendingNode) { n.to.Items[1].CustomDomain = "other.example" }, ErrMigrationItems},
		{"reordered", func(n *pendingNode) { slices.Reverse(n.to.Items) }, ErrMigrationItems},
		{"different-manifest", func(n *pendingNode) { n.to.MetaHash[0]++ }, chain.ErrPendingMismatch},
		{"old-domain", func(n *pendingNode) { n.from.Items[0].CustomDomain = "updated.example" }, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := pendingFixture(t, tc.setup)
			got, err := f.inspect(t.Context())
			if tc.want == nil {
				require.NoError(t, err)
				require.Positive(t, got.height)
			} else {
				require.ErrorIs(t, err, tc.want)
				require.Zero(t, got)
			}
			if tc.name == "new-event" {
				require.Equal(t, int32(4), f.node.requests.Load())
			}
			f.released(t)
		})
	}
}

func TestMigrationPendingRechecksWhileClaimed(t *testing.T) {
	for _, what := range []string{"source-positive", "target-positive", "placement", "lifecycle", "stale-source", "canceled", "caller-edit", "held"} {
		t.Run(what, func(t *testing.T) {
			started, resume := make(chan struct{}), make(chan struct{})
			f := pendingFixture(t, func(n *pendingNode) {
				n.beforeReply = func(ctx context.Context) error {
					close(started)
					select {
					case <-resume:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			})
			f.read.lookup.target.Items = slices.Clone(f.read.lookup.target.Items)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			type outcome struct {
				timing migrationPendingTiming
				err    error
			}
			done := make(chan outcome, 1)
			go func() { timing, err := f.inspect(ctx); done <- outcome{timing, err} }()
			select {
			case <-started:
			case v := <-done:
				t.Fatalf("returned before reading the target: %v", v.err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			from, to := f.plan.intent.SourceLease, f.node.target
			for _, lease := range []string{from, to} {
				require.Equal(t, operation.LeaseClaimBusy, f.e.coordinator.operations.TryClaimLeaseNow(lease).Outcome())
			}
			s := f.store
			require.True(t, s.mu.TryLock(), "store lock held during RPC")
			want := func() error {
				defer s.mu.Unlock()
				require.True(t, s.restoreSourceClaimedLocked(from))
				pending, ok := s.restoreClaims[from].(*restoreSourceReservation)
				require.True(t, ok)
				require.NotZero(t, pending.owner)
				switch what {
				case "source-positive", "target-positive":
					lease := to
					if what == "source-positive" {
						lease = from
					}
					s.unprojectedPositives = map[string]map[uint64]map[inventoryPositiveObservation]struct{}{lease: {7: {}}}
					return ErrUnprojectedInventoryPositive
				case "placement":
					s.cache[to] = Placement{}
					return ErrRestoreTargetUnavailable
				case "lifecycle":
					s.lifecycleCache[to] = s.lifecycleCache[from]
					return ErrRestoreTargetUnavailable
				case "stale-source":
					delete(s.restoreClaims, from)
					return ErrInvalidRestoreClaim
				case "caller-edit":
					// The earlier validation fixed this call's copy before the read.
					// Reusing caller memory for a future plan cannot retarget this one.
					f.read.lookup.target.Items[0].Quantity++
					return nil
				case "canceled":
					cancel()
					return context.Canceled
				default:
					return nil
				}
			}()
			close(resume)
			select {
			case v := <-done:
				if want != nil {
					require.ErrorIs(t, v.err, want)
					require.Zero(t, v.timing)
				} else {
					require.NoError(t, v.err)
					require.Positive(t, v.timing.height)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("read did not release both claims")
			}
			f.released(t)
		})
	}
}

// A retired generation can describe the source data without being live
// authority for a new callback or a maintenance action.
func TestMigrationPendingRetiredGeneration(t *testing.T) {
	f := pendingFixture(t, nil)
	lease := f.read.source.intent.SourceLease
	result, err := f.store.retireLifecycle(lease, f.read.source.generation)
	require.NoError(t, err)
	require.True(t, result.RetiredNow())
	got, err := f.inspect(t.Context())
	require.NoError(t, err)
	require.Positive(t, got.height)
	f.released(t)
	require.True(t, f.store.CurrentLifecycle(lease).Retired())
	require.Equal(t, StateAbsent, f.store.Lookup(f.node.target).State())
}

func TestMigrationPendingBudget(t *testing.T) {
	for _, what := range []string{"expired", "equal", "invalid"} {
		t.Run(what, func(t *testing.T) {
			f := pendingFixture(t, nil)
			b := &f.read.budget
			at := f.node.pending.tip.SdkBlock.Header.Time
			want := chain.ErrPendingWindow
			switch what {
			case "equal":
				b.Cutoff = at.Add(b.Activate + b.Ready + b.Callback + b.Acknowledge + b.Margin)
			case "expired":
				b.Cutoff = at.Add(-time.Second)
			case "invalid":
				b.Margin = 0
				want = chain.ErrInvalidPendingQuery
			}
			got, err := f.inspect(t.Context())
			require.ErrorIs(t, err, want)
			require.Zero(t, got)
			f.released(t)
		})
	}
}

func TestMigrationPendingBillingOnly(t *testing.T) {
	for _, role := range []string{"source", "target"} {
		t.Run(role, func(t *testing.T) {
			f := pendingFixture(t, func(n *pendingNode) {
				lease := n.from
				if role == "target" {
					lease = n.to
				}
				for _, item := range lease.Items {
					n.billingOnly = append(n.billingOnly, item.SkuUuid)
				}
			})
			got, err := f.inspect(t.Context())
			require.ErrorIs(t, err, ErrMigrationBillingOnly)
			require.Zero(t, got)
			f.released(t)
		})
	}
}

// Arrange cancellation only after the last pair claim has been released.
// A check before the deferred release is too early.
type cancelAfterPendingRelease struct {
	context.Context
	cancel  context.CancelFunc
	runtime operation.RuntimeController
	armed   *atomic.Bool
}

func (c cancelAfterPendingRelease) Err() error {
	if c.armed.Load() && c.runtime.PendingWorkCount() == 0 {
		c.cancel()
	}
	return c.Context.Err()
}

func TestMigrationPendingCancelAfterRelease(t *testing.T) {
	var armed atomic.Bool
	f := pendingFixture(t, func(n *pendingNode) {
		n.beforeReply = func(context.Context) error { armed.Store(true); return nil }
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	got, err := f.inspect(cancelAfterPendingRelease{Context: ctx, cancel: cancel, runtime: f.e.coordinator.RuntimeController(), armed: &armed})
	require.True(t, armed.Load())
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, got)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	f.released(t)
}
