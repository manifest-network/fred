package chain

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"time"

	sdkmath "cosmossdk.io/math"
	grpctypes "github.com/cosmos/cosmos-sdk/types/grpc"
	"google.golang.org/grpc/metadata"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"

	"github.com/manifest-network/fred/internal/util"
)

var (
	// ErrInvalidPendingQuery means the caller supplied no usable creation
	// observation, a different client, or an invalid budget.
	ErrInvalidPendingQuery = errors.New("invalid pending lease query")
	// ErrPendingUnavailable includes a moving or stale tip and missing
	// evidence. A retry must read the entire pair at a fresh height.
	ErrPendingUnavailable = errors.New("pending lease evidence unavailable")
	// ErrPendingMismatch means the returned data contradicts the expected pair.
	ErrPendingMismatch = errors.New("pending lease evidence does not match")
	// ErrPendingWindow means the remaining time cannot cover all five phases.
	ErrPendingWindow = errors.New("insufficient pending lease time")
)

// PendingBudget names all work still due after the transfer. Cutoff is
// the absolute upper bound recorded for this operation. The caller must
// retain the earlier deadline on retry, including across a restart.
type PendingBudget struct {
	Activate, Ready, Callback, Acknowledge, Margin time.Duration
	Cutoff                                         time.Time
}

func (b PendingBudget) total() (time.Duration, bool) {
	if !validBlockTime(b.Cutoff) {
		return 0, false
	}
	const limit = time.Duration(billingtypes.MaxPendingTimeout) * time.Second
	var sum time.Duration
	for _, d := range [...]time.Duration{b.Activate, b.Ready, b.Callback, b.Acknowledge, b.Margin} {
		if d <= 0 || d >= limit-sum {
			return 0, false
		}
		sum += d
	}
	return sum, true
}

// PendingPair records two leases and the current timeout at one height
// on the trusted node. It cannot authorize a bind, recover a placement
// claim or prove that the chain has stayed at this height.
type PendingPair struct {
	origin            LeaseCreation
	budget            PendingBudget
	block             leaseBlock
	started, deadline time.Time
	needed            time.Duration
	source, target    billingtypes.Lease
}

// BlockHeight is the common query height. A zero pair has no height.
func (p PendingPair) BlockHeight() int64 { return p.block.height }

// Deadline is the earlier of the observed chain timeout and the original
// operation cutoff. A later observation must never extend this bound.
func (p PendingPair) Deadline() time.Time { return p.deadline }

// CheckedLeases returns detached records for comparison with the sealed
// plan. Supplying the same UUID on a different client cannot renew them.
// The owner still needs fresh observations at each decision.
func (p PendingPair) CheckedLeases(r MigrationReader, origin LeaseCreation, budget PendingBudget) (billingtypes.Lease, billingtypes.Lease, error) {
	var none billingtypes.Lease
	budget.Cutoff = budget.Cutoff.UTC()
	if !origin.Matches(r, origin.query) || p.origin != origin || p.budget != budget {
		return none, none, ErrInvalidPendingQuery
	}
	source, target := copyPendingLease(p.source), copyPendingLease(p.target)
	if err := p.checkWindow(time.Now()); err != nil {
		return none, none, err
	}
	return source, target, nil
}

// A trusted but lagging node cannot extend the window. Debit elapsed
// monotonic time from the start of the first RPC, even when the tip was
// ahead of local time. A wall clock jump forward may only shorten it.
func (p PendingPair) checkWindow(now time.Time) error {
	return p.checkBudget(now.UTC(), now.Sub(p.started))
}

// Keep elapsed time independent of the wall clock used by the ledger.
func (p PendingPair) checkBudget(now time.Time, elapsed time.Duration) error {
	if elapsed < 0 || elapsed > p.budget.Margin || now.Sub(p.block.at).Abs() > p.budget.Margin {
		return ErrPendingUnavailable
	}
	later := p.block.at
	if p.started.After(later) {
		later = p.started.UTC()
	}
	at := later.Add(elapsed)
	if now.After(at) {
		at = now
	}
	if p.deadline.Sub(at) <= p.needed {
		return ErrPendingWindow
	}
	return nil
}

// ObservePendingPair reads parameters and both leases between two
// identical chain tips. All five RPCs share a single deadline. The
// observation alone says nothing about item fit, billing policy,
// placement exclusion or physical custody.
func (r MigrationReader) ObservePendingPair(ctx context.Context, origin LeaseCreation, budget PendingBudget) (PendingPair, error) {
	var none PendingPair
	c := r.client
	budget.Cutoff = budget.Cutoff.UTC()
	needed, valid := budget.total()
	if !valid || util.IsNilInterface(ctx) || !origin.Matches(r, origin.query) || c.conn == nil {
		return none, ErrInvalidPendingQuery
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	if _, set := md[grpctypes.GRPCBlockHeightHeader]; set {
		return none, ErrInvalidPendingQuery
	}
	start := time.Now()
	work, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	read := pendingRead{caller: ctx, work: work, conn: c.conn}
	tip, err := read.latest(origin)
	if err != nil {
		return none, err
	}
	if time.Since(start) > budget.Margin || tip.at.Sub(start).Abs() > budget.Margin {
		return none, ErrPendingUnavailable
	}
	pair := PendingPair{origin: origin, budget: budget, block: tip, started: start, needed: needed}
	if err := read.atHeight(&pair); err != nil {
		return none, err
	}
	last, err := read.latest(origin)
	if errors.Is(err, ErrPendingMismatch) {
		// A change in the tip cannot refute the observations at the
		// first height. Discard the entire read and try again.
		return none, ErrPendingUnavailable
	}
	if err != nil {
		return none, err
	}
	if last != tip {
		return none, ErrPendingUnavailable
	}
	if err := pair.checkWindow(time.Now()); err != nil {
		return none, err
	}
	if err := read.checkContext(); err != nil {
		return none, err
	}
	return pair, nil
}

func (p PendingPair) validLease(l billingtypes.Lease) bool {
	q := p.origin.query
	if l.Tenant != q.Tenant || l.ProviderUuid != q.ProviderUUID || !validBlockTime(l.CreatedAt) ||
		l.CreatedAt.After(p.block.at) || len(l.Items) == 0 || len(l.Items) > billingtypes.MaxItemsPerLeaseHardLimit {
		return false
	}
	items := make([]billingtypes.LeaseItemInput, len(l.Items))
	for i, item := range l.Items {
		if !item.LockedPrice.IsValid() || item.LockedPrice.Amount.BigInt().BitLen() > sdkmath.MaxBitLen || !canonicalCreationUUID(item.SkuUuid) {
			return false
		}
		items[i] = billingtypes.LeaseItemInput{
			SkuUuid: item.SkuUuid, Quantity: item.Quantity, ServiceName: item.ServiceName,
		}
	}
	return billingtypes.ValidateLeaseItems(items) == nil
}

func (p PendingPair) validTarget() bool {
	l := p.target
	q := p.origin.query
	return l.State == billingtypes.LEASE_STATE_PENDING &&
		l.CreatedAt.Equal(p.origin.block.at) && l.LastSettledAt.Equal(l.CreatedAt) &&
		l.ClosedAt == nil && l.AcknowledgedAt == nil && l.RejectedAt == nil && l.ExpiredAt == nil &&
		l.RejectionReason == "" && l.ClosureReason == "" &&
		bytes.Equal(l.MetaHash, q.ManifestSHA256[:]) && len(l.Items) == q.ItemCount
}

func validStoppedLease(l billingtypes.Lease, at time.Time) bool {
	var ended *time.Time
	switch l.State {
	case billingtypes.LEASE_STATE_CLOSED:
		if l.RejectedAt != nil || l.ExpiredAt != nil || l.RejectionReason != "" {
			return false
		}
		ended = l.ClosedAt
	case billingtypes.LEASE_STATE_REJECTED:
		if l.ClosedAt != nil || l.ExpiredAt != nil || l.AcknowledgedAt != nil || l.ClosureReason != "" {
			return false
		}
		ended = l.RejectedAt
	case billingtypes.LEASE_STATE_EXPIRED:
		if l.ClosedAt != nil || l.RejectedAt != nil || l.AcknowledgedAt != nil ||
			l.ClosureReason != "" || l.RejectionReason != "" {
			return false
		}
		ended = l.ExpiredAt
	default:
		return false
	}
	return ended != nil && validBlockTime(*ended) && !ended.Before(l.CreatedAt) && !ended.After(at) &&
		(l.AcknowledgedAt == nil || (!l.AcknowledgedAt.Before(l.CreatedAt) && !l.AcknowledgedAt.After(*ended)))
}

// All response-owned storage, including the price's arbitrary-precision
// integer, must be detached on both entry and delivery.
func copyPendingLease(l billingtypes.Lease) billingtypes.Lease {
	l.MetaHash = bytes.Clone(l.MetaHash)
	l.Items = slices.Clone(l.Items)
	for i := range l.Items {
		amount := &l.Items[i].LockedPrice.Amount
		*amount = sdkmath.NewIntFromBigInt(amount.BigInt())
	}
	clone := func(stamp *time.Time) *time.Time {
		if stamp == nil {
			return nil
		}
		value := *stamp
		return &value
	}
	l.ClosedAt = clone(l.ClosedAt)
	l.AcknowledgedAt = clone(l.AcknowledgedAt)
	l.RejectedAt = clone(l.RejectedAt)
	l.ExpiredAt = clone(l.ExpiredAt)
	return l
}
