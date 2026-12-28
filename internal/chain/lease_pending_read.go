package chain

import (
	"context"
	"crypto/sha256"
	"strconv"
	"time"

	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	"github.com/cosmos/cosmos-sdk/client/grpc/cmtservice"
	grpctypes "github.com/cosmos/cosmos-sdk/types/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
)

type pendingRead struct {
	caller, work context.Context
	conn         *grpc.ClientConn
}

type leaseBlock struct {
	height int64
	at     time.Time
	id     [sha256.Size]byte
}

func validBlockTime(t time.Time) bool {
	year := t.UTC().Year()
	return !t.IsZero() && year > 0 && year <= 9999
}

func (b leaseBlock) valid() bool {
	return b.height > 0 && validBlockTime(b.at) && b.id != [sha256.Size]byte{}
}

func observedBlock(b *cmtservice.Block, id *cmtproto.BlockID, network string) (leaseBlock, bool) {
	if b == nil || id == nil || b.Header.ChainID != network || len(id.Hash) != sha256.Size {
		return leaseBlock{}, false
	}
	block := leaseBlock{height: b.Header.Height, at: b.Header.Time.UTC(), id: [sha256.Size]byte(id.Hash)}
	if !block.valid() {
		return leaseBlock{}, false
	}
	return block, true
}

// A timeout of the shared RPC budget means the observation is unavailable.
// Only the caller's own context can end the caller's operation.
func (r pendingRead) checkContext() error {
	workErr := leaseContextError(r.work)
	if err := leaseContextError(r.caller); err != nil {
		return err
	}
	if workErr != nil {
		return ErrPendingUnavailable
	}
	return nil
}

func (r pendingRead) latest(origin LeaseCreation) (leaseBlock, error) {
	if err := r.checkContext(); err != nil {
		return leaseBlock{}, err
	}
	start := time.Now()
	response, err := cmtservice.NewServiceClient(r.conn).GetLatestBlock(r.work, &cmtservice.GetLatestBlockRequest{})
	recordQueryMetrics("pending_tip", start)
	if stopped := r.checkContext(); stopped != nil {
		return leaseBlock{}, stopped
	}
	if err != nil || response == nil || response.BlockId == nil || response.SdkBlock == nil {
		return leaseBlock{}, ErrPendingUnavailable
	}
	block, ok := observedBlock(response.SdkBlock, response.BlockId, origin.query.ChainID)
	if !ok || block.height < origin.block.height || block.at.Before(origin.block.at) ||
		(block.height == origin.block.height && block != origin.block) {
		return leaseBlock{}, ErrPendingMismatch
	}
	return block, nil
}

// Every response must attest the same height. No fallback to an
// unpinned read, including for modules that omit the response header.
func (r pendingRead) checkReply(header metadata.MD, height string, rpcErr error) error {
	if err := r.checkContext(); err != nil {
		return err
	}
	got := header.Get(grpctypes.GRPCBlockHeightHeader)
	if rpcErr != nil || len(got) != 1 || got[0] != height {
		return ErrPendingUnavailable
	}
	return nil
}

func (r pendingRead) atHeight(p *PendingPair) error {
	if err := r.checkContext(); err != nil {
		return err
	}
	height := strconv.FormatInt(p.block.height, 10)
	pinned := metadata.AppendToOutgoingContext(r.work, grpctypes.GRPCBlockHeightHeader, height)
	client := billingtypes.NewQueryClient(r.conn)
	var header metadata.MD
	start := time.Now()
	response, err := client.Params(pinned, &billingtypes.QueryParamsRequest{}, grpc.Header(&header))
	recordQueryMetrics("pending_params", start)
	if err := r.checkReply(header, height, err); err != nil {
		return err
	}
	if response == nil {
		return ErrPendingUnavailable
	}
	timeout := response.Params.PendingTimeout
	if timeout < billingtypes.MinPendingTimeout || timeout > billingtypes.MaxPendingTimeout {
		return ErrPendingMismatch
	}
	p.deadline = p.origin.block.at.Add(time.Duration(timeout) * time.Second)
	if p.budget.Cutoff.Before(p.deadline) {
		p.deadline = p.budget.Cutoff
	}
	p.source, err = r.lease(pinned, client, p.origin.query.SourceLease, height)
	if err != nil {
		return err
	}
	if !p.validLease(p.source) || !validStoppedLease(p.source, p.origin.block.at) {
		return ErrPendingMismatch
	}
	p.source = copyPendingLease(p.source)
	p.target, err = r.lease(pinned, client, p.origin.lease, height)
	if err != nil {
		return err
	}
	if !p.validLease(p.target) || !p.validTarget() {
		return ErrPendingMismatch
	}
	p.target = copyPendingLease(p.target)
	return nil
}

func (r pendingRead) lease(ctx context.Context, client billingtypes.QueryClient, uuid, height string) (billingtypes.Lease, error) {
	if err := r.checkContext(); err != nil {
		return billingtypes.Lease{}, err
	}
	var header metadata.MD
	start := time.Now()
	response, err := client.Lease(ctx, &billingtypes.QueryLeaseRequest{LeaseUuid: uuid}, grpc.Header(&header))
	recordQueryMetrics("pending_lease", start)
	if err := r.checkReply(header, height, err); err != nil {
		return billingtypes.Lease{}, err
	}
	if response == nil {
		return billingtypes.Lease{}, ErrPendingUnavailable
	}
	if response.Lease.Uuid != uuid {
		return billingtypes.Lease{}, ErrPendingMismatch
	}
	return response.Lease, nil
}
