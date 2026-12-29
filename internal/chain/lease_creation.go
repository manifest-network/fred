package chain

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	abci "github.com/cometbft/cometbft/abci/types"
	cmttypes "github.com/cometbft/cometbft/types"
	"github.com/cosmos/cosmos-sdk/client/grpc/cmtservice"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/tx"
	"github.com/google/uuid"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"

	"github.com/manifest-network/fred/internal/util"
)

var (
	// ErrInvalidCreationQuery means the reader cannot attempt this lookup.
	ErrInvalidCreationQuery = errors.New("invalid lease creation query")
	// ErrCreationUnavailable includes missing or pruned transaction data.
	// The registered transaction might still have created a lease.
	ErrCreationUnavailable = errors.New("lease creation evidence unavailable")
	// ErrCreationMismatch means the chain response contradicts the query.
	// Neither failure authorizes a replacement transaction or releases a hold.
	ErrCreationMismatch = errors.New("lease creation evidence does not match")
)

// MigrationReader exposes only creation and pending observations. Its
// zero value cannot read. Reacquiring it from the same client preserves
// the issuer even when the caller no longer holds that client.
type MigrationReader struct {
	client *Client
}

// MigrationReader gives placement a read-only view of this exact client.
// A narrow interface over *Client would still expose its other methods
// through a type assertion.
func (c *Client) MigrationReader() MigrationReader {
	return MigrationReader{client: c}
}

// LeaseCreationQuery describes one registered transaction. It has no
// target UUID. Only the chain's creation event can supply that identity.
// Compare the count of ordered items, not the sum of their quantities.
type LeaseCreationQuery struct {
	ChainID        string
	TxSHA256       [sha256.Size]byte
	SourceLease    string
	Tenant         string
	ProviderUUID   string
	ManifestSHA256 [sha256.Size]byte
	ItemCount      int
}

// LeaseCreation is a historical observation bound to the issuing client.
// It gives no evidence of current pending state, time remaining, the
// target's exact items, placement, or authorization to activate a lease.
type LeaseCreation struct {
	reader MigrationReader
	query  LeaseCreationQuery
	block  leaseBlock
	lease  string
}

// LeaseUUID returns the observed target or the empty string on a zero value.
func (o LeaseCreation) LeaseUUID() string { return o.lease }

// BlockHeight identifies the block containing the registered bytes.
func (o LeaseCreation) BlockHeight() int64 { return o.block.height }

// The primary signer fixes the provider network for the client lifetime.
// A query or a response from a different chain cannot choose it.
func (r MigrationReader) accepts(q LeaseCreationQuery) bool {
	c := r.client
	return c != nil && c.signerPool != nil && c.signerPool.primary != nil &&
		q.ChainID == c.signerPool.primary.chainID && q.valid()
}

// Matches checks the exact observation before it can be used for another
// read. A serialized UUID and height cannot reconstruct this observation.
func (o LeaseCreation) Matches(r MigrationReader, q LeaseCreationQuery) bool {
	return o.reader == r && o.query == q && r.accepts(q) && o.block.valid() &&
		canonicalCreationUUID(o.lease) && o.lease != q.SourceLease
}

func canonicalCreationUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}

func (q LeaseCreationQuery) valid() bool {
	return q.ChainID != "" && len(q.ChainID) <= cmttypes.MaxChainIDLen &&
		utf8.ValidString(q.ChainID) && strings.TrimSpace(q.ChainID) == q.ChainID &&
		q.Tenant != "" && utf8.ValidString(q.Tenant) && strings.TrimSpace(q.Tenant) == q.Tenant &&
		canonicalCreationUUID(q.SourceLease) && canonicalCreationUUID(q.ProviderUUID) &&
		q.ItemCount > 0 && q.ItemCount <= billingtypes.MaxItemsPerLeaseHardLimit &&
		q.TxSHA256 != [sha256.Size]byte{} && q.ManifestSHA256 != [sha256.Size]byte{}
}

// LookupLeaseCreation queries the configured trusted node once for the
// result and once for its block, within one bounded read. A timeout or a
// missing index entry must be reconciled against the same signed bytes.
func (r MigrationReader) LookupLeaseCreation(ctx context.Context, q LeaseCreationQuery) (LeaseCreation, error) {
	var none LeaseCreation
	c := r.client
	if !r.accepts(q) || c.conn == nil || util.IsNilInterface(c.txService) || util.IsNilInterface(ctx) {
		return none, ErrInvalidCreationQuery
	}
	work, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := checkLeaseRead(ctx, work, ErrCreationUnavailable); err != nil {
		return none, err
	}
	start := time.Now()
	result, err := c.txService.GetTx(work, &tx.GetTxRequest{Hash: strings.ToUpper(hex.EncodeToString(q.TxSHA256[:]))})
	recordQueryMetrics("lease_creation_result", start)
	if stopped := checkLeaseRead(ctx, work, ErrCreationUnavailable); stopped != nil {
		return none, stopped
	}
	if err != nil || result == nil || result.TxResponse == nil {
		return none, ErrCreationUnavailable
	}
	response := result.TxResponse
	lease, ok := q.createdLease(response)
	if err := checkLeaseRead(ctx, work, ErrCreationUnavailable); err != nil {
		return none, err
	}
	if !ok {
		return none, ErrCreationMismatch
	}
	height := response.Height
	start = time.Now()
	block, err := cmtservice.NewServiceClient(c.conn).GetBlockByHeight(work, &cmtservice.GetBlockByHeightRequest{Height: height})
	recordQueryMetrics("lease_creation_block", start)
	if stopped := checkLeaseRead(ctx, work, ErrCreationUnavailable); stopped != nil {
		return none, stopped
	}
	if err != nil || block == nil || block.SdkBlock == nil || block.BlockId == nil {
		return none, ErrCreationUnavailable
	}
	included, ok := observedBlock(block.SdkBlock, block.BlockId, q.ChainID)
	matched := ok && q.includesTransaction(block.SdkBlock, height)
	if err := checkLeaseRead(ctx, work, ErrCreationUnavailable); err != nil {
		return none, err
	}
	if !matched {
		return none, ErrCreationMismatch
	}
	return LeaseCreation{reader: r, query: q, block: included, lease: lease}, nil
}

// Check the caller directly and last. Its deadline may already have
// elapsed even if the timer has not fired. Expiry of just the shared
// RPC budget means this observation is unavailable to a live caller.
func checkLeaseRead(caller, work context.Context, unavailable error) error {
	workErr := leaseContextError(work)
	if err := leaseContextError(caller); err != nil {
		return err
	}
	if workErr != nil && unavailable != nil {
		return unavailable
	}
	return workErr
}

func leaseContextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if by, ok := ctx.Deadline(); ok && !time.Now().Before(by) {
		return context.DeadlineExceeded
	}
	return nil
}

func (q LeaseCreationQuery) createdLease(r *sdk.TxResponse) (string, bool) {
	if r.Height <= 0 || r.Code != 0 || len(r.TxHash) != hex.EncodedLen(sha256.Size) {
		return "", false
	}
	var id [sha256.Size]byte
	if _, err := hex.Decode(id[:], []byte(r.TxHash)); err != nil || id != q.TxSHA256 {
		return "", false
	}
	var event *abci.Event
	for i := range r.Events {
		if r.Events[i].Type == billingtypes.EventTypeLeaseCreated {
			if event != nil {
				return "", false
			}
			event = &r.Events[i]
		}
	}
	if event == nil {
		return "", false
	}
	// Reject duplicates before decoding. In particular, never select
	// the first or last of two events or two spellings of an identity.
	attrs := make(map[string]string, 5)
	for _, a := range event.Attributes {
		switch a.Key {
		case billingtypes.AttributeKeyLeaseUUID, billingtypes.AttributeKeyTenant,
			billingtypes.AttributeKeyProviderUUID, billingtypes.AttributeKeyMetaHash, billingtypes.AttributeKeyItemCount:
			if _, exists := attrs[a.Key]; exists {
				return "", false
			}
			attrs[a.Key] = a.Value
		}
	}
	lease := attrs[billingtypes.AttributeKeyLeaseUUID]
	if !canonicalCreationUUID(lease) || lease == q.SourceLease ||
		attrs[billingtypes.AttributeKeyTenant] != q.Tenant ||
		attrs[billingtypes.AttributeKeyProviderUUID] != q.ProviderUUID ||
		attrs[billingtypes.AttributeKeyMetaHash] != hex.EncodeToString(q.ManifestSHA256[:]) ||
		attrs[billingtypes.AttributeKeyItemCount] != strconv.Itoa(q.ItemCount) {
		return "", false
	}
	return lease, true
}

// The decoded transaction is not the original serialization. Match the
// registered CometBFT hash against exactly one raw transaction in the
// block at the result height. The configured node supplies both reads.
func (q LeaseCreationQuery) includesTransaction(block *cmtservice.Block, height int64) bool {
	if block.Header.Height != height {
		return false
	}
	seen := false
	for _, raw := range block.Data.Txs {
		if len(raw) != 0 && sha256.Sum256(raw) == q.TxSHA256 {
			if seen {
				return false
			}
			seen = true
		}
	}
	return seen
}
