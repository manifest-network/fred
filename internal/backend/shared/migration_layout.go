package shared

import (
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
)

// LayoutImage is the immutable image ID and ordered VOLUME declarations
// for one service. These are container paths. They cannot name a host root.
type LayoutImage struct {
	ID    string
	Paths []string
}

// Keep the v2 field names, order and nil slices. Both hosts have already
// committed to this encoding in the transfer scope. The layout omits all
// callbacks, retained host names, staging paths and local project IDs.
type transferLayoutV2 struct {
	Version                            int
	Lease, Tenant, Provider, Partition string
	Generation                         int
	Manifest                           *manifest.StackManifest
	Images                             []LayoutImage
	Source, Target                     []backend.LeaseItem
	Old                                []SKUResourceSnapshot
	New                                DestinationSizing
}

// TransferLayout holds detached, canonical bytes. It describes a plan
// and proves neither admission nor fit. Keep manifest contents private.
type TransferLayout struct{ layoutBody string }

func (TransferLayout) String() string     { return "<private transfer layout>" }
func (l TransferLayout) GoString() string { return l.String() }

// Only the journal owner may serialize its checked copy. Never send
// the planner's description as an API value or log its manifest.
func (TransferLayout) MarshalJSON() ([]byte, error) {
	return nil, errors.New("transfer layout is private")
}

// DescribeTransferLayout takes the images in source service order.
// A zero result cannot match any valid transfer commitment.
func DescribeTransferLayout(source RetentionEntry, images []LayoutImage, target []backend.LeaseItem, sizing DestinationSizing) (TransferLayout, error) {
	body, err := json.Marshal(transferLayoutV2{
		Version: 2, Lease: source.OriginalLeaseUUID, Tenant: source.Tenant,
		Provider: source.ProviderUUID, Partition: source.Partition, Generation: source.Generation,
		Manifest: source.StackManifest, Images: images, Source: source.Items, Target: target,
		Old: source.ResourceProfiles, New: sizing,
	})
	if err != nil {
		return TransferLayout{}, err
	}
	return TransferLayout{layoutBody: string(body)}, nil
}

func (l TransferLayout) Digest() [sha256.Size]byte {
	if l.layoutBody == "" {
		return [sha256.Size]byte{}
	}
	return sha256.Sum256([]byte(l.layoutBody))
}

// EncodedBytes excludes the surrounding journal key and framing.
func (l TransferLayout) EncodedBytes() int { return len(l.layoutBody) }
