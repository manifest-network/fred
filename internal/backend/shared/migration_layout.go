package shared

import (
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
	"github.com/manifest-network/fred/internal/migration"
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
	layout := transferLayoutV2{
		Version: 2, Lease: source.OriginalLeaseUUID, Tenant: source.Tenant,
		Provider: source.ProviderUUID, Partition: source.Partition, Generation: source.Generation,
		Manifest: source.StackManifest, Images: images, Source: source.Items, Target: target,
		Old: source.ResourceProfiles, New: sizing,
	}
	if _, ok := layout.durableMembers(); !ok {
		return TransferLayout{}, ErrTransferConflict
	}
	body, err := json.Marshal(layout)
	if err != nil {
		return TransferLayout{}, err
	}
	return TransferLayout{layoutBody: string(body)}, nil
}

// Validate the shape of the persisted description independently of the
// Docker fit decision. Only a journal owner can bind it to a booking.
func (l transferLayoutV2) completeDescription() bool {
	if l.Version != 2 || !backend.IsCanonicalLeaseUUID(l.Lease) || !backend.IsCanonicalLeaseUUID(l.Provider) ||
		l.Tenant == "" || l.Generation < 0 || len(l.Source) == 0 || len(l.Source) != len(l.Images) ||
		!migration.SameServiceInstances(l.Source, l.Target) || len(l.New.Profiles) != len(l.New.InodesPerSKU) ||
		l.Manifest == nil || l.Manifest.ValidateStored() != nil ||
		manifest.ValidateStackAgainstItems(l.Manifest, l.Source) != nil || manifest.ValidateStackAgainstItems(l.Manifest, l.Target) != nil ||
		ValidateSKUResourceSnapshot(l.Source, l.Old) != nil || ValidateSKUResourceSnapshot(l.Target, l.New.Profiles) != nil {
		return false
	}
	for _, image := range l.Images {
		if image.ID == "" || !volumetree.ValidImageTargets(image.Paths) {
			return false
		}
	}
	for i, row := range l.New.Profiles {
		if _, ok := migrationProjectMB(row, l.New.InodesPerSKU[i]); !ok {
			return false
		}
	}
	return true
}

// durableMembers validates the destination bindings at description and
// on readback. A new disk needs legal XFS paths even when the old SKU
// supplied only scratch. Only existing disks contribute source members.
func (l transferLayoutV2) durableMembers() (int, bool) {
	// This checks the service sets and quantities and admits every image
	// path before any additional managed-root restrictions apply.
	if !l.completeDescription() {
		return 0, false
	}
	durable := make(map[string]bool, len(l.Target))
	for _, item := range l.Target {
		row, ok := LookupSKUResourceSnapshotRow(l.New.Profiles, item.SKU)
		if !ok {
			return 0, false
		}
		durable[item.ServiceName] = row.DiskMB > 0
	}
	count := 0
	for i, item := range l.Source {
		paths := l.Images[i].Paths
		if len(paths) == 0 {
			continue
		}
		old, ok := LookupSKUResourceSnapshotRow(l.Old, item.SKU)
		if !ok {
			return 0, false
		}
		if !durable[item.ServiceName] {
			if old.DiskMB > 0 {
				return 0, false
			}
			continue
		}
		if _, err := volumetree.Parse(paths); err != nil {
			return 0, false
		}
		if old.DiskMB > 0 {
			count += item.Quantity
		}
	}
	// Neither encoding nor recovery can produce an empty transfer.
	return count, count > 0
}

func (l TransferLayout) Digest() [sha256.Size]byte {
	if l.layoutBody == "" {
		return [sha256.Size]byte{}
	}
	return sha256.Sum256([]byte(l.layoutBody))
}

// EncodedBytes excludes the surrounding journal key and framing.
func (l TransferLayout) EncodedBytes() int { return len(l.layoutBody) }
