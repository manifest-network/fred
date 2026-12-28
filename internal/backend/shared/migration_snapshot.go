package shared

import (
	"bytes"
	"encoding/json"
	"slices"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
)

// A frozen booking has both the exact layout and the volume seal. Keeping
// a distinct marker makes loss of either half fail closed on recovery.
const destinationFrozen destinationPhase = "snap"

func (r destinationRecord) hasPrivateSeal() bool {
	return r.Phase == destinationSealed || r.Phase == destinationFrozen
}

// Validate the very same bytes and complete layout on restart. The
// caller has already normalized the sealed phase on a value copy.
// Recreate the protected source from the signed origin and its extension.
// Do not recover a destination callback or a host path from this data.
func (r destinationRecord) validateSnapshot() error {
	l, b := r.FrozenLayout, r.Booking
	if l == nil || b == nil || b.ImportSet == nil || !r.completeImportPrefix() {
		return errInvalidCheckpoint
	}
	set := b.ImportSet
	source, err := r.importSource(set.SourceFence, set.RowSHA256)
	if err != nil || l.Version != 2 || l.Lease != source.Intent.SourceLease || l.Tenant != source.Intent.Tenant ||
		l.Provider != source.Intent.ProviderUUID || l.Generation != source.Generation {
		return errInvalidCheckpoint
	}
	body, err := json.Marshal(l)
	if err != nil || len(body) > b.Target.LayoutBytes || sourceDigest(body) != set.LayoutSHA256 {
		return errInvalidCheckpoint
	}
	target, booked := b.Target.Items, b.Quote.Sizing
	if !slices.Equal(l.Target, target) || !slices.Equal(l.New.Profiles, booked.Profiles) ||
		!slices.Equal(l.New.InodesPerSKU, booked.InodesPerSKU) ||
		len(l.Images) != len(l.Source) || l.Manifest == nil || l.Manifest.ValidateStored() != nil ||
		manifest.ValidateStackAgainstItems(l.Manifest, l.Source) != nil || manifest.ValidateStackAgainstItems(l.Manifest, target) != nil ||
		ValidateSKUResourceSnapshot(l.Source, l.Old) != nil {
		return errInvalidCheckpoint
	}
	row := RetentionEntry{Items: l.Source, ResourceProfiles: l.Old}
	if checkTransferTarget(source.Intent, row, b.Target) != nil || !l.matchesMembers(r.Received.Durable) {
		return errInvalidCheckpoint
	}
	return nil
}

// Each member is an instance in source order with durable storage and
// at least one declared container mount. Never treat an image tag as
// its identity. Docker still owns image admission and the mapping to XFS.
func (l transferLayoutV2) matchesMembers(want int) bool {
	if _, err := backend.ValidateOperationQuantities(l.Source); err != nil || len(l.Source) != len(l.Images) {
		return false
	}
	if ValidateSKUResourceSnapshot(l.Target, l.New.Profiles) != nil {
		return false
	}
	budgets := make(map[string]int64, len(l.Target))
	for _, item := range l.Target {
		row, ok := LookupSKUResourceSnapshotRow(l.New.Profiles, item.SKU)
		if !ok {
			return false
		}
		budgets[item.ServiceName] = row.DiskMB
	}
	remaining := want
	for i, item := range l.Source {
		image := l.Images[i]
		old, ok := LookupSKUResourceSnapshotRow(l.Old, item.SKU)
		if !ok || image.ID == "" {
			return false
		}
		if old.DiskMB == 0 || len(image.Paths) == 0 {
			continue
		}
		if _, err := volumetree.Parse(image.Paths); err != nil || budgets[item.ServiceName] <= 0 {
			return false
		}
		remaining -= item.Quantity
	}
	return remaining == 0 && want > 0
}

// Inside the transaction compare a separate decode of the old owner.
// The only permitted changes are the marker, the prepaid layout and the
// matching owner checksum. Transfer and reader epochs stay unchanged.
func (r destinationRecord) encodeSnapshot(tx *bolt.Tx, key string, prior *destinationRecord) ([]byte, error) {
	seal := r.snapshotting
	if r.Phase != destinationFrozen || r.FrozenLayout == nil || r.sealing != (sealTransition{}) ||
		prior == nil || prior.Phase != destinationSealed || prior.FrozenLayout != nil ||
		seal.sealStore == nil || tx.DB() != seal.sealStore.db || key != seal.sealKey || prior.Fence != seal.sealFence ||
		prior.importCheckpoint.Checksum != seal.sealCheckpoint || prior.importCheckpoint != r.importCheckpoint {
		return nil, errInvalidCheckpoint
	}
	want := *prior
	want.Phase, want.FrozenLayout = destinationFrozen, r.FrozenLayout
	expected, err := json.Marshal(want)
	if err != nil {
		return nil, err
	}
	owner, err := json.Marshal(r)
	if err != nil || !bytes.Equal(expected, owner) {
		return nil, errInvalidCheckpoint
	}
	return r.replaceImportOwner(tx, key, owner)
}
