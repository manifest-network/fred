package docker

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
)

// Compare against the exact pre-snapshot encoding, including a diskless
// service, two mounts, service reordering and a different destination SKU.
func TestMigrationLayoutV2Compatibility(t *testing.T) {
	f := migrationFitCase(t)
	f.source.CallbackURL = "https://source.invalid/never-copied"
	f.source.Partition = "customer-east"
	// Two distinct old profiles make the committed order observable.
	web := f.source.ResourceProfiles[0]
	web.SKU = "web"
	web.DiskMB = 0
	web.ScratchDiskMB = 64
	f.source.ResourceProfiles = append(f.source.ResourceProfiles, web)
	f.source.Items[1].SKU = web.SKU
	row := f.source
	sizing := f.sizing()
	layout, description, err := planMigrationVolumes(row, f.images, f.target, sizing)
	require.NoError(t, err)
	type imageLayout struct {
		ID    string
		Paths []string
	}
	bindings := make([]imageLayout, 0, len(row.Items))
	for _, item := range row.Items {
		image := f.images.services[item.ServiceName].image
		bindings = append(bindings, imageLayout{ID: image.ID(), Paths: image.Volumes()})
	}
	oldProfiles, err := retainedResourceProfiles(row)
	require.NoError(t, err)
	before, err := json.Marshal(struct {
		Version                            int
		Lease, Tenant, Provider, Partition string
		Generation                         int
		Manifest                           *manifest.StackManifest
		Images                             []imageLayout
		Source, Target                     []backend.LeaseItem
		Old                                []shared.SKUResourceSnapshot
		New                                shared.DestinationSizing
	}{
		Version: 2, Lease: row.OriginalLeaseUUID, Tenant: row.Tenant, Provider: row.ProviderUUID,
		Partition: row.Partition, Generation: row.Generation, Manifest: row.StackManifest, Images: bindings,
		Source: row.Items, Target: f.target, Old: oldProfiles, New: sizing,
	})
	require.NoError(t, err)
	want := sha256.Sum256(before)
	require.Equal(t, want, layout.layoutDigest)
	require.Equal(t, want, description.Digest())
	require.Equal(t, len(before), description.EncodedBytes())
	row.StackManifest.Services["db"].Image = "db:2"
	row.Items[0].Quantity++
	row.ResourceProfiles[0].DiskMB++
	f.target[0].SKU = "later"
	sizing.Profiles[0].DiskMB++
	sizing.InodesPerSKU[0]++
	require.Equal(t, want, description.Digest())
	require.Equal(t, len(before), description.EncodedBytes())
	require.NotContains(t, fmt.Sprintf("%v %+v %#v", description, description, description), row.Tenant)
	data, err := json.Marshal(description)
	require.Error(t, err)
	require.Empty(t, data)

	_, refused, err := planMigrationVolumes(row, f.images, f.target, sizing)
	require.Error(t, err)
	require.Zero(t, refused)
	require.Zero(t, refused.Digest())
	require.Zero(t, refused.EncodedBytes())
}

func TestMigrationLayoutFitsDeclaredBytes(t *testing.T) {
	f := planCase(t)
	_, description, err := planMigrationVolumes(f.source, f.images, f.destination.Items, f.booked.Sizing)
	require.NoError(t, err)
	size := description.EncodedBytes()
	require.Greater(t, size, 1)
	for _, limit := range []int{0, size, size + 1, size - 1} {
		target := f.destination
		target.LayoutBytes = limit
		source := f.sourceID
		source.Intent.IntentSHA256, err = target.Digest()
		require.NoError(t, err)
		plan, snapshot, err := planTransfer(source, f.source, f.images, target, f.booked)
		if limit == size-1 {
			require.ErrorIs(t, err, shared.ErrTransferConflict)
			require.Zero(t, plan)
			require.Zero(t, snapshot)
		} else {
			require.NoError(t, err)
			require.Equal(t, description.Digest(), plan.plannedLayout.layoutDigest)
			if limit == 0 {
				require.Zero(t, snapshot)
			} else {
				require.Equal(t, description, snapshot)
			}
		}
	}
}

func TestMigrationLayoutRefusesUnfrozenSizing(t *testing.T) {
	f := migrationFitCase(t)
	first := f.source.ResourceProfiles[0]
	second := first
	second.SKU = "web"
	f.source.Items[1].SKU = second.SKU
	for _, profiles := range [][]shared.SKUResourceSnapshot{nil, {first}, {second, first}, {first, first}} {
		row := f.source
		row.ResourceProfiles = profiles
		_, err := retainedResourceProfiles(row)
		require.Error(t, err)
		_, desc, err := planMigrationVolumes(row, f.images, f.target, f.sizing())
		require.ErrorIs(t, err, backend.ErrInvalidState)
		require.Zero(t, desc)
	}
}

func TestMigrationLayoutDescriptionRequiresCompleteInputs(t *testing.T) {
	f := migrationFitCase(t)
	images := make([]shared.LayoutImage, 0, len(f.source.Items))
	for _, item := range f.source.Items {
		img := f.images.services[item.ServiceName].image
		images = append(images, shared.LayoutImage{ID: img.ID(), Paths: img.Volumes()})
	}
	sizing := f.sizing()
	refuse := func(source shared.RetentionEntry, bindings []shared.LayoutImage, target []backend.LeaseItem, sizing shared.DestinationSizing) {
		t.Helper()
		d, err := shared.DescribeTransferLayout(source, bindings, target, sizing)
		require.ErrorIs(t, err, shared.ErrTransferConflict)
		require.Zero(t, d)
	}
	refuse(shared.RetentionEntry{}, nil, nil, shared.DestinationSizing{})
	refuse(shared.RetentionEntry{}, images, f.target, sizing)
	refuse(f.source, images[:1], f.target, sizing)
	refuse(f.source, images, nil, sizing)
	tooMany := migrationFitCase(t)
	tooMany.target[0].Quantity++
	refuse(f.source, images, tooMany.target, sizing)
	badSizing := f.sizing()
	badSizing.InodesPerSKU[0] = 0
	refuse(f.source, images, f.target, badSizing)
	refuse(f.source, images, f.target, shared.DestinationSizing{})
	// All other fields are valid, but no source member can be sealed.
	mountless := slices.Clone(images)
	mountless[0].Paths = nil
	refuse(f.source, mountless, f.target, sizing)
	scratch := migrationFitCase(t)
	scratch.source.ResourceProfiles[0].DiskMB = 0
	scratch.source.ResourceProfiles[0].ScratchDiskMB = 256
	refuse(scratch.source, images, scratch.target, scratch.sizing())
	overflow := migrationFitCase(t)
	overflow.profiles[0].DiskMB = math.MaxInt64/bytesPerMiB + 1
	refuse(overflow.source, images, overflow.target, overflow.sizing())
	row := f.source
	row.ResourceProfiles = nil
	refuse(row, images, f.target, sizing)
	row = f.source
	row.StackManifest = nil
	refuse(row, images, f.target, sizing)
	images[1].ID = ""
	refuse(f.source, images, f.target, sizing)
}
