package docker

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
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
		Source: row.Items, Target: f.target, Old: row.ResourceProfiles, New: sizing,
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
