package docker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
)

// A volume limit can never be zero. Converting on the comparison side
// preserves the last byte at the boundary, including for partial MiB.
func volumeByteLimit(diskMB int64) (int64, bool) {
	if diskMB <= 0 || diskMB > math.MaxInt64/bytesPerMiB {
		return 0, false
	}
	return diskMB * bytesPerMiB, true
}

// migrationVolume identifies one durable instance. A staging path or a
// project ID is a local implementation detail and cannot select the instance.
type migrationVolume struct {
	retainedInstanceName managedVolumeName
	durableBindings      volumetree.Bindings
	durableService       string
	serviceIndex         int
	bookedDiskBytes      int64
	bookedInodes         int64
	shrinkingDisk        bool
}

// migrationLayout is a read-only sizing result. It proves neither that the
// source is still pinned nor that the destination has capacity. The digest
// lets both participants compare the exact layout before using observations.
type migrationLayout struct {
	layoutDigest         [sha256.Size]byte
	copyMigrationVolumes func() []migrationVolume
}

// Keep the backing slice private to the planner. Each reader gets a detached
// copy, including when an observer re-enters a measurement callback.
func (layout migrationLayout) volumes() []migrationVolume {
	if layout.copyMigrationVolumes == nil || layout.layoutDigest == ([sha256.Size]byte{}) {
		return nil
	}
	return layout.copyMigrationVolumes()
}

// planMigrationVolumes derives the expected set independently of the names
// that survived close. A disk SKU alone does not imply a VOLUME. Conversely,
// a missing retained name must never turn a stateful instance into an empty
// deployment. The caller supplies the images admitted for this release,
// including their immutable IDs. A tag that moved must change the digest.
func planMigrationVolumes(
	source shared.RetentionEntry, images admittedLaunchImages,
	items []backend.LeaseItem, sizing shared.DestinationSizing,
) (migrationLayout, error) {
	var none migrationLayout
	if !backend.IsCanonicalLeaseUUID(source.OriginalLeaseUUID) ||
		source.Tenant == "" || !backend.IsCanonicalLeaseUUID(source.ProviderUUID) || source.Generation < 0 ||
		!source.HoldsRetainedDisk() || source.StackManifest == nil {
		return none, fmt.Errorf("%w: migration requires an active retained source", backend.ErrInvalidState)
	}
	if err := validateComposeServiceNames(source.Items); err != nil {
		return none, fmt.Errorf("%w: invalid retained topology: %w", backend.ErrInvalidState, err)
	}
	if err := validateComposeServiceNames(items); err != nil {
		return none, fmt.Errorf("%w: invalid target topology: %w", backend.ErrValidation, err)
	}
	if err := source.StackManifest.ValidateStored(); err != nil {
		return none, fmt.Errorf("%w: invalid retained manifest: %w", backend.ErrInvalidState, err)
	}
	if err := manifest.ValidateStackAgainstItems(source.StackManifest, source.Items); err != nil {
		return none, fmt.Errorf("%w: retained topology: %w", backend.ErrInvalidState, err)
	}
	if err := manifest.ValidateStackAgainstItems(source.StackManifest, items); err != nil {
		return none, fmt.Errorf("%w: target topology: %w", backend.ErrValidation, err)
	}
	if err := itemsShapeMatch(source.Items, items); err != nil {
		return none, fmt.Errorf("%w: %w", backend.ErrValidation, err)
	}
	oldProfiles, err := retainedResourceProfiles(source)
	if err != nil {
		return none, fmt.Errorf("%w: %w", backend.ErrInvalidState, err)
	}
	newProfiles, err := resourceSnapshotMap(items, sizing.Profiles)
	if err != nil {
		return none, fmt.Errorf("%w: %w", backend.ErrValidation, err)
	}
	// The destination priced and persisted both dimensions together.
	// A's inode policy may differ, and B's may change after booking.
	// Repricing here could authorize more inodes than B charged for.
	if len(sizing.Profiles) != len(sizing.InodesPerSKU) {
		return none, fmt.Errorf("%w: missing frozen project limits", backend.ErrValidation)
	}
	inodes := make(map[string]int64, len(sizing.Profiles))
	for i, profile := range sizing.Profiles {
		if sizing.InodesPerSKU[i] <= 0 {
			return none, fmt.Errorf("%w: nonpositive frozen project limit", backend.ErrValidation)
		}
		inodes[profile.SKU] = sizing.InodesPerSKU[i]
	}
	if len(images.services) != len(source.Items) || len(source.RetainedVolumeNames) == 0 ||
		len(source.RetainedVolumeNames) > backend.MaxOperationQuantity {
		return none, fmt.Errorf("%w: migration requires complete images and retained volumes", backend.ErrInvalidState)
	}
	remaining := make(map[string]struct{}, len(source.RetainedVolumeNames))
	for _, name := range source.RetainedVolumeNames {
		if _, duplicate := remaining[name]; duplicate {
			return none, fmt.Errorf("%w: duplicate retained volume", backend.ErrInvalidState)
		}
		remaining[name] = struct{}{}
	}
	byService := make(map[string]shared.SKUResourceSnapshot, len(items))
	for _, item := range items {
		byService[item.ServiceName] = newProfiles[item.SKU]
	}
	type imageLayout struct {
		ID    string
		Paths []string
	}
	bindings := make([]imageLayout, 0, len(source.Items))
	volumes := make([]migrationVolume, 0, len(remaining))
	for _, item := range source.Items {
		svc := item.ServiceName
		image := images.services[svc].image
		if image.ID() == "" || image.Reference() != source.StackManifest.Services[svc].Image {
			return none, fmt.Errorf("%w: missing admitted image for service %q", backend.ErrInvalidState, svc)
		}
		paths := image.Volumes()
		bindings = append(bindings, imageLayout{ID: image.ID(), Paths: paths})
		old, ok := shared.LookupSKUResourceSnapshot(oldProfiles, item.SKU)
		if !ok {
			return none, fmt.Errorf("%w: missing source profile for service %q", backend.ErrInvalidState, svc)
		}
		if old.DiskMB == 0 || len(paths) == 0 {
			continue
		}
		bindingsForService, err := volumetree.Parse(paths)
		if err != nil {
			return none, fmt.Errorf("%w: ambiguous durable paths for service %q", backend.ErrInvalidState, svc)
		}
		diskMB := byService[svc].DiskMB
		if diskMB == 0 {
			return none, fmt.Errorf("%w: service %q: cannot restore stateful data into an ephemeral (disk_mb=0) tier",
				backend.ErrDemoteDataExceedsTier, svc)
		}
		limit, ok := volumeByteLimit(diskMB)
		if !ok {
			return none, fmt.Errorf("%w: service %q: disk_mb cap overflows byte accounting", backend.ErrValidation, svc)
		}
		for index := range item.Quantity {
			name := retainedName(canonicalVolumeName(source.OriginalLeaseUUID, svc, index))
			parsed, err := parseManagedVolumeName(name)
			if err != nil {
				return none, fmt.Errorf("%w: invalid retained instance", backend.ErrInvalidState)
			}
			if _, present := remaining[name]; !present {
				return none, fmt.Errorf("%w: missing retained instance of service %q", backend.ErrInvalidState, svc)
			}
			delete(remaining, name)
			volumes = append(volumes, migrationVolume{
				retainedInstanceName: parsed, durableBindings: bindingsForService, durableService: svc, serviceIndex: index, bookedDiskBytes: limit,
				bookedInodes: inodes[byService[svc].SKU], shrinkingDisk: diskMB < old.DiskMB,
			})
		}
	}
	if len(remaining) != 0 || len(volumes) == 0 {
		return none, fmt.Errorf("%w: ambiguous or empty durable volume set", backend.ErrInvalidState)
	}

	// Hash only data that defines the layout. The exact volume set follows
	// from the ordered items and images above. Neither bbolt iteration order
	// nor local callbacks, paths or project numbers belong on the wire.
	binding, err := json.Marshal(struct {
		Version                            int
		Lease, Tenant, Provider, Partition string
		Generation                         int
		Manifest                           *manifest.StackManifest
		Images                             []imageLayout
		Source, Target                     []backend.LeaseItem
		Old                                []shared.SKUResourceSnapshot
		New                                shared.DestinationSizing
	}{
		Version: 2, Lease: source.OriginalLeaseUUID, Tenant: source.Tenant,
		Provider: source.ProviderUUID, Partition: source.Partition, Generation: source.Generation,
		Manifest: source.StackManifest, Images: bindings, Source: source.Items, Target: items,
		Old: oldProfiles, New: sizing,
	})
	if err != nil {
		return none, fmt.Errorf("%w: encode migration layout: %w", backend.ErrInvalidState, err)
	}
	return migrationLayout{
		layoutDigest:         sha256.Sum256(binding),
		copyMigrationVolumes: func() []migrationVolume { return slices.Clone(volumes) },
	}, nil
}

// A measurement is never a seal, a transfer grant or a right to launch.
// The owner still has to validate its operation, source fence and local
// worker epoch. A remote caller cannot send a serialized fit as authority.
type stoppedVolumeFit struct{ stoppedLayout [sha256.Size]byte }
type receivedVolumeFit struct{ receivedLayout [sha256.Size]byte }

func (layout migrationLayout) measureStopped(ctx context.Context, usage func(context.Context, string) (int64, error)) (stoppedVolumeFit, error) {
	volumes := layout.volumes()
	if len(volumes) == 0 || usage == nil {
		return stoppedVolumeFit{}, errors.New("stopped measurement requires a complete layout and reader")
	}
	for _, volume := range volumes {
		if err := ctx.Err(); err != nil {
			return stoppedVolumeFit{}, err
		}
		used, err := usage(ctx, volume.retainedInstanceName.value())
		if cause := ctx.Err(); cause != nil {
			return stoppedVolumeFit{}, cause
		}
		if errors.Is(err, backend.ErrDemoteDataExceedsTier) {
			// The exact XFS reader can also establish inode exhaustion.
			// Keep local quota records and paths out of the refusal.
			return stoppedVolumeFit{}, fmt.Errorf("%w: service %q: instance %d exceeds the target quota",
				backend.ErrDemoteDataExceedsTier, volume.durableService, volume.serviceIndex)
		}
		if err != nil || used < 0 {
			// Preserve the local smaller-tier refusal contract. A failure
			// measuring a promotion or lateral move is a backend error.
			// Never disclose a path or command output in either case.
			if !volume.shrinkingDisk {
				return stoppedVolumeFit{}, fmt.Errorf("%w: service %q: cannot verify source usage", backend.ErrInvalidState, volume.durableService)
			}
			return stoppedVolumeFit{}, fmt.Errorf("%w: service %q: unable to verify retained data fits the requested tier",
				backend.ErrDemoteDataExceedsTier, volume.durableService)
		}
		if used > volume.bookedDiskBytes {
			return stoppedVolumeFit{}, fmt.Errorf("%w: service %q: instance %d exceeds the target disk limit",
				backend.ErrDemoteDataExceedsTier, volume.durableService, volume.serviceIndex)
		}
	}
	return stoppedVolumeFit{stoppedLayout: layout.layoutDigest}, nil
}

// Only local XFS reports can establish the limits on a staged copy. Do not
// accept the sender's project IDs or let an rsync result stand in for either
// measurement.
type migrationQuotaReader interface {
	readProjectQuotaRow(context.Context, uint32, xfsQuotaResource) (xfsProjectQuotaRow, error)
}

func (layout migrationLayout) measureReceived(
	ctx context.Context, projects map[managedVolumeName]uint32, reader migrationQuotaReader,
) (receivedVolumeFit, error) {
	var none receivedVolumeFit
	// A and B are separate processes. Each measures its own detached
	// layout. The coordinator must authenticate both observations and
	// compare their digests before accepting the pair.
	volumes := layout.volumes()
	if len(volumes) == 0 || len(projects) != len(volumes) || reader == nil {
		return none, errors.New("received measurement requires a complete local layout")
	}
	ids := make([]uint32, len(volumes))
	seen := make(map[uint32]struct{}, len(projects))
	for i, volume := range volumes {
		id := projects[volume.retainedInstanceName]
		if _, duplicate := seen[id]; duplicate || id == 0 {
			return none, errors.New("missing or reused staging project")
		}
		seen[id] = struct{}{}
		ids[i] = id
	}
	for i, volume := range volumes {
		if err := ctx.Err(); err != nil {
			return none, err
		}
		id := ids[i]
		blocks, blockErr := reader.readProjectQuotaRow(ctx, id, xfsQuotaBlocks)
		inodes, inodeErr := reader.readProjectQuotaRow(ctx, id, xfsQuotaInodes)
		if err := ctx.Err(); err != nil {
			return none, err
		}
		used, err := blocks.usageBytes()
		if blockErr != nil || inodeErr != nil || err != nil ||
			blocks.projID != id || !blocks.limitsKnown || blocks.hard != volume.bookedDiskBytes/xfsBlockBytes ||
			!inodes.parsedFromReport || inodes.quotaResource != xfsQuotaInodes || inodes.projID != id ||
			!inodes.found || !inodes.limitsKnown || inodes.hard != volume.bookedInodes || inodes.used < 0 {
			return none, fmt.Errorf("%w: service %q: cannot verify destination usage and quotas",
				backend.ErrInvalidState, volume.durableService)
		}
		if used > volume.bookedDiskBytes || inodes.used > volume.bookedInodes {
			return none, fmt.Errorf("%w: service %q: instance %d exceeds the destination disk or inode limit",
				backend.ErrDemoteDataExceedsTier, volume.durableService, volume.serviceIndex)
		}
	}
	return receivedVolumeFit{receivedLayout: layout.layoutDigest}, nil
}
