package docker

import (
	"errors"
	"fmt"
	"maps"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
)

// snapshotResourceProfiles converts the already-resolved profiles used by a
// Docker operation into canonical durable authority without consulting mutable
// configuration a second time. Every diskless Docker SKU conservatively holds
// one configured writable-path scratch allowance per instance. The allowance
// is pinned even when the current image needs no host writable-path volume:
// image inspection happens after the write-ahead operation intent, so exact
// conditional admission would require a mutable two-phase intent.
func (b *Backend) snapshotResourceProfiles(
	items []backend.LeaseItem,
	profiles map[string]SKUProfile,
) ([]shared.SKUResourceSnapshot, error) {
	return snapshotDockerResourceProfiles(items, profiles, b.cfg.GetTmpfsSizeMB())
}

func snapshotDockerResourceProfiles(
	items []backend.LeaseItem,
	profiles map[string]SKUProfile,
	tmpfsSizeMB int,
) ([]shared.SKUResourceSnapshot, error) {
	snapshot, err := shared.BuildSKUResourceSnapshot(items, func(sku string) (shared.SKUProfile, error) {
		profile, ok := profiles[sku]
		if !ok {
			return shared.SKUProfile{}, fmt.Errorf("resolved profile for SKU %q is missing", sku)
		}
		return profile, nil
	})
	if err != nil {
		return nil, err
	}
	scratchDiskMB := int64(tmpfsSizeMB)
	if scratchDiskMB <= 0 {
		return nil, fmt.Errorf("writable-path scratch size must be positive")
	}
	for i := range snapshot {
		if snapshot[i].DiskMB == 0 {
			snapshot[i].ScratchDiskMB = scratchDiskMB
		}
	}
	if err := validateDockerResourceProfiles(items, snapshot); err != nil {
		return nil, err
	}
	return snapshot, nil
}

// resolveResourceProfilesForConfig snapshots a previously unpriced set.
// Existing migration bookings must use their original recorded sizing.
func resolveResourceProfilesForConfig(
	cfg Config,
	items []backend.LeaseItem,
) ([]shared.SKUResourceSnapshot, error) {
	profiles := make(map[string]SKUProfile)
	for _, item := range items {
		if _, ok := profiles[item.SKU]; ok {
			continue
		}
		profile, err := cfg.GetSKUProfile(item.SKU)
		if err != nil {
			return nil, err
		}
		profiles[item.SKU] = profile
	}
	return snapshotDockerResourceProfiles(items, profiles, cfg.GetTmpfsSizeMB())
}

// validateDockerResourceProfiles adds Docker's host-volume invariant to the
// substrate-neutral shared schema. The schema itself permits scratch=0;
// Docker does not: every new diskless authority must carry the positive value
// captured before admission.
func validateDockerResourceProfiles(
	items []backend.LeaseItem,
	resourceProfiles []shared.SKUResourceSnapshot,
) error {
	if err := shared.ValidateSKUResourceSnapshot(items, resourceProfiles); err != nil {
		return err
	}
	for _, row := range resourceProfiles {
		if row.DiskMB == 0 && row.ScratchDiskMB <= 0 {
			return fmt.Errorf("docker resource profile for diskless SKU %q has no pinned scratch disk", row.SKU)
		}
	}
	return nil
}

func resourceProfileMap(
	items []backend.LeaseItem,
	resourceProfiles []shared.SKUResourceSnapshot,
) (map[string]SKUProfile, error) {
	if err := validateDockerResourceProfiles(items, resourceProfiles); err != nil {
		return nil, err
	}
	profiles := make(map[string]SKUProfile, len(resourceProfiles))
	for _, row := range resourceProfiles {
		profiles[row.SKU] = row.Profile()
	}
	return profiles, nil
}

func resourceSnapshotMap(
	items []backend.LeaseItem,
	resourceProfiles []shared.SKUResourceSnapshot,
) (map[string]shared.SKUResourceSnapshot, error) {
	if err := validateDockerResourceProfiles(items, resourceProfiles); err != nil {
		return nil, err
	}
	resources := make(map[string]shared.SKUResourceSnapshot, len(resourceProfiles))
	for _, row := range resourceProfiles {
		resources[row.SKU] = row
	}
	return resources, nil
}

// resolveResourceProfiles sizes items from the live configuration. Its one
// caller is recovery, for a container that no durable record sizes. Every
// other consumer reads a frozen snapshot: a live lease the profiles on its
// projection, a retained footprint the profiles on its row
// (retainedResourceProfiles). The [live-sizing] lint rule enforces this.
func (b *Backend) resolveResourceProfiles(
	items []backend.LeaseItem,
) ([]shared.SKUResourceSnapshot, error) {
	return resolveResourceProfilesForConfig(b.cfg, items)
}

// MigrationSizingResolver freezes local SKU mappings and XFS settings for
// one opened destination. It prices only new bookings. Existing reservations
// recover from their recorded profiles and per-project hard limits.
func (c Config) MigrationSizingResolver() func([]backend.LeaseItem) (shared.DestinationSizing, error) {
	c.SKUMapping = maps.Clone(c.SKUMapping)
	c.SKUProfiles = maps.Clone(c.SKUProfiles)
	return func(items []backend.LeaseItem) (shared.DestinationSizing, error) {
		var none shared.DestinationSizing
		if c.VolumeDataPath == "" || c.VolumeMountPath == "" || (c.VolumeFilesystem != "" && c.VolumeFilesystem != "xfs") {
			return none, errors.New("destination requires managed XFS volumes")
		}
		if err := validateComposeServiceNames(items); err != nil {
			return none, err
		}
		for _, item := range items {
			if !isManagedVolumeServiceName(item.ServiceName) {
				return none, errors.New("invalid destination service name")
			}
		}
		profiles, err := resolveResourceProfilesForConfig(c, items)
		if err != nil {
			return none, err
		}
		limits := make([]int64, len(profiles))
		for i, profile := range profiles {
			disk, err := profile.EffectiveDiskMB()
			if err != nil {
				return none, err
			}
			if _, ok := volumeByteLimit(disk); !ok {
				return none, errors.New("destination quota outside the supported byte range")
			}
			limits[i] = inodeHardLimit(disk, c.GetMinAvgFileBytes())
		}
		return shared.DestinationSizing{Profiles: profiles, InodesPerSKU: limits}, nil
	}
}
