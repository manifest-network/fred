package docker

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
)

func TestMigrationSizingUsesFrozenDockerProjectLimits(t *testing.T) {
	cfg := validConfig()
	cfg.MinAvgFileBytes = 512
	cfg.ContainerTmpfsSizeMB = 64
	cfg.SKUProfiles["worker"] = SKUProfile{CPUCores: 1, MemoryMB: 512}
	resolve := cfg.MigrationSizingResolver()
	items := []backend.LeaseItem{{ServiceName: "api", SKU: "worker", Quantity: 1}, {ServiceName: "db", SKU: "sku-uuid-1", Quantity: 2}}
	delete(cfg.SKUMapping, "sku-uuid-1")
	clear(cfg.SKUProfiles)
	for range 2 {
		sizing, err := resolve(items)
		require.NoError(t, err)
		require.Equal(t, []shared.SKUResourceSnapshot{
			{SKU: "sku-uuid-1", CPUCores: .5, MemoryMB: 512, DiskMB: 1024},
			{SKU: "worker", CPUCores: 1, MemoryMB: 512, ScratchDiskMB: 64},
		}, sizing.Profiles)
		require.Equal(t, []int64{2097152, inodeHardFloor}, sizing.InodesPerSKU)
		clear(sizing.Profiles)
		clear(sizing.InodesPerSKU)
	}
}

func TestMigrationSizingRejectsUnknownOrUnsafeTarget(t *testing.T) {
	for _, which := range []string{"unknown SKU", "collision", "invalid name", "overflow", "no volume storage", "unsupported volume manager"} {
		t.Run(which, func(t *testing.T) {
			cfg := validConfig()
			items := []backend.LeaseItem{{ServiceName: "app", SKU: "small", Quantity: 2}}
			switch which {
			case "unknown SKU":
				items[0].SKU = "unknown"
			case "collision":
				items = append(items, backend.LeaseItem{ServiceName: "app-0", SKU: "small", Quantity: 1})
			case "invalid name":
				items[0].ServiceName = "../path"
			case "overflow":
				cfg.SKUProfiles["small"] = SKUProfile{CPUCores: 1, MemoryMB: 1, DiskMB: math.MaxInt64/bytesPerMiB + 1}
			case "no volume storage":
				cfg.VolumeDataPath = ""
			case "unsupported volume manager":
				cfg.VolumeFilesystem = "unsupported"
			}
			sizing, err := cfg.MigrationSizingResolver()(items)
			require.Error(t, err)
			require.Zero(t, sizing)
		})
	}
}
