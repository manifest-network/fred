package docker

import (
	"encoding/hex"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
)

// A transfer plan describes one protected generation and an ordered
// volume set. It carries no journal, session or storage authority.
type transferPlan struct {
	plannedSource migration.ProtectedSource
	plannedLayout migrationLayout
}

// Each host independently admits the immutable images. Bind the protected
// row, destination quote and signed service order before deriving a plan.
// Keep the detached description separate from the worker plan. Only
// a prepaid booking can carry that description into the snapshot step.
func planTransfer(source migration.ProtectedSource, row shared.RetentionEntry, images admittedLaunchImages, target migration.Target, quote shared.DestinationQuote) (transferPlan, shared.TransferLayout, error) {
	var none transferPlan
	var empty shared.TransferLayout
	if err := quote.ValidateTransfer(source, row, target); err != nil {
		return none, empty, err
	}
	layout, description, err := planMigrationVolumes(row, images, target.Items, quote.Sizing)
	if err != nil {
		return none, empty, err
	}
	if target.LayoutBytes == 0 {
		description = empty
	} else if description.EncodedBytes() > target.LayoutBytes {
		return none, empty, shared.ErrTransferConflict
	}
	return transferPlan{plannedSource: source, plannedLayout: layout}, description, nil
}

// An ordinal in the target item list can denote a service without a
// durable VOLUME. Select only from the independently derived durable set,
// never from a path or from the order of retained names on disk.
type plannedInstance struct {
	instanceScope  migration.Transfer
	instanceVolume migrationVolume
	durableCount   int
}

func (p transferPlan) selectInstance(t migration.Transfer) (plannedInstance, error) {
	layout := p.plannedLayout
	volumes := layout.volumes()
	digest := layout.layoutDigest
	if t.Validate() != nil || t.Source != p.plannedSource ||
		t.LayoutSHA256 != hex.EncodeToString(digest[:]) || t.Volume > len(volumes) {
		return plannedInstance{}, shared.ErrTransferConflict
	}
	return plannedInstance{instanceScope: t, instanceVolume: volumes[t.Volume-1], durableCount: len(volumes)}, nil
}
