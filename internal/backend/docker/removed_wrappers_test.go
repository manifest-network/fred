package docker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
)

// Short call forms for this package's tests. Production has no caller for any
// of them: each is one step over the live function its comment names, so a
// test that uses one exercises that function.

// sanitizeAndExtractTar runs tarExtractor.extract with an allowance of its
// own, as ExtractImageContent does for an image with one writable path.
func sanitizeAndExtractTar(src io.Reader, destDir string, maxBytes, maxEntries int64) (int64, []string, error) {
	return newTarExtractor(maxBytes, maxEntries).extract(context.Background(), src, destDir)
}

// checkDemoteFit snapshots the new SKU profiles and runs
// checkDemoteFitWithResourceProfiles, the two steps of the restore prelude.
func (b *Backend) checkDemoteFit(ctx context.Context, rec *shared.RetentionEntry,
	newItems []backend.LeaseItem, newProfiles map[string]SKUProfile, logger *slog.Logger) error {
	resourceProfiles, err := b.snapshotResourceProfiles(newItems, newProfiles)
	if err != nil {
		return fmt.Errorf("%w: snapshot restore resource profiles: %w", backend.ErrValidation, err)
	}
	return b.checkDemoteFitWithResourceProfiles(ctx, rec, newItems, resourceProfiles, logger)
}

// breachRetentionCaps runs breachRetentionCapsWithResourceProfiles without a
// close-time resource snapshot, so the incoming footprint comes from the
// current SKU profiles.
func (b *Backend) breachRetentionCaps(tenant, partition string, items []backend.LeaseItem, budget retentionBudget) (scope retentionRefusalScope, breached bool) {
	return b.breachRetentionCapsWithResourceProfiles(tenant, partition, items, nil, budget)
}

// listVolumeIDs is listVolumeEntriesWithRootIdentity without the identity.
func listVolumeIDs(dataPath string) ([]string, error) {
	ids, _, err := listVolumeEntriesWithRootIdentity(dataPath)
	return ids, err
}

// hostPath is where a tombstone sits under the volume root.
func (tombstone xfsTombstoneName) hostPath(rootPath string) string {
	return filepath.Join(rootPath, tombstone.value())
}

// finalizeRestoredLeaseStrict runs the two durable steps of a restore commit
// back to back: ensureRestoredReleaseStrict, then deleteRestoreFinalizerStrict.
// Production runs the same two in this order with the operation's settlement
// between them (commitRecoveredRestore); an error from the first leaves the
// source record in place.
func (b *Backend) finalizeRestoredLeaseStrict(
	ctx context.Context,
	leaseUUID string,
	rec *shared.RetentionEntry,
	effectiveItems []backend.LeaseItem,
) error {
	if err := b.ensureRestoredReleaseStrict(
		ctx, shared.LeaseRecoveryScope{}, leaseUUID, rec, effectiveItems, nil,
	); err != nil {
		return err
	}
	return b.deleteRestoreFinalizerStrict(leaseUUID, rec)
}

// Startup now uses a single descriptor-relative scan. The raw listing
// remains useful to compare disk names with the deletion-aware proof.
func (x *xfsVolumeManager) List() ([]string, error)               { return x.rootWatch.listForProof(x.dataPath) }
func (w *volumeRootWatch) list(dataPath string) ([]string, error) { return w.listForProof(dataPath) }
