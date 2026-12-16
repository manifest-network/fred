package docker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/docker/imageexec"
	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/leasesm"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
)

// isFlatPayload reports whether the raw payload bytes lack a top-level
// "services" key — i.e., a legacy flat single-service manifest was
// submitted. Used at the Provision/Update entry to fire the one-time
// deprecation log per lease without re-deriving the format from the
// post-wrap StackManifest. Best-effort: malformed JSON returns false so
// the deprecation log silently skips (the upstream ParsePayload already
// surfaced the parse error).
func isFlatPayload(data []byte) bool {
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(data, &probe); err != nil {
		return false
	}
	_, hasServices := probe["services"]
	return !hasServices
}

// maxLeaseQuantity bounds the total container count a single lease may request.
// The chain's billing module caps per-item quantity at 1e9, so without this guard an
// honest max-quantity lease would drive the pre-admission ContainerIDs allocation
// (make([]string, 0, totalQuantity)) to ~16 GB — an OOM reachable before any admission
// control. Real leases are a handful of containers; 1024 is far above any single node's
// real capacity (such a lease would fail admission anyway). (ENG-503)
const maxLeaseQuantity = backend.MaxOperationQuantity

func resolvedProvisionAllocations(
	leaseUUID string,
	items []backend.LeaseItem,
	resourceProfiles []shared.SKUResourceSnapshot,
) ([]string, []shared.ResolvedAdoptInstance, error) {
	resourcesBySKU, err := resourceSnapshotMap(items, resourceProfiles)
	if err != nil {
		return nil, nil, err
	}
	total, err := backend.ValidateOperationQuantities(items)
	if err != nil {
		return nil, nil, err
	}
	ids := make([]string, 0, total)
	allocations := make([]shared.ResolvedAdoptInstance, 0, total)
	for _, item := range items {
		if item.ServiceName == "" {
			return nil, nil, errors.New("resolved provision allocation requires a service name")
		}
		for index := range item.Quantity {
			id := fmt.Sprintf("%s-%s-%d", leaseUUID, item.ServiceName, index)
			ids = append(ids, id)
			allocations = append(allocations, shared.ResolvedAdoptInstance{
				ID:        id,
				Resources: resourcesBySKU[item.SKU],
			})
		}
	}
	return ids, allocations, nil
}

// Provision starts async provisioning of containers.
// For multi-unit leases (quantity > 1), multiple containers are created.
// For multi-SKU leases, containers are created with the appropriate profile for each SKU.
//
// Pre-flight validation errors (unknown SKU, invalid manifest, disallowed image,
// insufficient resources) are returned synchronously so the caller can respond
// with an appropriate HTTP status. Only truly asynchronous failures (image pull,
// container create/start) are communicated via callback.
func (b *Backend) Provision(ctx context.Context, request backend.ProvisionRequest) error {
	req := newProvisionOperationInput(request)
	if err := b.requireMutationAdmission(ctx, "provision"); err != nil {
		return fmt.Errorf("backend storage identity verification failed: %w", err)
	}
	unlockCommand := b.commandFence.Lock(req.LeaseUUID).Release
	defer unlockCommand()
	lifecycleCallbackURL, err := backend.ResolveLifecycleCallbackURL(
		req.CallbackURL, req.LifecycleCallbackURL,
	)
	if err != nil {
		return fmt.Errorf("%w: %w", backend.ErrValidation, err)
	}
	req.LifecycleCallbackURL = lifecycleCallbackURL
	if exactRetry, err := b.probeOperationIntent(req.LeaseUUID, req.CallbackURL); err != nil {
		return err
	} else if exactRetry {
		return nil
	}
	if err := b.ensureRestoreDestinationUnowned(req.LeaseUUID); err != nil {
		return err
	}
	// Bound the chain-supplied quantity BEFORE the reservation's ContainerIDs allocation
	// below. item.Quantity is a uint64→int cast at ingest, so a negative value signals an
	// overflowed cast; a total above maxLeaseQuantity would drive an unbounded pre-admission
	// allocation (~16 GB at the chain's 1e9 billing cap) or, if negative, panic the make().
	// Rejected synchronously as a validation error, before any state is reserved. (ENG-503)
	totalQuantity, err := backend.ValidateOperationQuantities(req.Items)
	if err != nil {
		return err
	}

	// Boundary normalization: auto-tag a single unnamed item with the default
	// service name so every downstream component (and the parser below) sees a
	// uniformly stack-shaped request. Rejects malformed mixed/multi-unnamed
	// inputs that were structurally invalid under the legacy contract too.
	//
	// Runs BEFORE the reservation because the reservation publishes this lease's
	// ownership claim, and a claim is a set of canonical volume names built from
	// item.ServiceName (canonicalVolumeName, restore.go). Reserving with
	// un-normalized items would claim fred-{lease}--0 while the provision goes on
	// to create fred-{lease}-app-0 — a claim that protects nothing (ENG-681).
	if err := req.normalizeItems(); err != nil {
		return err
	}

	logger := b.logger.With(
		"lease_uuid", req.LeaseUUID,
		"tenant", req.Tenant,
		"items", len(req.Items),
		"total_quantity", totalQuantity,
	)

	// Complete every pure validation before creating the durable acceptance
	// record. The intent is still committed before reservation cleanup, pool
	// allocation, Docker, volume, or actor side effects.
	profiles := make(map[string]SKUProfile)
	for _, item := range req.Items {
		if _, ok := profiles[item.SKU]; ok {
			continue
		}
		profile, err := b.cfg.GetSKUProfile(item.SKU)
		if err != nil {
			return fmt.Errorf("%w: %w", backend.ErrValidation, err)
		}
		profiles[item.SKU] = profile
	}
	resourceProfiles, err := b.snapshotResourceProfiles(req.Items, profiles)
	if err != nil {
		return fmt.Errorf("%w: snapshot resource profiles: %w", backend.ErrValidation, err)
	}
	_, err = resourceSnapshotMap(req.Items, resourceProfiles)
	if err != nil {
		return fmt.Errorf("%w: validate resource profiles: %w", backend.ErrValidation, err)
	}
	// Refuse a predecessor that records no runtime authority, or another
	// principal's, before asking its journal to authorize an exact historical
	// replay. New or changed payloads still require strict admission; only the
	// opaque result can bind a replay to Pending.
	if err := b.prepareProvisionPredecessor(req); err != nil {
		return err
	}
	manifestAdmission, err := b.operationSettlement.AdmitProvisionManifest(ctx, req.LeaseUUID, req.Tenant, req.ProviderUUID, req.Items, req.Payload)
	if err != nil {
		return err
	}
	req.Payload = manifestAdmission.Payload()
	stackManifest, err := manifestAdmission.Stack()
	if err != nil {
		return err
	}
	if isFlatPayload(req.Payload) {
		logger.Warn("manifest deprecation: tenant submitted flat single-service manifest; auto-wrapped as 1-service stack",
			"lease_uuid", req.LeaseUUID)
	}
	if err := manifest.ValidateStackAgainstItems(stackManifest, req.Items); err != nil {
		return fmt.Errorf("%w: %w", backend.ErrInvalidManifest, err)
	}
	if err := validateComposeServiceNames(req.Items); err != nil {
		return fmt.Errorf("%w: %w", backend.ErrInvalidManifest, err)
	}
	if err := manifest.ValidateNoFixedHostPorts(stackManifest); err != nil {
		return fmt.Errorf("%w: %w", backend.ErrInvalidManifest, err)
	}
	var healthCheckServices []string
	for svcName, svc := range stackManifest.Services {
		if err := shared.ValidateImage(svc.Image, b.cfg.AllowedRegistries); err != nil {
			return fmt.Errorf("%w: service %s: %w", backend.ErrValidation, svcName, err)
		}
		if svc.HasActiveHealthCheck() {
			healthCheckServices = append(healthCheckServices, svcName)
		}
	}
	slices.Sort(healthCheckServices)
	// Decide the exact label-level custom domains before the write-ahead
	// acceptance barrier. Desired items remain immutable operation input, while
	// effective items describe only admitted routes for exact crash recovery.
	desiredItems := slices.Clone(req.Items)
	ingress, err := b.admitIngressPlan(ctx, stackManifest, desiredItems)
	if err != nil {
		return fmt.Errorf("plan provision ingress: %w", err)
	}
	req.Items = ingress.effectiveItems()
	// Refusal must be representable before accepting a successor. A predecessor
	// that records no runtime authority cannot supply failure lineage after
	// Pending is written.
	prepared, err := b.prepareProvisionOperation(req, desiredItems, ingress, resourceProfiles, healthCheckServices, manifestAdmission)
	if err != nil {
		return err
	}

	// Bridge the durable acceptance row to a pinned reservation while excluding
	// recoverState's inventory/publication snapshot. While the intent is Pending
	// and no reservation pins the lease's capacity, recovery rebuilds the lease's
	// allocation from the intent, unpinned, and publishes a synthetic Provisioning
	// projection for a lease that has none. A refusal that settles after that
	// rebuild leaves the allocation in place, because a recovery reset keeps an
	// owner it can no longer represent (ENG-2259), and can leave the synthetic
	// projection published from authority that is already terminal. The claim
	// therefore lasts until the reservation pins the lease's capacity or the
	// refusal is settled, for a fresh candidate and a replacement alike; restore
	// holds its claim the same way. A later refusal re-enters the claim to release
	// the reservation and settle the refusal together, so slow predecessor
	// validation and the actor wait stay outside it.
	b.recoverySnapshotMu.RLock()
	recoveryBridgeHeld := true
	defer func() {
		if recoveryBridgeHeld {
			b.recoverySnapshotMu.RUnlock()
		}
	}()
	intent, proceed, err := prepared.begin()
	if err != nil {
		return err
	}
	if !proceed {
		// An exact request retry was already durably accepted or its completion
		// is pending delivery. Returning success is idempotent; starting another
		// worker would duplicate the substrate mutation.
		return nil
	}
	err = b.checkOperationReleaseCapacity(intent)
	if err != nil {
		return b.refuseOperationIntent(intent, fmt.Errorf(
			"%w: reserve provision success release: %w",
			backend.ErrInsufficientResources,
			err,
		))
	}

	// A fresh reservation publishes the canonical-volume ownership claim with
	// its complete topology and sizing. A failed predecessor remains intact until
	// its actor accepts the command and the Started executor replaces it.
	var oldProvision *provision
	var oldSnapshot recoveredProvision
	b.provisionsMu.Lock()
	if existing, exists := b.provisions[req.LeaseUUID]; exists {
		if existing.Status != backend.ProvisionStatusFailed {
			b.provisionsMu.Unlock()
			return b.refuseOperationIntent(intent,
				fmt.Errorf("%w: %s", backend.ErrAlreadyProvisioned, req.LeaseUUID))
		}
		// Keep the pointer solely as a generation/CAS token. Every value used
		// after dropping provisionsMu comes from this deep snapshot: actors and
		// cleanup paths intentionally mutate published provisions in place.
		oldSnapshot = recoveredFromProvision(existing)
		oldProvision = existing
	}
	if oldProvision == nil {
		candidate := recoveredProvision{ //exhaustruct:enforce
			ProvisionState: leasesm.ProvisionState{ //exhaustruct:enforce
				LeaseUUID:    req.LeaseUUID,
				Tenant:       req.Tenant,
				ProviderUUID: req.ProviderUUID,
				SKU:          "", // set by enrichReserved after validation
				Status:       backend.ProvisionStatusProvisioning,
				Quantity:     totalQuantity,
				CreatedAt:    time.Now(),
				FailCount:    0,
				LastError:    "",
				Reason:       "", // fresh reservation, no failure
				Message:      "",
				// Both routes are stored at reservation time so any failure or
				// deprovision racing the validation window resolves the correct
				// exact or observational capability from the map.
				CallbackURL:          req.CallbackURL,
				LifecycleCallbackURL: req.LifecycleCallbackURL,
				ActiveReleaseVersion: 0,
				ActiveOperationID:    shared.OperationID{},
				PendingOperation:     leasesm.PendingOperation{},
				Items:                slices.Clone(req.Items), // the ownership claim; see above
				ResourceProfiles:     shared.CloneSKUResourceSnapshot(resourceProfiles),
				ContainerIDs:         make([]string, 0, totalQuantity),
				StackManifest:        nil, // set by enrichReserved
				ServiceContainers:    nil,
				// A fresh reservation starts a fresh budget (ENG-799). A re-provision
				// of a Failed predecessor keeps that projection, and its budget.
				TerminalBudget: leasesm.TerminalBudget{},
			},
		}.materialize()
		b.provisions[req.LeaseUUID] = candidate
	}
	b.provisionsMu.Unlock()

	if oldProvision != nil {
		if oldSnapshot.Tenant != req.Tenant || oldSnapshot.ProviderUUID != req.ProviderUUID {
			return b.refuseOperationIntent(intent, fmt.Errorf(
				"failed provision predecessor belongs to a different tenant or provider",
			))
		}
		_, _, predecessorErr := resolvedProvisionAllocations(
			req.LeaseUUID, oldSnapshot.Items, oldSnapshot.ResourceProfiles,
		)
		if predecessorErr != nil {
			return b.refuseOperationIntent(intent, fmt.Errorf(
				"rebuild failed provision predecessor allocation: %w", predecessorErr,
			))
		}
	}
	// One atomic, claim-bound reservation covers both fresh and replacement
	// work. Its conservative envelope retains predecessor capacity until exact
	// terminal settlement; a hold or capacity refusal happens before predecessor
	// validation and any teardown.
	admission, err := b.operationSettlement.ReserveProvisionResources(b.pool, intent)
	if err != nil {
		if oldProvision == nil {
			b.removeProvision(req.LeaseUUID)
		}
		return b.refuseOperationIntent(intent, fmt.Errorf("%w: %w", backend.ErrInsufficientResources, err))
	}
	// The reservation now pins the lease's capacity, which a recovery reset
	// keeps, so recovery may observe the lease from here on.
	b.recoverySnapshotMu.RUnlock()
	recoveryBridgeHeld = false

	// refuseReservedProvision releases the reservation and settles the refusal
	// under one recovery claim: a recovery pass between the two would rebuild an
	// unpinned allocation from the still-Pending intent. A failed Abort means a
	// worker owns the admission, so the intent is kept for that worker's outcome.
	// A replacement has not crossed Started, so its failed predecessor and that
	// predecessor's allocation are unchanged. An actor that rejects the command
	// has already aborted the admission itself, so that path still leaves a gap
	// before the refusal settles (ENG-2261).
	refuseReservedProvision := func(cause error) error {
		b.recoverySnapshotMu.RLock()
		defer b.recoverySnapshotMu.RUnlock()
		if abortErr := admission.Abort(); abortErr != nil {
			return errors.Join(cause, abortErr)
		}
		if oldProvision == nil {
			b.removeProvision(req.LeaseUUID)
		}
		return b.refuseOperationIntent(intent, cause)
	}

	if oldProvision != nil {
		predecessorUnchanged := func() bool {
			b.provisionsMu.RLock()
			defer b.provisionsMu.RUnlock()
			return b.provisions[req.LeaseUUID] == oldProvision &&
				provisionMatchesRecovered(oldProvision, oldSnapshot)
		}
		// The predecessor projection and pool reservation remain authoritative while
		// its exact cohort is torn down. The candidate intent is already durable, so
		// any incomplete teardown becomes an outcome ambiguity: stop this backend and
		// let cold recovery validate the surviving subset against the predecessor
		// active Release before retrying. Volumes are deliberately kept for reuse.
		inventoryCtx, cancelInventory := b.recoveryDockerReadContext(context.WithoutCancel(ctx))
		containers, inventoryErr := b.listManagedContainersStrictForRecovery(inventoryCtx)
		if inventoryErr != nil {
			cancelInventory()
			return refuseReservedProvision(fmt.Errorf("inspect failed provision predecessor: %w", inventoryErr))
		}
		var active *shared.Release
		if b.releaseStore != nil {
			var releaseErr error
			active, releaseErr = b.releaseStore.LatestActive(req.LeaseUUID)
			if releaseErr != nil {
				cancelInventory()
				return refuseReservedProvision(fmt.Errorf("read failed provision predecessor release: %w", releaseErr))
			}
		}
		if activeIdentity, hasActiveIdentity := runtimeIdentityForRelease(active); hasActiveIdentity {
			oldLifecycleURL := oldSnapshot.LifecycleCallbackURL
			if activeIdentity.Class() == shared.ReleaseAuthorityLegacy {
				oldLifecycleURL, err = backend.ResolveLifecycleCallbackURL(
					oldSnapshot.CallbackURL, oldSnapshot.LifecycleCallbackURL,
				)
				if err != nil {
					cancelInventory()
					return refuseReservedProvision(fmt.Errorf(
						"validate failed provision predecessor callback pair: %w", err,
					))
				}
			}
			if activeIdentity.Tenant() != req.Tenant ||
				activeIdentity.ProviderUUID() != req.ProviderUUID ||
				oldSnapshot.Tenant != activeIdentity.Tenant() ||
				oldSnapshot.ProviderUUID != activeIdentity.ProviderUUID() ||
				oldSnapshot.CallbackURL != activeIdentity.CallbackURL() ||
				oldLifecycleURL != activeIdentity.LifecycleCallbackURL() {
				cancelInventory()
				return refuseReservedProvision(fmt.Errorf(
					"active provision predecessor identity differs from the live projection",
				))
			}
		}
		classification, classifyErr := b.classifyProvisionIntentSubstrate(
			inventoryCtx, intent, active, containers,
		)
		cancelInventory()
		if classifyErr != nil {
			return refuseReservedProvision(fmt.Errorf("validate failed provision predecessor: %w", classifyErr))
		}
		if classification.hasCurrent {
			// Abort the reservation rather than leave it pinned with no owner. The
			// intent stays Pending, so durable recovery rebuilds its envelope and
			// owns the outcome.
			cause := errors.New("candidate provision substrate exists before worker admission")
			if abortErr := admission.Abort(); abortErr != nil {
				cause = errors.Join(cause, abortErr)
			}
			return b.latchAmbiguousOperationOutcome("validate replacement provision predecessor", cause)
		}
		if !predecessorUnchanged() {
			return refuseReservedProvision(errors.New(
				"failed provision predecessor changed during read-only validation",
			))
		}
	}

	// Update the reservation with full details now that validation passed. Items
	// are NOT set here — the reservation already published them as this lease's
	// ownership claim (ENG-681).
	if oldProvision == nil {
		b.provisionsMu.Lock()
		if prov, ok := b.provisions[req.LeaseUUID]; ok {
			prov.enrichReserved(req.routingSKU(), stackManifest)
		}
		b.provisionsMu.Unlock()
	}

	// Hand off to the lease actor. The actor fires the SM transition,
	// acks accept/reject, and spawns the worker goroutine internally
	// (tracked by its workers barrier), so the actor's exit defers wait
	// on the worker's terminal sendTerminal before tearing the actor
	// down. The wait is bounded by workExitWaitTimeout; a truly wedged
	// worker is left as a zombie and recoverState reconciles on next
	// start.
	// Wait for the actor to fire evProvisionRequested on its SM. Only an
	// explicit rejection proves no worker exists and authorizes rollback. Once
	// enqueued, cancellation is an unknown outcome: preserve the intent,
	// reservation, and allocation for worker completion or startup recovery.
	//
	// An explicitly rejected fresh command releases its reservation. A rejected
	// replacement command has not crossed Started, so its failed predecessor and
	// allocation remain unchanged.
	acceptance, err := b.handoffProvisionAdmission(ctx, admission)
	switch acceptance {
	case asyncAcceptanceAccepted:
		return nil
	case asyncAcceptanceUnknown:
		return fmt.Errorf("provision acceptance is unknown; durable recovery retained: %s", err.Error())
	case asyncAcceptanceRejected:
		return refuseReservedProvision(err)
	default:
		return fmt.Errorf("invalid provision acceptance state %d", acceptance)
	}
}

// volumeOwnerEntry caches the detected UID/GID for an image's VOLUME directories.
type volumeOwnerEntry struct {
	UID int
	GID int
}

// detectVolumeOwnerCached returns the detected volume owner for an image,
// using the cache keyed by image ID. On error, logs a warning and returns
// (0, 0) without caching so the next call retries (transient errors
// self-heal); detected is then false. Successful results are cached
// permanently since image IDs are immutable content-addressable digests.
func (b *Backend) detectVolumeOwnerCached(mutations *storageMutations, ctx context.Context, imageName imageexec.Image, volumePaths []string) (uid, gid int, detected bool) {
	if v, ok := b.volumeOwnerCache.Load(imageName.ID()); ok {
		if entry, ok := v.(volumeOwnerEntry); ok {
			return entry.UID, entry.GID, true
		}
	}

	detectedUID, detectedGID, err := mutations.detectVolumeOwner(ctx, imageName, volumePaths)
	if err != nil {
		b.logger.Warn("failed to detect volume owner, defaulting to root (not cached)",
			"image", imageName.Reference(), "error", err)
		return 0, 0, false
	}

	b.volumeOwnerCache.Store(imageName.ID(), volumeOwnerEntry{UID: detectedUID, GID: detectedGID})
	return detectedUID, detectedGID, true
}

// detectWritablePathsCached reuses detection only for the same immutable image
// and runtime UID. Errors remain uncached so the next setup can retry;
// detected is then false.
func (b *Backend) detectWritablePathsCached(mutations *storageMutations, ctx context.Context, detection writablePathDetection) (paths []string, detected bool) {
	if paths, found := b.writablePathCache.load(detection); found {
		return paths, true
	}

	paths, err := mutations.detectWritablePaths(ctx, detection)
	if err != nil {
		b.logger.Warn("failed to detect writable paths, skipping (not cached)",
			"image", detection.image.Reference(), "error", err)
		return nil, false
	}

	b.writablePathCache.store(detection, paths)
	return paths, true
}

// imageSetup holds the results of image inspection needed for container creation.
type imageSetup struct {
	Image         imageexec.Image // admitted image shared by helpers and workload execution
	Volumes       []string        // sorted VOLUME paths declared by the image
	ContainerUser string          // numeric "uid:gid" or "" for root
	VolumeUID     int             // UID for volume ownership
	VolumeGID     int             // GID for volume ownership
	WritablePaths []string        // auto-detected writable paths for non-root images
	// Degradations records each detection that failed and fell back (root
	// volume ownership, or no writable-path mounts). The launch is then
	// degraded: a startup failure after it never counts (ENG-1125).
	Degradations launchDegradations
}

// setupAdmittedImage resolves users and writable paths only after the complete
// lease image/mount plan has passed its resource budget.
func (b *Backend) setupAdmittedImage(mutations *storageMutations, ctx context.Context, preparation admittedImageSetup) (*imageSetup, error) {
	admitted, manifestUser := preparation.image, preparation.user
	volumes := admitted.Volumes()
	result := &imageSetup{Image: admitted, Volumes: volumes}

	if manifestUser != "" || admitted.User() != "" {
		uid, gid, resolveErr := mutations.resolveImageUser(ctx, admitted, manifestUser)
		if resolveErr != nil {
			return nil, fmt.Errorf("image user resolution failed: %w", resolveErr)
		}
		result.VolumeUID = uid
		result.VolumeGID = gid
		if uid != 0 || gid != 0 {
			result.ContainerUser = fmt.Sprintf("%d:%d", uid, gid)
		}
	} else if len(volumes) > 0 {
		// No explicit user set — auto-detect from VOLUME directory ownership.
		// Images like mongo/postgres pre-chown their VOLUME dirs during build;
		// detecting the owner lets us pre-chown host volumes and run as that
		// user, bypassing the entrypoint's chown+gosu (which requires
		// CAP_CHOWN that we drop).
		uid, gid, detected := b.detectVolumeOwnerCached(mutations, ctx, admitted, volumes)
		if !detected {
			result.Degradations.add(launchVolumeOwnerUndetected)
		}
		if uid != 0 || gid != 0 {
			result.VolumeUID = uid
			result.VolumeGID = gid
			result.ContainerUser = fmt.Sprintf("%d:%d", uid, gid)
		}
	}

	// Scan for writable paths owned by the container user (or any non-root
	// user for root images). Images like grafana/grafana (non-root, no VOLUMEs)
	// chown /var/lib/grafana during build; images like neo4j (root, has VOLUMEs)
	// chown /var/lib/neo4j to a service user. These paths get bind mounts from
	// managed volumes so the container has image content on a read-only rootfs.
	// Skipped when ReadonlyRootfs is disabled since the detection creates a temp
	// container and the results are only used for writable path mounting.
	if b.cfg.IsReadonlyRootfs() {
		detection := newWritablePathDetection(admitted, result.VolumeUID)
		paths, detected := b.detectWritablePathsCached(mutations, ctx, detection)
		if !detected {
			result.Degradations.add(launchWritablePathsUndetected)
		}
		result.WritablePaths = filterSubpaths(paths, result.Volumes)
	}

	return result, nil
}

// filterSubpaths removes candidates that are equal to or children of any parent path.
// This prevents writable paths from overlapping with VOLUME bind mounts
// (e.g., /data/transactions is a subtree of /data).
func filterSubpaths(candidates, parents []string) []string {
	if len(candidates) == 0 || len(parents) == 0 {
		return candidates
	}
	var result []string
	for _, c := range candidates {
		covered := false
		for _, p := range parents {
			if c == p || strings.HasPrefix(c, p+"/") {
				covered = true
				break
			}
		}
		if !covered {
			result = append(result, c)
		}
	}
	return result
}

// buildStatefulVolumeBinds creates subdirectories for each image VOLUME path
// under hostPath, owned by uid:gid (the identity the container runs as), and
// returns bind mount mappings. Returns an error if any VOLUME path cannot be
// sanitized (unsupported path format) or chowned.
func buildStatefulVolumeBindsContext(ctx context.Context, hostPath string, imageVolumes []string, uid, gid int) (map[string]string, error) {
	binds := make(map[string]string, len(imageVolumes))
	if len(imageVolumes) == 0 {
		return binds, nil
	}
	// Confine every subdir operation to the volume root. A tenant with a
	// read-write stateful volume can plant a symlink inside it on one deploy
	// (e.g. `data -> /`), then on a later deploy declare a VOLUME whose path
	// traverses that symlink. sanitizeVolumePath validates only the *string*, so
	// raw os.MkdirAll/os.Chown would follow the on-disk symlink and escape the
	// volume root — bind-mounting or chowning arbitrary host paths (host "/",
	// another tenant's volume) into the container. os.Root refuses to traverse
	// any symlinked component that escapes the root, so creation fails closed.
	// Mirrors the ENG-430 tar-extraction hardening. See ENG-539.
	//
	// That covers ESCAPING symlinks only. os.Root is escape-safe, not
	// symlink-free: it permits — and MkdirAll deliberately succeeds on — a leaf
	// symlink that resolves INSIDE the root, so the leaf-symlink check below is
	// a second, separate guard, not a restatement of this one. See ENG-795.
	root, err := os.OpenRoot(hostPath)
	if err != nil {
		return nil, fmt.Errorf("open volume root %q: %w", hostPath, err)
	}
	defer func() { _ = root.Close() }()

	for _, volPath := range imageVolumes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sanitized := sanitizeVolumePath(volPath)
		if sanitized == "" {
			return nil, fmt.Errorf("image declares unsupported VOLUME path %q", volPath)
		}
		// Reserve the _wp directory for writable-path scaffolding. A declared VOLUME
		// that sanitizes to _wp (e.g. VOLUME /_wp) or nests under it would place
		// STATEFUL data under the volume root's _wp subtree, which isWritablePathOnly
		// (retention_writable_path.go) would then misclassify as ephemeral scaffolding
		// and DESTROY at close — silent tenant data loss. Fail closed at provision.
		if sanitized == writablePathSubdir || strings.HasPrefix(sanitized, writablePathSubdir+"/") {
			return nil, fmt.Errorf("image declares VOLUME %q that collides with the reserved writable-path directory %q", volPath, writablePathSubdir)
		}
		// Never call root.MkdirAll on a multi-component tenant volume path:
		// os.Root's MkdirAll mirrors os.MkdirAll and returns nil when an
		// intermediate or leaf component is an in-scope symlink resolving to a
		// directory within the root. The bind Source emitted below is the raw
		// joined string, which Docker resolves host-side (runc trusts the mount
		// source and lets the kernel follow it), so a symlinked component
		// silently redirects the mount to whatever the link names. A tenant that
		// planted `{root}/data/x -> ".."` on an earlier deploy and then declares
		// VOLUME /data/x or VOLUME /data/x/_wp would get its volume root or
		// reserved `_wp` directory mounted read-write and chowned.
		//
		// Descend one bare component at a time inside root: current.Lstat(part)
		// rejects any symlink (escaping or in-root, intermediate or leaf) and any
		// non-directory before current.OpenRoot(part) descends (OpenRoot itself
		// confines traversal to root but follows in-root symlinks, so the Lstat
		// guard is what refuses them). Lchown the bare leaf on its verified parent
		// handle. Always chown, root included: production runs the backend as a
		// non-root service account, so skipping chown for uid 0 left a root
		// container (all capabilities dropped) unable to write its own 0700 VOLUME
		// (ENG-2091, ENG-795, CVE-2026-32282).
		//
		// The complete launch workflow retains physical-volume exclusion from
		// writer retirement through Docker Start. Its durable launch journal
		// rejects outstanding ambiguous requests before issuing this capability,
		// so an old tenant cannot exchange this path after validation (ENG-797).
		if err := ensureAndChownRealDir(ctx, root, hostPath, sanitized, uid, gid); err != nil {
			return nil, err
		}
		binds[filepath.Join(hostPath, sanitized)] = volPath
	}
	return binds, nil
}

// ensureAndChownRealDir walks sanitized one bare component at a time inside
// root using verified *os.Root handles (O(1) open FDs, O(depth) lookups),
// checking ctx between components, creating each missing component with
// current.Mkdir, verifying every component is a real directory via Lstat, and
// Lchowning the bare leaf on its verified parent handle.
func ensureAndChownRealDir(ctx context.Context, root *os.Root, hostPath, sanitized string, uid, gid int) error {
	fullPath := filepath.Join(hostPath, sanitized)
	current := root
	var closeCurrent func()
	defer func() {
		if closeCurrent != nil {
			closeCurrent()
		}
	}()

	parts := strings.Split(sanitized, "/")
	for i, part := range parts {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("volume subdir %q: %w", fullPath, err)
		}
		info, err := current.Lstat(part)
		if errors.Is(err, fs.ErrNotExist) {
			if mkErr := current.Mkdir(part, 0o700); mkErr != nil && !errors.Is(mkErr, fs.ErrExist) {
				return fmt.Errorf("volume subdir %q: %w", fullPath, mkErr)
			}
			info, err = current.Lstat(part)
		}
		if err != nil {
			return fmt.Errorf("resolve volume subdir %q: %w", fullPath, err)
		}
		if info.Mode()&fs.ModeSymlink != 0 {
			volumeBindSymlinkRejectedTotal.Inc()
			return fmt.Errorf("volume subdir %q resolves through a symlink", fullPath)
		}
		if !info.IsDir() {
			return fmt.Errorf("volume subdir %q: component %q is not a directory", fullPath, part)
		}
		if i == len(parts)-1 {
			if err := current.Lchown(part, uid, gid); err != nil {
				return fmt.Errorf("chown volume subdir %q: %w", fullPath, err)
			}
			return nil
		}
		next, err := current.OpenRoot(part)
		if err != nil {
			return fmt.Errorf("descend volume subdir %q: %w", fullPath, err)
		}
		if closeCurrent != nil {
			closeCurrent()
		}
		current = next
		closeCurrent = func() { _ = next.Close() }
	}
	return nil
}

// writablePathSubdir is the single fixed subdirectory inside a managed volume
// that holds writable-path scaffolding (image content seeded for auto-detected
// writable paths under a read-only rootfs). It is the on-disk discriminator for
// a writable-path-only volume: such a volume contains only this subtree and no
// declared-VOLUME (stateful) subdirs. Its content is wiped+reseeded from the
// image on every deploy including restore (ENG-367 contract), so it is ephemeral
// by construction. See isWritablePathOnly (retention_writable_path.go) for the
// close-time reclaim decision (ENG-406).
const writablePathSubdir = volumetree.WritablePaths

// setupWritablePathBinds extracts image content for writable paths into
// a managed volume subdirectory and returns a bind map for container creation.
// Extraction failures are logged but don't fail the overall operation;
// paths that fail are simply omitted from the bind map.
func (b *Backend) setupWritablePathBinds(volume launchVolume, ctx context.Context, image imageexec.Image, writablePaths []string, maxBytes, maxEntries int64) map[string]string {
	binds, _ := b.seedWritablePathBinds(volume, ctx, image, writablePaths, maxBytes, maxEntries)
	return binds
}

// seedWritablePathBinds is setupWritablePathBinds that also reports what it
// skipped. A skipped path leaves the workload on its tmpfs fallback without
// the image's content there, and stale content may survive a failed cleanup;
// either degrades the launch, so a startup failure after it never counts
// (ENG-1125). The empty set means every writable path was seeded afresh.
func (b *Backend) seedWritablePathBinds(volume launchVolume, ctx context.Context, image imageexec.Image, writablePaths []string, maxBytes, maxEntries int64) (binds map[string]string, skipped launchDegradations) {
	if len(writablePaths) == 0 {
		return nil, skipped
	}
	hostVolumePath, err := volume.rootPath()
	if err != nil {
		b.logger.Warn("writable path volume authority is unavailable", "error", err)
		skipped.add(launchWritableVolumeUnavailable)
		return nil, skipped
	}

	wpDir := filepath.Join(hostVolumePath, writablePathSubdir)
	// Remove stale content from prior extractions so files deleted
	// in a newer image don't persist.
	if err := volume.removeWritablePaths(ctx); err != nil {
		b.logger.Warn("failed to clean up old writable path content, extraction may contain stale files",
			"path", wpDir, "error", err)
		skipped.add(launchWritablePathsStale)
	}
	failures, authErr := volume.extractImageContent(ctx, image, writablePaths, maxBytes, maxEntries)
	if authErr != nil {
		b.logger.Warn("failed to authorize writable path extraction", "error", authErr)
		skipped.add(launchWritablePathsUnseeded)
		return nil, skipped
	}

	// The bind Source below is mounted read-write into the container and Docker
	// resolves it host-side. Docker's CopyFromContainer does NOT follow a
	// final-component symlink, so a symlink writable path would extract to a symlink
	// Source that redirects the mount outside the volume (host escape). Detection
	// only yields real-directory writable paths today, but confine the Source to
	// wpDir here so the bind path is self-defending regardless. See ENG-543.
	wpRoot, rootErr := os.OpenRoot(wpDir)
	if rootErr != nil && !errors.Is(rootErr, fs.ErrNotExist) {
		// An unexpected failure opening the _wp root (permission, I/O, not-a-dir)
		// means the confinement checks below cannot run. Fail closed: seed nothing
		// rather than mount an unvalidated (possibly symlinked) Source. ErrNotExist
		// is safe — nothing was extracted, so no Source exists to be a symlink.
		b.logger.Warn("cannot open writable-path root for confinement checks; skipping all writable-path binds",
			"path", wpDir, "image", image.Reference(), "error", rootErr)
		skipped.add(launchWritablePathsUnseeded)
		return nil, skipped
	}
	if wpRoot != nil {
		defer func() { _ = wpRoot.Close() }()
	}

	binds = make(map[string]string, len(writablePaths))
	for _, wp := range writablePaths {
		if failures != nil {
			if pathErr, ok := failures[wp]; ok {
				b.logger.Warn("failed to extract writable path content",
					"path", wp, "image", image.Reference(), "error", pathErr)
				skipped.add(launchWritablePathsUnseeded)
				continue
			}
		}
		sanitized := sanitizeVolumePath(wp)
		if sanitized == "" {
			b.logger.Warn("writable path rejected by sanitization", "path", wp, "image", image.Reference())
			skipped.add(launchWritablePathsUnseeded)
			continue
		}
		if wpRoot != nil {
			// os.Root refuses to traverse a symlinked component that escapes wpDir
			// (surfaced as a non-ErrNotExist error), and Lstat flags a symlinked
			// leaf. Either way the Source is unsafe to bind: skip it (best-effort —
			// the writable path is simply not seeded, matching the extraction-failure
			// contract).
			switch info, lerr := wpRoot.Lstat(sanitized); {
			case lerr == nil && info.Mode()&fs.ModeSymlink != 0:
				b.logger.Warn("writable-path bind source is a symlink; skipping to prevent host escape",
					"path", wp, "image", image.Reference())
				skipped.add(launchWritablePathsUnseeded)
				continue
			case lerr != nil && !errors.Is(lerr, fs.ErrNotExist):
				b.logger.Warn("writable-path bind source failed confinement check; skipping",
					"path", wp, "image", image.Reference(), "error", lerr)
				skipped.add(launchWritablePathsUnseeded)
				continue
			}
		}
		binds[filepath.Join(wpDir, sanitized)] = wp
	}

	return binds, skipped
}

// setupVolBinds creates volume bind mounts for all services/instances of a stack.
// It returns the volume binds map, a list of newly created volume IDs, and any fatal error.
// Non-fatal failures (writable-path-only volume creation) are logged as warnings.
func (b *Backend) setupVolBinds(
	mutations *quiescedVolumes,
	ctx context.Context,
	leaseUUID string,
	items []backend.LeaseItem,
	resourceProfiles []shared.SKUResourceSnapshot,
	imageSetups map[string]*imageSetup,
	logger *slog.Logger,
) (map[string]map[int]serviceVolBinds, []string, error) {
	if err := mutations.requireActive(); err != nil {
		return nil, nil, err
	}
	if leaseUUID != mutations.mutations.leaseUUID {
		return nil, nil, errors.New("volume preparation differs from its launch subject")
	}
	resourcesBySKU, err := resourceSnapshotMap(items, resourceProfiles)
	if err != nil {
		return nil, nil, fmt.Errorf("validate volume resource profiles: %w", err)
	}
	volBinds := make(map[string]map[int]serviceVolBinds)
	var createdVolumeIDs []string

	for _, item := range items {
		svcName := item.ServiceName
		resources := resourcesBySKU[item.SKU]
		profile := resources.Profile()
		imgSetup := imageSetups[svcName]

		for i := range item.Quantity {
			needsStatefulVolume := profile.DiskMB > 0 && len(imgSetup.Volumes) > 0
			needsWritableVolume := len(imgSetup.WritablePaths) > 0

			if needsStatefulVolume || needsWritableVolume {
				volumeID := canonicalVolumeName(leaseUUID, svcName, i)
				sizeMB := profile.DiskMB
				if sizeMB <= 0 {
					sizeMB = resources.ScratchDiskMB
				}
				volume, volErr := mutations.lookup(volumeID)
				if volErr != nil {
					if needsStatefulVolume {
						return nil, createdVolumeIDs, fmt.Errorf("volume creation failed (service %s, instance %d): %w", svcName, i, volErr)
					}
					logger.Warn("writable path content seeding unavailable (volume creation failed)", "service", svcName, "error", volErr)
					mutations.degradations.add(launchWritableVolumeUnavailable)
					continue
				}
				if volume.wasCreated() {
					createdVolumeIDs = append(createdVolumeIDs, volumeID)
				}
				binds := serviceVolBinds{}
				if needsStatefulVolume {
					var buildErr error
					binds.StatefulBinds, buildErr = volume.prepareStatefulVolumeBinds(ctx, imgSetup.Volumes, imgSetup.VolumeUID, imgSetup.VolumeGID)
					if buildErr != nil {
						return nil, createdVolumeIDs, fmt.Errorf("volume setup failed (service %s, instance %d): %w", svcName, i, buildErr)
					}
				}
				if needsWritableVolume {
					var skipped launchDegradations
					binds.WritableBinds, skipped = b.seedWritablePathBinds(volume, ctx, imgSetup.Image, imgSetup.WritablePaths, sizeMB*1024*1024, inodeHardLimit(sizeMB, b.cfg.GetMinAvgFileBytes()))
					// What seeding skipped degrades the launch (ENG-1125).
					mutations.degradations.addAll(skipped)
				}
				if volBinds[svcName] == nil {
					volBinds[svcName] = make(map[int]serviceVolBinds)
				}
				volBinds[svcName][i] = binds
			}
		}
	}
	return volBinds, createdVolumeIDs, nil
}

// physicalOperationError keeps callback-safe diagnostics attached to a typed
// Refused result without granting any terminal settlement authority.
type physicalOperationError struct {
	callback string
	reason   backend.Reason
	cause    error
}

func (e *physicalOperationError) Error() string { return e.cause.Error() }
func (e *physicalOperationError) Unwrap() error { return e.cause }

// doProvisionPhysical is the construction-bound physical handler used by the
// operation settlement. It never writes release/callback state; the exhaustive
// classifier mints evidence and the actor-facing handler consumes that evidence
// through CommitOperationSuccess/Failure after this function returns.
//
// A container that positively fails startup after a settled launch exchange
// ends the attempt definitely (ENG-1125): once the execution's session accepted
// the finding and the rollback's storage precondition held, the attempt is
// rolled back exactly and the workflow reports the accepted finding with a nil
// error. Every other failure returns its error, which leaves the attempt
// Ambiguous for recovery once any effect was entered.
func (b *Backend) doProvisionPhysical(
	mutations *storageMutations,
	ctx context.Context,
	req backend.ProvisionRequest,
	stack *manifest.StackManifest,
	resourceProfiles []shared.SKUResourceSnapshot,
	logger *slog.Logger,
) (finding acceptedStartupFailure, errRet error) {
	if mutations == nil {
		return acceptedStartupFailure{}, errors.New("started provision mutation capability is required")
	}
	// Refuse before tearing down a failed predecessor or preparing anything.
	if err := mutations.requireTenantSeccomp(); err != nil {
		return acceptedStartupFailure{}, err
	}
	if err := b.prepareProvisionProjection(mutations, ctx, req, stack, resourceProfiles, logger); err != nil {
		return acceptedStartupFailure{}, err
	}
	profiles, profileErr := resourceProfileMap(req.Items, resourceProfiles)
	if profileErr != nil {
		return acceptedStartupFailure{}, &physicalOperationError{callback: "validate resource profiles", reason: backend.ReasonInternal,
			cause: fmt.Errorf("validate provision resource profiles: %w", profileErr)}
	}
	// failure is the attempt's failure with its curated surface, authored at the
	// failure site (ENG-508). No site inherits another's reason: an unset
	// surface is Internal, and only an observed exit is ContainerExited.
	var failure *physicalOperationError
	// launch is the receipt that every Compose Create and Start got a final
	// daemon response and the launch journal settled, whether the exchange
	// launched everything or was rejected: no container of this attempt can
	// still appear late.
	var launch settledLaunch
	provisionStart := time.Now()
	projectName := composeProjectName(req.LeaseUUID)
	defer func() {
		provisionDurationSeconds.Observe(time.Since(provisionStart).Seconds())
		if settled, found := finding.Finding(); found {
			// Rolled back exactly; the classifier decides whether it is definite.
			logger.Error("stack provision failed during startup and was rolled back",
				"lease_uuid", req.LeaseUUID, "container_id", leasesm.ShortID(settled.state.container.id))
			provisionOutcomes.failure.Inc()
			updateResourceMetrics(b.pool.Stats())
			return
		}
		if failure == nil {
			provisionOutcomes.success.Inc()
			if b.diagnosticsStore != nil {
				if delErr := b.diagnosticsStore.Delete(req.LeaseUUID); delErr != nil {
					b.logger.Warn("failed to remove stale diagnostic entry", "lease", req.LeaseUUID, "error", delErr)
				}
			}
			updateResourceMetrics(b.pool.Stats())
			return
		}
		logger.Error("stack provision failed", "lease_uuid", req.LeaseUUID, "error", failure)
		provisionOutcomes.failure.Inc()
		errRet = errors.Join(failure, errRet)
		if mutations.effectEntered() && !launch.boundTo(mutations) {
			// Once any tenant Step was entered, a same-turn cleanup cannot prove a
			// remote call will not land late. Container cleanup is best effort only;
			// volumes are deliberately untouched. A late Compose/Create may still
			// publish a container which mounts them, so only the recovery executor's
			// repeated exact-inventory protocol may destroy operation-owned volumes.
			// Preserve the intent and pool authority for that recovery.
			cleanupCtx, cleanupCancel := context.WithTimeout(b.stopCtx, 30*time.Second)
			defer cleanupCancel()
			errRet = errors.Join(errRet, b.cleanupFailedOperationTargets(cleanupCtx, mutations, mutations.operationSubject, failure))
		}
		// After a settled launch exchange, launched or rejected, an attempt that
		// is not definite keeps its cohort as it is. A container that exited or
		// is unhealthy is positive evidence, and a partial cohort cannot become
		// Ready: recovery settles the operation from either in one pass, while
		// removing it would leave only an empty inventory, which recovery must
		// wait out to the operation's deadline. The outer failure observer still
		// captures its logs and this attempt's curated surface.
		updateResourceMetrics(b.pool.Stats())
	}()

	if ctx.Err() != nil {
		logger.Warn("provisioning canceled before start", "error", ctx.Err())
		failure = &physicalOperationError{callback: "provisioning canceled", reason: backend.ReasonInternal,
			cause: fmt.Errorf("provisioning canceled: %w", ctx.Err())}
		return
	}

	// Pull each unique image (deduplicated across services).
	pulledImages := make(map[string]bool)
	for svcName, svc := range stack.Services {
		if pulledImages[svc.Image] {
			continue
		}
		logger.Info("pulling image", "service", svcName, "image", svc.Image)
		pullStart := time.Now()
		if err := mutations.pullImage(ctx, svc.Image, b.cfg.ImagePullTimeout); err != nil {
			logger.Error("failed to pull image", "service", svcName, "error", err)
			failure = &physicalOperationError{callback: backend.MsgImagePullFailed, reason: backend.ReasonImagePullFailed,
				cause: fmt.Errorf("image pull failed for service %s: %w", svcName, err)}
			return
		}
		imagePullDurationSeconds.Observe(time.Since(pullStart).Seconds())
		pulledImages[svc.Image] = true
	}

	// The lease's own network, created or verified as this lease's on this
	// backend, before any image-setup Step: a same-named network Fred does not
	// own then refuses the provision as a definite backend failure, with no
	// substrate effect to recover.
	var leaseNetwork leaseNetworkAuthority
	if b.cfg.IsNetworkIsolation() {
		var netErr error
		if leaseNetwork, netErr = mutations.ensureLeaseNetwork(ctx); netErr != nil {
			logger.Error("lease network setup failed", "error", netErr)
			failure = &physicalOperationError{callback: "lease network setup failed", reason: backend.ReasonInternal, cause: netErr}
			return
		}
	}

	// Per-service image setup (inspect, user resolution, writable paths).
	imageSetups, setupErr := b.inspectImagesForSetup(mutations, ctx, stack, req.Items)
	if setupErr != nil {
		logger.Error("image setup failed", "error", setupErr)
		failure = &physicalOperationError{callback: "image inspect failed", reason: backend.ReasonInternal, cause: setupErr}
		return
	}

	// Pre-create volumes and build volume binds per service/instance.
	b.provisionsMu.RLock()
	failCount := 0
	if prov, ok := b.provisions[req.LeaseUUID]; ok {
		failCount = prov.FailCount
	}
	b.provisionsMu.RUnlock()

	// Build Compose project and bring it up.
	params := composeProjectParams{
		LeaseUUID:            req.LeaseUUID,
		Tenant:               req.Tenant,
		ProviderUUID:         req.ProviderUUID,
		CallbackURL:          req.CallbackURL,
		LifecycleCallbackURL: req.LifecycleCallbackURL,
		BackendName:          b.cfg.Name,
		FailCount:            failCount,
		Stack:                stack,
		Items:                req.Items,
		Profiles:             profiles,
		ImageSetups:          imageSetups,
		Network:              leaseNetwork,
		Cfg:                  &b.cfg,
		Ingress:              b.cfg.Ingress,
	}

	logger.Info("compose up", "project", projectName, "services", len(stack.Services))
	settled, upErr := b.launchCompose(ctx, mutations, params, resourceProfiles, composeUpOpts{})
	if !settled.boundTo(mutations) {
		if upErr == nil {
			upErr = errors.New("launch returned no settled receipt")
		}
		failure = launchRejectedFailure(upErr)
		return
	}
	// The exchange settled, so its cohort is kept from here on whatever the
	// outcome. A rejected exchange (upErr) is decided by what its containers
	// show, never by Compose's error text.
	launch = settled

	// Discover container IDs via Compose PS.
	containers, psErr := b.compose.PS(ctx, projectName)
	if psErr != nil {
		failure = &physicalOperationError{callback: "container creation failed", reason: backend.ReasonInternal,
			cause: errors.Join(upErr, fmt.Errorf("compose ps failed: %w", psErr))}
		return
	}

	containerIDs, serviceContainers, mapErr := mapComposeContainers(containers, req.Items)
	if mapErr != nil {
		failure = &physicalOperationError{callback: "container creation failed", reason: backend.ReasonInternal,
			cause: errors.Join(upErr, fmt.Errorf("map compose ps cohort: %w", mapErr))}
		return
	}
	cohortShape := exactServiceContainerCohort
	if launch.rejected() {
		// A rejected exchange may have created only part of the cohort.
		cohortShape = partialServiceContainerCohort
	}
	if !cohortShape(req.Items, containerIDs, serviceContainers) {
		failure = &physicalOperationError{callback: "container creation failed", reason: backend.ReasonInternal,
			cause: errors.Join(upErr, errors.New("compose ps returned an unexpected or duplicate provision cohort"))}
		return
	}

	// Observe the whole cohort's startup, each service under its own contract.
	cohort, cohortErr := newStartupCohort(stack, serviceContainers)
	if cohortErr != nil {
		failure = startupUnverifiedFailure(errors.Join(upErr, cohortErr))
		return
	}
	var observation startupObservation
	if launch.rejected() {
		observation = b.observeRejectedLaunch(ctx, mutations, launch, cohort, upErr, logger)
	} else {
		observation = b.observeStartup(ctx, mutations, launch, cohort, logger)
	}
	switch observation.kind {
	case startupObservedReady:
	case startupObservedFailure:
		accepted, conclusionErr := b.concludeStartupFailure(ctx, mutations, observation.failure, logger)
		if conclusionErr != nil {
			failure, errRet = observation.failure.state.surface, conclusionErr
			return
		}
		finding = accepted
		return
	default:
		failure = observation.unverified
		return
	}

	logger.Info("all stack containers provisioned and verified", "count", len(containerIDs), "services", len(stack.Services))
	return
}

func (b *Backend) prepareProvisionProjection(
	mutations *storageMutations,
	ctx context.Context,
	req backend.ProvisionRequest,
	stack *manifest.StackManifest,
	profiles []shared.SKUResourceSnapshot,
	logger *slog.Logger,
) error {
	if mutations.predecessor == nil {
		return nil
	}
	b.provisionsMu.RLock()
	current := b.provisions[req.LeaseUUID]
	if current == nil || current.Tenant != req.Tenant || current.ProviderUUID != req.ProviderUUID {
		b.provisionsMu.RUnlock()
		return errors.New("failed provision predecessor projection changed before Started execution")
	}
	previous := recoveredFromProvision(current)
	recorded := slices.Clone(current.ContainerIDs)
	b.provisionsMu.RUnlock()
	remaining, err := b.teardownLeaseContainersWith(
		mutations, ctx, req.LeaseUUID, recorded, 10*time.Second,
		teardownOpProvisionCleanup, logger,
	)
	if err != nil || len(remaining) != 0 {
		return fmt.Errorf("teardown failed provision predecessor: %w",
			errors.Join(err, fmt.Errorf("%d container(s) may remain", len(remaining))))
	}
	b.provisionsMu.Lock()
	defer b.provisionsMu.Unlock()
	current = b.provisions[req.LeaseUUID]
	if current == nil || current.Tenant != previous.Tenant || current.ProviderUUID != previous.ProviderUUID {
		return errors.New("failed predecessor projection changed during Started teardown")
	}
	current.SKU = req.Items[0].SKU
	if quantity, quantityErr := backend.ValidateOperationQuantities(req.Items); quantityErr == nil {
		current.Quantity = quantity
	}
	current.Items = slices.Clone(req.Items)
	current.ResourceProfiles = shared.CloneSKUResourceSnapshot(profiles)
	current.StackManifest = stack
	current.CallbackURL = req.CallbackURL
	current.LifecycleCallbackURL = req.LifecycleCallbackURL
	current.ContainerIDs = nil
	current.ServiceContainers = nil
	return nil
}

// partialServiceContainerCohort accepts the cohort a rejected launch exchange
// may leave (ENG-1125): a non-empty part of the expected cohort, every service
// within its quantity, and no empty or duplicate container ID.
func partialServiceContainerCohort(
	items []backend.LeaseItem,
	containerIDs []string,
	serviceContainers map[string][]string,
) bool {
	quantities := make(map[string]int, len(items))
	for _, item := range items {
		quantities[item.ServiceName] = item.Quantity
	}
	seen := make(map[string]struct{}, len(containerIDs))
	for service, ids := range serviceContainers {
		quantity, declared := quantities[service]
		if !declared || len(ids) > quantity {
			return false
		}
		for _, id := range ids {
			if _, duplicate := seen[id]; id == "" || duplicate {
				return false
			}
			seen[id] = struct{}{}
		}
	}
	return len(seen) != 0 && len(seen) == len(containerIDs)
}

// mapComposeContainers maps Compose PS output to containerIDs and logical
// service names using the exact keys produced by composeServiceName. Prefix
// parsing is deliberately forbidden: a valid service named "web-01" is not an
// instance of a scaled "web" service.
func mapComposeContainers(containers []composeContainerSummary, items []backend.LeaseItem) ([]string, map[string][]string, error) {
	logicalNames, err := composeServiceLogicalNames(items)
	if err != nil {
		return nil, nil, fmt.Errorf("derive Compose service keys: %w", err)
	}

	var containerIDs []string
	serviceContainers := make(map[string][]string)

	for _, c := range containers {
		containerIDs = append(containerIDs, c.ID)
		logicalName, exists := logicalNames[c.Service]
		if !exists {
			return containerIDs, serviceContainers, fmt.Errorf(
				"compose ps returned unknown service key %q",
				c.Service,
			)
		}
		serviceContainers[logicalName] = append(serviceContainers[logicalName], c.ID)
	}
	return containerIDs, serviceContainers, nil
}
