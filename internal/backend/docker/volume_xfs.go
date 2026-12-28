package docker

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/fstree"
)

// projectIDFile is the marker file written inside each volume directory
// to record the assigned XFS project ID. This allows the active ID map
// to be rebuilt after a restart and avoids re-deriving via CRC32 (which
// could silently collide with another volume).
const (
	projectIDFile      = volumetree.ProjectMarker
	xfsStagePrefix     = ".fred-xfs-stage-"
	xfsTombstonePrefix = ".fred-xfs-delete-"
)

// inodeHardFloor is the minimum XFS inode hard limit applied to any volume,
// regardless of how small its block quota is. It keeps small/ephemeral volumes
// (e.g. the 64 MB writable-path-only fallback) from a starved inode ceiling.
// 256 Ki ≈ a shared-hosting "starter" allowance. See ENG-548.
const inodeHardFloor = 262_144

// inodeHardLimit derives a volume's XFS inode hard limit from its block quota
// (sizeMB) and the configured minimum average file size (minAvgFileBytes). The
// ratio is the mkfs "-i bytes-per-inode" idiom: ihard = sizeMB*MiB/minAvgFileBytes.
// minAvgFileBytes <= 0 uses the defaultMinAvgFileBytes default (1024 inodes per
// MiB). The result is floored at inodeHardFloor. The intermediate
// (sizeMB*bytesPerMiB) stays far below the int64 max for any realistic SKU size
// (e.g. 245,760 MB → 2.577e11, ~7 orders of magnitude below the int64 max). See
// ENG-548.
func inodeHardLimit(sizeMB, minAvgFileBytes int64) int64 {
	if minAvgFileBytes <= 0 {
		minAvgFileBytes = defaultMinAvgFileBytes
	}
	ihard := (sizeMB * bytesPerMiB) / minAvgFileBytes
	if ihard < inodeHardFloor {
		ihard = inodeHardFloor
	}
	return ihard
}

// xfsProjectAttributes is the descriptor-rooted XFS project-attribute seam.
type xfsProjectAttributes interface {
	ReadProjectAttributes(*os.Root) (linuxFSXAttr, error)
	SetProjectID(*os.Root, uint32) error
	// DetachCondemnedAnchor moves one top-level directory of a condemned
	// volume to project 0 with PROJINHERIT cleared, so that fstree can cut a
	// deeper subtree into it. Only condemnedXFSVolume.detachAnchor calls it,
	// and only emptyCondemnedXFSDirectory mints a condemnedXFSVolume (both
	// pinned by TestDeleteHoldTypesHaveSingleConstructors).
	DetachCondemnedAnchor(anchorFD int, volumeRootDevice uint64) error
	// DetachTombstoneRoot takes the root directory of a tombstone out of its
	// project: project 0, with PROJINHERIT cleared. It says nothing about the
	// result: its caller reads the attributes back. Only the tombstone cleanup
	// calls it (pinned by TestDeleteHoldTypesHaveSingleConstructors).
	DetachTombstoneRoot(*os.Root) error
}

type xfsVolumeManager struct {
	dataPath string
	// mountPoint is the XFS mount that contains dataPath, resolved once at
	// construction. xfs_quota requires the mount point (not a subdirectory of
	// it) as its trailing filesystem argument; dataPath is typically a subdir
	// of this mount. See resolveMountpoint and ENG-449.
	mountPoint string
	logger     *slog.Logger
	// minAvgFileBytes is the ratio used by inodeHardLimit to derive each volume's
	// XFS inode hard limit from its block quota. Set from Config.GetMinAvgFileBytes().
	minAvgFileBytes int64
	// projectAttributes is a descriptor-rooted kernel boundary. Keeping the
	// interface at its consumer boundary lets filesystem-free unit tests model
	// the UAPI result without weakening the production XFS check.
	projectAttributes xfsProjectAttributes

	// rootWatch refuses to report an emptiness it cannot vouch for (ENG-687).
	rootWatch volumeRootWatch

	mu         sync.Mutex
	activeIDs  map[uint32]string // projectID → volumeID
	volumeToID map[string]uint32 // volumeID → projectID (reverse index)
	// durableStages contains only stages created and parent-synced by this
	// process. Startup-scanned stages are cleanup-only capabilities and never
	// enter this map, so Create cannot accidentally publish recovery evidence
	// whose original quota is unknown.
	durableStages map[string]xfsStageName // final volumeID → exact stage
	// recoveredStages is replaced atomically by each strict startup scan. It is
	// consumed only by pinned-root startup cleanup; adoption/preflight sees the
	// non-empty set and refuses without mutating it.
	recoveredStages map[string]recoveredXFSStage
	// Import entries can outlive a receiver and already contain data.
	// The startup scan reserves them without granting create-stage cleanup.
	importNames map[[sha256.Size]byte]xfsImportName
	// Runtime reservations can precede their directory entries. A
	// startup scan must never replace these indexes during setup.
	liveImports        map[[sha256.Size]byte]xfsImportName
	scannedVolumeRoot  fsidentity.Identity
	scannedVolumeMount uint64
	// durableTombstones holds the tombstones this process recorded before
	// their rename (rememberPendingTombstone), until the rename positively did
	// not happen or the tombstone is gone. Like the two maps below, it is
	// keyed by the project ID the deletion retires; see
	// uncountedTombstonesOfLocked for a lookup by volume name.
	durableTombstones map[uint32]xfsTombstoneName
	// recoveredTombstones is rebuilt only from strictly parsed, real tombstone
	// directories at startup. It lets recovery finish a marker-first partial
	// recursive delete without guessing or recomputing the collision-probed ID.
	recoveredTombstones map[uint32]recoveredXFSTombstone
	// deleteHolds holds the deletions this process could not finish, by the
	// project ID each one retires (ENG-1117). It is memory only: the
	// tombstone is the durable record, and loadProjectIDs re-registers every
	// tombstone it finds as a hold.
	deleteHolds map[uint32]*xfsDeleteHold
	// lastResidualSeq numbers each new hold (recordHoldLocked), so an
	// admission publication acknowledges exactly the holds it counted
	// (AcknowledgeResidualAccounting). Guarded by mu.
	lastResidualSeq uint64
	// openDeleteDeferrals counts the open deferrals of
	// DeferDeletesUntilExecutorRuns: Backend.Start holds one from its entry
	// until its hold executor runs. While one is open, a first-time Destroy
	// renames the volume to its tombstone and hands the cleanup to the
	// executor without attempting it, so Start never waits on a tenant tree. Its zero value,
	// in which every manager is constructed, deletes inline: a manager that
	// no Backend is starting (an offline tool, a test) never depends on an
	// executor it does not have.
	openDeleteDeferrals atomic.Int32
}

// newXFSVolumeManager builds the manager for the XFS volume root dataPath,
// whose filesystem is mounted at mountPoint. It opens no delete deferral: a
// first-time Destroy runs inline under liveXFSDeleteBudget unless a starting
// Backend defers it.
func newXFSVolumeManager(dataPath, mountPoint string, minAvgFileBytes int64, logger *slog.Logger) *xfsVolumeManager {
	return &xfsVolumeManager{
		dataPath:          dataPath,
		mountPoint:        mountPoint,
		logger:            logger,
		minAvgFileBytes:   minAvgFileBytes,
		projectAttributes: linuxXFSProjectAttributes{},
		activeIDs:         make(map[uint32]string),
		volumeToID:        make(map[string]uint32),
	}
}

func (x *xfsVolumeManager) PinIdentityRoot() error { return x.rootWatch.pin(x.dataPath) }

func (x *xfsVolumeManager) VerifyIdentityRoot() error { return x.rootWatch.verify(x.dataPath) }

// xfsStageName is a typed write-ahead directory name. Its basename durably
// records both the reserved nonzero project ID and the exact final managed
// volume name, allowing startup to recover allocation authority even when a
// crash happened before the marker was written.
type xfsStageName struct {
	entry    storagePathComponent
	projID   uint32
	volumeID managedVolumeName
}

func newXFSStageName(projID uint32, volumeID managedVolumeName) (xfsStageName, error) {
	if projID == 0 {
		return xfsStageName{}, errors.New("xfs stage project ID 0 is reserved")
	}
	return parseXFSStageName(fmt.Sprintf("%s%d-%s", xfsStagePrefix, projID, volumeID.value()))
}

func parseXFSStageName(value string) (xfsStageName, error) {
	entry, err := parseStoragePathComponent(value)
	if err != nil {
		return xfsStageName{}, fmt.Errorf("xfs stage name: %w", err)
	}
	if !strings.HasPrefix(value, xfsStagePrefix) {
		return xfsStageName{}, fmt.Errorf("xfs stage name %q is outside the reserved namespace", value)
	}
	idText, finalName, found := strings.Cut(strings.TrimPrefix(value, xfsStagePrefix), "-")
	if !found || idText == "" || finalName == "" {
		return xfsStageName{}, fmt.Errorf("xfs stage name %q has no project ID and final volume", value)
	}
	parsedID, err := strconv.ParseUint(idText, 10, 32)
	if err != nil || parsedID == 0 || strconv.FormatUint(parsedID, 10) != idText {
		return xfsStageName{}, fmt.Errorf("xfs stage name %q has invalid canonical project ID %q", value, idText)
	}
	volumeID, err := parseManagedVolumeName(finalName)
	if err != nil {
		return xfsStageName{}, fmt.Errorf("xfs stage name %q has invalid final volume: %w", value, err)
	}
	return xfsStageName{entry: entry, projID: uint32(parsedID), volumeID: volumeID}, nil
}

func (stage xfsStageName) value() string { return string(stage.entry) }

func (stage xfsStageName) hostPath(rootPath string) string {
	return filepath.Join(rootPath, stage.value())
}

// xfsTombstoneName is the name of a tombstone: a deleted volume's own
// directory, renamed in the volume root.
//
//	.fred-xfs-delete-<project ID>-<bound>m-<volume name>
//
// The rename and the sync of the root are the commit of the deletion. The
// name says which project the deletion retires and which volume it deleted.
// The bound is what admission counts for the tombstone until it is gone, in
// MiB: the larger of the project's used blocks and its hard limit when the
// volume was renamed. It is in the name because the name is all that survives
// every partial removal of the directory's content, .fred-project-id
// included, and one listing of the root then sizes every pending deletion.
//
// A 0.14 backend deleted a volume under its own name, beside an empty sibling
// named .fred-xfs-delete-<project ID>-<volume name>. A volume name starts with
// "fred-" and a bound never does, so no name reads as both. This release does
// not finish such a deletion: parseXFSTombstoneName reports it as
// errXFSLegacyDeleteStage, and the startup scan refuses the volume root.
type xfsTombstoneName struct {
	entry    storagePathComponent
	projID   uint32
	volumeID managedVolumeName
	boundMB  int64
	// parsedEntry is the text parseXFSTombstoneName read the name from. Only
	// the parser writes it, and valid compares the name with what that text
	// parses to. A name that was not parsed is not a tombstone's, whatever
	// its other fields say: the zero value, and a literal that leaves the
	// bound out, would otherwise read as a tombstone with a bound of zero. A
	// bound of zero is a real one, so the bound cannot say whether the name
	// is valid.
	parsedEntry storagePathComponent
}

// valid reports whether the name is exactly what parseXFSTombstoneName
// returned for the text it was parsed from. A name that was never parsed
// fails, and so does a parsed name with any other field changed since, even
// when the changed fields agree with each other: the entry, the project, the
// volume and the bound must all be the ones that text names. Only the parser
// writes parsedEntry, which the construction guard enforces; with that, a
// valid name is unchanged since it was parsed. Every place that gives a name
// authority (the record of a deletion, the footprint admission counts, the
// opening of a tombstone for cleanup) asks it first.
func (tombstone xfsTombstoneName) valid() bool {
	if tombstone.parsedEntry == "" {
		return false
	}
	parsed, err := parseXFSTombstoneName(string(tombstone.parsedEntry))
	return err == nil && parsed == tombstone
}

// errXFSLegacyDeleteStage marks the name of a delete stage a 0.14 backend
// left behind.
var errXFSLegacyDeleteStage = errors.New("delete stage of a 0.14 backend")

// newXFSTombstoneName names the tombstone of volumeID from the bound its
// project was sized at. The project ID and the bound are taken together from
// that one reading, so a new tombstone cannot name a project with a bound read
// for another, or with one nothing read.
func newXFSTombstoneName(bound xfsTombstoneBound, volumeID managedVolumeName) (xfsTombstoneName, error) {
	if bound.sizedProjID == 0 {
		return xfsTombstoneName{}, errors.New("xfs tombstone project ID 0 is reserved")
	}
	if bound.sizedMB < 0 {
		return xfsTombstoneName{}, fmt.Errorf("xfs tombstone bound %d MiB is negative", bound.sizedMB)
	}
	return parseXFSTombstoneName(fmt.Sprintf("%s%d-%dm-%s", xfsTombstonePrefix, bound.sizedProjID, bound.sizedMB, volumeID.value()))
}

// parseXFSTombstoneName reads a name of the reserved namespace, and is the
// only place that builds a valid one. A new name is built by the constructor
// above. An existing one is read only by the
// startup scan, from an entry of the volume root that it then attests
// (pinned by TestDeleteHoldTypesHaveSingleConstructors): a tombstone's bound
// is trusted because it is on disk under that name, never because some code
// wrote the same text.
func parseXFSTombstoneName(value string) (xfsTombstoneName, error) {
	entry, err := parseStoragePathComponent(value)
	if err != nil {
		return xfsTombstoneName{}, fmt.Errorf("xfs tombstone name: %w", err)
	}
	if !strings.HasPrefix(value, xfsTombstonePrefix) {
		return xfsTombstoneName{}, fmt.Errorf("xfs tombstone name %q is outside the reserved namespace", value)
	}
	idText, rest, found := strings.Cut(strings.TrimPrefix(value, xfsTombstonePrefix), "-")
	if !found || idText == "" || rest == "" {
		return xfsTombstoneName{}, fmt.Errorf("xfs tombstone name %q has no project ID and final volume", value)
	}
	parsedID, err := strconv.ParseUint(idText, 10, 32)
	if err != nil || parsedID == 0 || strconv.FormatUint(parsedID, 10) != idText {
		return xfsTombstoneName{}, fmt.Errorf("xfs tombstone name %q has invalid canonical project ID %q", value, idText)
	}
	if strings.HasPrefix(rest, volumePrefix) {
		return xfsTombstoneName{}, fmt.Errorf("xfs tombstone name %q: %w", value, errXFSLegacyDeleteStage)
	}
	boundText, volumeName, hasBound := strings.Cut(rest, "-")
	digits, isMiB := strings.CutSuffix(boundText, "m")
	boundMB, boundErr := strconv.ParseInt(digits, 10, 64)
	if !hasBound || !isMiB || boundErr != nil || boundMB < 0 || strconv.FormatInt(boundMB, 10) != digits {
		return xfsTombstoneName{}, fmt.Errorf(
			"xfs tombstone name %q has no canonical bound after its project ID", value)
	}
	volumeID, err := parseManagedVolumeName(volumeName)
	if err != nil {
		return xfsTombstoneName{}, fmt.Errorf("xfs tombstone name %q has invalid volume: %w", value, err)
	}
	tombstone := xfsTombstoneName{entry: entry, projID: uint32(parsedID), volumeID: volumeID}
	tombstone.boundMB = boundMB
	tombstone.parsedEntry = entry
	return tombstone, nil
}

func (tombstone xfsTombstoneName) value() string { return string(tombstone.entry) }

// recoveredXFSStage is minted only by the strict startup scanner. It grants
// cleanup authority, never publication authority: startup does not know the
// original requested quota and therefore must not complete provisioning.
type recoveredXFSStage struct {
	stage xfsStageName
}

// recoveredXFSTombstone is minted only by the strict startup scanner. The
// typed, parent-durable basename authorizes continuing deletion of its one exact
// managed volume; it cannot name any path outside the typed managed namespace.
type recoveredXFSTombstone struct {
	tombstone xfsTombstoneName
}

// createdXFSStageDirectory is minted only by a successful atomic stage mkdir.
// Once its parent directory is synced, the stage is promoted into the
// manager's durableStages map and this pre-durability rollback capability is no
// longer used.
type createdXFSStageDirectory struct {
	stage xfsStageName
}

// createdXFSProjectIDReservation is proof that this invocation inserted both
// sides of a project-ID mapping. A reused preexisting mapping deliberately
// yields no capability, so compensation cannot erase authority it did not own.
type createdXFSProjectIDReservation struct {
	volumeID string
	projID   uint32
}

// maxPopulatedProjectIDSkips bounds how many project IDs one allocation passes
// over because the kernel still holds a quota record for them. Each costs two
// xfs_quota reads; a run this long is a filesystem to look at, not to probe.
const maxPopulatedProjectIDSkips = 32

// xfsProjectIDPopulated reports whether the kernel still holds a quota record
// for a project: blocks or inodes charged to it, or a limit on either.
type xfsProjectIDPopulated func(ctx context.Context, projID uint32) (bool, error)

// reserveProjectID returns a collision-free XFS project ID for volumeID and a
// cleanup capability only when this call inserted the reservation. It uses
// CRC32 as the initial candidate and probes (increments) past the IDs of
// volumes and pending deletions, and past any ID the kernel still holds a
// quota record for. The caller must NOT hold x.mu.
func (x *xfsVolumeManager) reserveProjectID(
	ctx context.Context,
	volumeID string,
) (uint32, *createdXFSProjectIDReservation, error) {
	return x.reserveProjectIDWith(ctx, volumeID, x.projectIDPopulated)
}

// reserveProjectIDWith is reserveProjectID with the kernel read given. A
// volume must never start on a project that something else is still charged
// to or limited by: XFS quota records are filesystem-wide and keyed by ID, so
// the new volume would inherit that usage and that limit.
//
// The candidate is reserved under x.mu BEFORE the kernel is asked, and the
// read runs without the lock. Two creators therefore never hold the same
// candidate, however their reads interleave. A populated candidate is given
// back and passed over for the rest of this call. A read that fails refuses
// the allocation: an ID whose record cannot be read is not known to be free.
func (x *xfsVolumeManager) reserveProjectIDWith(
	ctx context.Context,
	volumeID string,
	populated xfsProjectIDPopulated,
) (uint32, *createdXFSProjectIDReservation, error) {
	var skipped map[uint32]struct{}
	for {
		projID, reservation, err := x.reserveProjectIDCandidate(volumeID, skipped)
		if err != nil || reservation == nil {
			// An error, or the ID this volume already owns: its record is its own.
			return projID, reservation, err
		}
		inUse, err := populated(ctx, projID)
		if err != nil {
			x.releaseCreatedProjectID(reservation)
			return 0, nil, fmt.Errorf("refuse xfs project ID %d for volume %q: read its quota record: %w",
				projID, volumeID, err)
		}
		if !inUse {
			return projID, reservation, nil
		}
		x.releaseCreatedProjectID(reservation)
		volumeProjectIDSkipsTotal.Inc()
		x.logger.Warn("xfs project ID still has a quota record and no volume; passing over it",
			"project_id", projID, "volume_id", volumeID)
		if len(skipped) >= maxPopulatedProjectIDSkips {
			return 0, nil, fmt.Errorf(
				"refuse to allocate an xfs project ID for volume %q: %d candidates still have a quota record",
				volumeID, len(skipped)+1)
		}
		if skipped == nil {
			skipped = make(map[uint32]struct{})
		}
		skipped[projID] = struct{}{}
	}
}

// reserveProjectIDCandidate reserves the first project ID from volumeID's
// CRC32 that no volume or pending deletion holds and that is not in skipped.
// It returns no capability for the ID volumeID already owns. The caller must
// NOT hold x.mu.
func (x *xfsVolumeManager) reserveProjectIDCandidate(
	volumeID string,
	skipped map[uint32]struct{},
) (uint32, *createdXFSProjectIDReservation, error) {
	candidate := crc32.ChecksumIEEE([]byte(volumeID))

	x.mu.Lock()
	defer x.mu.Unlock()

	// If this volumeID already owns a project ID, return it (idempotent).
	if id, ok := x.volumeToID[volumeID]; ok {
		if id == 0 || x.activeIDs[id] != volumeID {
			return 0, nil, fmt.Errorf("xfs project ID maps are inconsistent for volume %q", volumeID)
		}
		return id, nil, nil
	}

	// Probe until we find a free slot. Project ID 0 is reserved by XFS,
	// so skip it. Cap iterations to prevent an infinite loop if the
	// ID space is exhausted.
	free := func(id uint32) bool {
		if id == 0 {
			return false
		}
		if _, taken := x.activeIDs[id]; taken {
			return false
		}
		_, passedOver := skipped[id]
		return !passedOver
	}
	for range int64(math.MaxUint32) {
		if free(candidate) {
			break
		}
		candidate++
	}
	if !free(candidate) {
		return 0, nil, fmt.Errorf("xfs project ID space exhausted (%d active IDs)", len(x.activeIDs))
	}

	x.activeIDs[candidate] = volumeID
	x.volumeToID[volumeID] = candidate
	return candidate, &createdXFSProjectIDReservation{volumeID: volumeID, projID: candidate}, nil
}

// projectIDPopulated is the production xfsProjectIDPopulated. XFS lists a
// project in a report for as long as it has usage or a limit of that
// resource, so a project with a row in neither the block nor the inode report
// has no quota record. Any row counts, whatever it holds: a row this cannot
// explain is not proof that the ID is free.
func (x *xfsVolumeManager) projectIDPopulated(ctx context.Context, projID uint32) (bool, error) {
	for _, resource := range []xfsQuotaResource{xfsQuotaBlocks, xfsQuotaInodes} {
		row, err := x.readProjectQuotaRow(ctx, projID, resource)
		if err != nil {
			return false, err
		}
		if row.found {
			return true, nil
		}
	}
	return false, nil
}

// registerProjectIDLocked records an observed marker without allowing it to
// overwrite another volume's authority. A duplicate/corrupt marker must stop
// quota work; silently repairing either map could make two tenants share one
// dquot. The caller must hold x.mu.
func (x *xfsVolumeManager) registerProjectIDLocked(volumeID string, projID uint32) error {
	if projID == 0 {
		return errors.New("xfs project ID 0 is reserved for the default project")
	}
	if oldID, ok := x.volumeToID[volumeID]; ok && oldID != projID {
		return fmt.Errorf("xfs volume %q is already registered to project ID %d, marker names %d",
			volumeID, oldID, projID)
	}
	if oldVolume, ok := x.activeIDs[projID]; ok && oldVolume != volumeID {
		return fmt.Errorf("duplicate project ID %d: already registered to volume %q, marker belongs to %q",
			projID, oldVolume, volumeID)
	}
	x.activeIDs[projID] = volumeID
	x.volumeToID[volumeID] = projID
	return nil
}

// resolveProjectID returns the XFS project ID assigned to volumeID, for teardown.
// It prefers the on-disk .fred-project-id marker — the authoritative record of the
// projID that was actually project-tagged and limited, and the only source that
// survives a restart. The in-memory reverse map is used only when the marker is
// genuinely ABSENT (ErrNotExist), e.g. the directory was already removed
// out-of-band; if the marker exists but is unreadable/corrupt the clear is skipped
// rather than guessing a possibly-wrong project. Returns ok=false when nothing
// resolvable is known — an already-cleared or never-created volume: nothing to clear.
//
// Resolution goes through the marker/map, NEVER a recomputed crc32(volumeID):
// assignProjectID's collision-probe means the derived candidate can differ from
// the id actually assigned, so a recompute-based clear could zero the wrong
// project. Project ID 0 (XFS's reserved default project) is never returned, so a
// corrupt "0" marker cannot make Destroy reset the default project's limits. The
// caller must NOT hold x.mu.
func (x *xfsVolumeManager) resolveProjectID(root *os.Root, volumeID managedVolumeName) (uint32, bool) {
	dirPath := volumeID.hostPath(x.dataPath)
	projID, err := readProjectIDFileAtRoot(root, volumeID)
	switch {
	case err == nil:
		x.mu.Lock()
		mappedID, volumeKnown := x.volumeToID[volumeID.value()]
		mappedVolume, idKnown := x.activeIDs[projID]
		x.mu.Unlock()
		if (volumeKnown && mappedID != projID) ||
			(idKnown && mappedVolume != volumeID.value()) || volumeKnown != idKnown {
			x.logger.Warn("xfs project-id marker conflicts with active authority; skipping quota clear",
				"path", dirPath, "marker_project_id", projID,
				"mapped_project_id", mappedID, "mapped_volume", mappedVolume)
			return 0, false
		}
		return projID, projID != 0
	case errors.Is(err, fs.ErrNotExist):
		x.mu.Lock()
		defer x.mu.Unlock()
		id, ok := x.volumeToID[volumeID.value()]
		return id, ok && id != 0 && x.activeIDs[id] == volumeID.value()
	default:
		// Marker present but unreadable/corrupt: do not guess from the map — skip
		// the clear rather than risk zeroing a wrong/foreign project, and log it.
		// Validate's startup scan rejects a marker already corrupt at open, but one
		// that corrupts later reaches here; skipping is still the safe choice —
		// at worst a logged, leaked entry for operator cleanup, never a wrong project
		// cleared.
		x.logger.Warn("xfs project-id marker unreadable on destroy; skipping quota clear",
			"path", dirPath, "error", err)
		return 0, false
	}
}

func (x *xfsVolumeManager) releaseCreatedProjectID(
	reservation *createdXFSProjectIDReservation,
) {
	if reservation == nil {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.volumeToID[reservation.volumeID] != reservation.projID ||
		x.activeIDs[reservation.projID] != reservation.volumeID {
		return
	}
	delete(x.volumeToID, reservation.volumeID)
	delete(x.activeIDs, reservation.projID)
}

func (x *xfsVolumeManager) rememberDurableStage(stage xfsStageName) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.durableStages == nil {
		x.durableStages = make(map[string]xfsStageName)
	}
	if existing, ok := x.durableStages[stage.volumeID.value()]; ok && existing != stage {
		return fmt.Errorf("xfs volume %q already has durable stage %q, refusing %q",
			stage.volumeID.value(), existing.value(), stage.value())
	}
	x.durableStages[stage.volumeID.value()] = stage
	return nil
}

func (x *xfsVolumeManager) durableStage(volumeID managedVolumeName) (xfsStageName, bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	stage, ok := x.durableStages[volumeID.value()]
	return stage, ok
}

func (x *xfsVolumeManager) forgetDurableStage(stage xfsStageName) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.durableStages[stage.volumeID.value()] == stage {
		delete(x.durableStages, stage.volumeID.value())
	}
}

func (x *xfsVolumeManager) recoveredStage(volumeID managedVolumeName) (recoveredXFSStage, bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	stage, ok := x.recoveredStages[volumeID.value()]
	return stage, ok
}

func (x *xfsVolumeManager) pendingMutationNamesLocked(volumeID managedVolumeName) []string {
	var names []string
	appendUnique := func(name string) {
		for _, existing := range names {
			if existing == name {
				return
			}
		}
		names = append(names, name)
	}
	if stage, ok := x.durableStages[volumeID.value()]; ok {
		appendUnique(stage.value())
	}
	if recovered, ok := x.recoveredStages[volumeID.value()]; ok {
		appendUnique(recovered.stage.value())
	}
	sort.Strings(names)
	return names
}

func (x *xfsVolumeManager) removeStageAuthorityLocked(stage xfsStageName) error {
	volumeID := stage.volumeID.value()
	if x.volumeToID[volumeID] != stage.projID || x.activeIDs[stage.projID] != volumeID {
		return fmt.Errorf("xfs stage %q project-ID authority changed before cleanup commit", stage.value())
	}
	delete(x.volumeToID, volumeID)
	delete(x.activeIDs, stage.projID)
	if x.durableStages[volumeID] == stage {
		delete(x.durableStages, volumeID)
	}
	if recovered, ok := x.recoveredStages[volumeID]; ok && recovered.stage == stage {
		delete(x.recoveredStages, volumeID)
	}
	return nil
}

func readProjectIDFileAtRoot(root *os.Root, volumeID managedVolumeName) (uint32, error) {
	volumeRoot, err := openAttestedManagedVolumeRoot(root, volumeID)
	if err != nil {
		return 0, err
	}
	defer func() { _ = volumeRoot.Close() }()
	return readProjectIDFileInVolumeRoot(volumeRoot)
}

func writeProjectIDFileInVolumeRoot(volumeRoot *os.Root, id uint32) error {
	if id == 0 {
		return errors.New("xfs project ID 0 is reserved for the default project")
	}
	file, err := volumeRoot.OpenFile(
		projectIDFile,
		os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW,
		0600,
	)
	if err != nil {
		return err
	}
	data := []byte(strconv.FormatUint(uint64(id), 10))
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func readProjectIDFileInVolumeRoot(volumeRoot *os.Root) (uint32, error) {
	data, _, err := readProjectIDMarkerInVolumeRoot(volumeRoot)
	if err != nil {
		return 0, err
	}
	return parseProjectIDFile(data, projectIDFile)
}

func readProjectIDMarkerInVolumeRoot(volumeRoot *os.Root) ([]byte, os.FileInfo, error) {
	before, err := volumeRoot.Lstat(projectIDFile)
	if err != nil {
		return nil, nil, err
	}
	if !before.Mode().IsRegular() || before.Mode()&os.ModeSymlink != 0 {
		return nil, nil, fmt.Errorf("xfs project ID marker is not a regular file")
	}
	file, err := volumeRoot.OpenFile(projectIDFile, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = file.Close() }()
	after, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	if !os.SameFile(before, after) {
		return nil, nil, fmt.Errorf("xfs project ID marker changed while opening it")
	}
	const maxProjectIDMarkerBytes = 64
	data, err := io.ReadAll(io.LimitReader(file, maxProjectIDMarkerBytes+1))
	if err != nil {
		return nil, nil, err
	}
	if len(data) > maxProjectIDMarkerBytes {
		return nil, nil, fmt.Errorf("xfs project ID marker exceeds %d bytes", maxProjectIDMarkerBytes)
	}
	return data, after, nil
}

func parseProjectIDFile(data []byte, path string) (uint32, error) {
	v, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("parse project ID from %s: %w", path, err)
	}
	if v == 0 {
		return 0, fmt.Errorf("parse project ID from %s: project ID 0 is reserved for the default project", path)
	}
	return uint32(v), nil
}

func openXFSRootCapabilities(dataPath string) (*os.Root, *fsidentity.Directory, error) {
	absolutePath, err := filepath.Abs(dataPath)
	if err != nil {
		return nil, nil, fmt.Errorf("resolve absolute xfs volume root: %w", err)
	}
	absolutePath = filepath.Clean(absolutePath)
	parent, err := fsidentity.OpenDirectory(absolutePath)
	if err != nil {
		return nil, nil, fmt.Errorf("open identity-bound xfs volume root: %w", err)
	}
	root, err := os.OpenRoot(absolutePath)
	if err != nil {
		_ = parent.Close()
		return nil, nil, fmt.Errorf("open descriptor-rooted xfs volume root: %w", err)
	}
	rootInfo, err := root.Stat(".")
	if err != nil {
		_ = root.Close()
		_ = parent.Close()
		return nil, nil, fmt.Errorf("stat descriptor-rooted xfs volume root: %w", err)
	}
	stat, ok := rootInfo.Sys().(*syscall.Stat_t)
	identity := parent.Identity()
	if !ok || stat.Dev != identity.Device || stat.Ino != identity.Inode {
		_ = root.Close()
		_ = parent.Close()
		return nil, nil, errors.New("xfs root capabilities do not bind the same physical directory")
	}
	return root, parent, nil
}

func syncOSRoot(root *os.Root) error {
	directory, err := root.Open(".")
	if err != nil {
		return err
	}
	syncErr := directory.Sync()
	closeErr := directory.Close()
	return errors.Join(syncErr, closeErr)
}

func openAttestedXFSStageRoot(root *os.Root, stage xfsStageName) (*os.Root, error) {
	before, err := root.Lstat(stage.value())
	if err != nil {
		return nil, err
	}
	if !before.IsDir() || before.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("xfs stage entry %q is not a real directory", stage.value())
	}
	stageRoot, err := root.OpenRoot(stage.value())
	if err != nil {
		return nil, err
	}
	after, err := stageRoot.Stat(".")
	if err != nil {
		_ = stageRoot.Close()
		return nil, err
	}
	if !os.SameFile(before, after) {
		_ = stageRoot.Close()
		return nil, fmt.Errorf("xfs stage entry %q changed while opening it", stage.value())
	}
	return stageRoot, nil
}

func openAttestedXFSTombstoneRoot(root *os.Root, tombstone xfsTombstoneName) (*os.Root, error) {
	before, err := root.Lstat(tombstone.value())
	if err != nil {
		return nil, err
	}
	if !before.IsDir() || before.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("xfs tombstone entry %q is not a real directory", tombstone.value())
	}
	stageRoot, err := root.OpenRoot(tombstone.value())
	if err != nil {
		return nil, err
	}
	after, err := stageRoot.Stat(".")
	if err != nil {
		_ = stageRoot.Close()
		return nil, err
	}
	if !os.SameFile(before, after) {
		_ = stageRoot.Close()
		return nil, fmt.Errorf("xfs tombstone entry %q changed while opening it", tombstone.value())
	}
	return stageRoot, nil
}

// inspectXFSStage accepts only the two crash-valid shapes: an empty directory
// (mkdir committed before marker creation) or a directory containing exactly
// one regular marker whose ID equals the allocation encoded in the stage name.
func inspectXFSStage(root *os.Root, stage xfsStageName) (bool, error) {
	stageRoot, err := openAttestedXFSStageRoot(root, stage)
	if err != nil {
		return false, err
	}
	defer func() { _ = stageRoot.Close() }()
	directory, err := stageRoot.Open(".")
	if err != nil {
		return false, err
	}
	entries, readErr := directory.ReadDir(2)
	closeErr := directory.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return false, readErr
	}
	if closeErr != nil {
		return false, closeErr
	}
	if len(entries) == 0 {
		return false, nil
	}
	if len(entries) != 1 || entries[0].Name() != projectIDFile {
		return false, fmt.Errorf("xfs stage %q contains data outside its project marker", stage.value())
	}
	projID, err := readProjectIDFileInVolumeRoot(stageRoot)
	if err != nil {
		return false, fmt.Errorf("read xfs stage %q project marker: %w", stage.value(), err)
	}
	if projID != stage.projID {
		return false, fmt.Errorf("xfs stage %q encodes project ID %d but marker names %d",
			stage.value(), stage.projID, projID)
	}
	return true, nil
}

// xfsStageCleanupProof is cleanup-only authority for one crash-valid private
// stage shape. Unlike inspectXFSStage, it accepts any bounded content in the
// sole regular marker: the parent-synced stage basename already carries the
// exact project ID and final managed name, while a power loss before marker
// fsync may recover the small write as empty, partial, or zero-filled bytes.
// Publication never consumes this weaker proof.
type xfsStageCleanupProof struct {
	stageInfo     os.FileInfo
	markerPresent bool
	markerInfo    os.FileInfo
	markerData    string
}

func inspectXFSStageForCleanup(root *os.Root, stage xfsStageName) (xfsStageCleanupProof, error) {
	stageInfo, err := root.Lstat(stage.value())
	if err != nil {
		return xfsStageCleanupProof{}, err
	}
	stageRoot, err := openAttestedXFSStageRoot(root, stage)
	if err != nil {
		return xfsStageCleanupProof{}, err
	}
	defer func() { _ = stageRoot.Close() }()
	directory, err := stageRoot.Open(".")
	if err != nil {
		return xfsStageCleanupProof{}, err
	}
	entries, readErr := directory.ReadDir(2)
	closeErr := directory.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return xfsStageCleanupProof{}, readErr
	}
	if closeErr != nil {
		return xfsStageCleanupProof{}, closeErr
	}
	proof := xfsStageCleanupProof{stageInfo: stageInfo}
	if len(entries) == 0 {
		return proof, nil
	}
	if len(entries) != 1 || entries[0].Name() != projectIDFile {
		return xfsStageCleanupProof{}, fmt.Errorf("xfs stage %q contains data outside its project marker", stage.value())
	}
	markerData, markerInfo, err := readProjectIDMarkerInVolumeRoot(stageRoot)
	if err != nil {
		return xfsStageCleanupProof{}, fmt.Errorf("read xfs stage %q project marker for cleanup: %w", stage.value(), err)
	}
	observed := string(markerData)
	// A decimal uint32 project ID occupies at most ten bytes.
	const maxXFSStageMarkerBytes = 10
	if len(markerData) > maxXFSStageMarkerBytes {
		return xfsStageCleanupProof{}, fmt.Errorf(
			"xfs stage %q marker is %d bytes; the create writer emits at most %d",
			stage.value(), len(markerData), maxXFSStageMarkerBytes,
		)
	}
	proof.markerPresent = true
	proof.markerInfo = markerInfo
	proof.markerData = observed
	return proof, nil
}

func sameXFSStageCleanupProof(before, after xfsStageCleanupProof) bool {
	if before.stageInfo == nil || after.stageInfo == nil || !os.SameFile(before.stageInfo, after.stageInfo) ||
		before.markerPresent != after.markerPresent {
		return false
	}
	if !before.markerPresent {
		return true
	}
	return before.markerInfo != nil && after.markerInfo != nil &&
		os.SameFile(before.markerInfo, after.markerInfo) && before.markerData == after.markerData
}

func ensureXFSStageMarker(root *os.Root, stage xfsStageName) error {
	markerPresent, err := inspectXFSStage(root, stage)
	if err != nil {
		return err
	}
	if markerPresent {
		return nil
	}
	stageRoot, err := openAttestedXFSStageRoot(root, stage)
	if err != nil {
		return err
	}
	defer func() { _ = stageRoot.Close() }()
	if err := writeProjectIDFileInVolumeRoot(stageRoot, stage.projID); err != nil {
		return err
	}
	if err := syncOSRoot(stageRoot); err != nil {
		return fmt.Errorf("sync xfs stage %q after marker creation: %w", stage.value(), err)
	}
	return nil
}

func readXFSRootEntries(root *os.Root) ([]os.DirEntry, error) {
	directory, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	entries, readErr := directory.ReadDir(-1)
	closeErr := directory.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return entries, nil
}

// resolveMountpoint returns the mount point of the filesystem that contains
// path, by walking up parent directories until the device number (st_dev)
// changes — the classic mountpoint(1) test.
//
// xfs_quota requires a real mount point as its trailing filesystem argument;
// the configured volume_data_path is typically a *subdirectory* of the XFS
// mount (e.g. /data/fred/volumes under the /data/fred mount), which xfs_quota
// rejects with "cannot setup path for mount ...: No such device or address".
// The `project -s`/`limit -p`/`report -p` commands take the subdirectory in
// their -p argument and the mount point as the filesystem argument.
//
// The subdirectory need not exist yet (Create makes per-volume directories
// lazily), so resolution starts from the nearest existing ancestor — the mount
// that ancestor lives on is the same mount the subdirectory will inherit.
func resolveMountpoint(path string) (string, error) {
	// Resolve to an absolute path first. A relative volume_data_path is allowed
	// by config validation, and would otherwise walk up to "." (not a real mount
	// point) because filepath.Dir(".") == ".".
	p, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve absolute path for %s: %w", path, err)
	}

	// Walk up to the nearest existing ancestor.
	var st syscall.Stat_t
	for {
		if err := syscall.Stat(p, &st); err == nil {
			break
		} else if !errors.Is(err, fs.ErrNotExist) {
			return "", fmt.Errorf("stat %s: %w", p, err)
		}
		parent := filepath.Dir(p)
		if parent == p {
			return "", fmt.Errorf("no existing ancestor for %s", path)
		}
		p = parent
	}

	// Walk up until the device number changes; that boundary is the mount root.
	dev := st.Dev
	for {
		parent := filepath.Dir(p)
		if parent == p {
			return p, nil // reached the filesystem root
		}
		var pst syscall.Stat_t
		if err := syscall.Stat(parent, &pst); err != nil {
			return "", fmt.Errorf("stat %s: %w", parent, err)
		}
		if pst.Dev != dev {
			return p, nil // p's parent is a different filesystem: p is the mount root
		}
		p = parent
	}
}

// xfsQuotaArgs builds the argument vector for an `xfs_quota -x -c <cmd>
// <mountPoint>` invocation. The mount point is ALWAYS the trailing filesystem
// argument (never a subdirectory of it); per-directory commands reference the
// subdirectory inside cmd's -p option instead. See resolveMountpoint / ENG-449.
func xfsQuotaArgs(cmd, mountPoint string) []string {
	return []string{"-x", "-c", cmd, mountPoint}
}

// xfsProjectSetupCmd is the `project -s` command that tags dirPath's inode (and
// its existing children) with projID. Use it only for a private create-stage,
// which contains no tenant data; steady-state quota work must never walk a
// live tenant tree.
func xfsProjectSetupCmd(rootPath string, stage xfsStageName) string {
	return fmt.Sprintf("project -s -p %s %d", stage.hostPath(rootPath), stage.projID)
}

// linuxFSXAttr is the stable Linux UAPI struct consumed by
// FS_IOC_FSGETXATTR. Keep the explicit padding: the ioctl request encodes the
// structure's 28-byte size.
type linuxFSXAttr struct {
	XFlags     uint32
	ExtentSize uint32
	Nextents   uint32
	ProjectID  uint32
	CowExtSize uint32
	Padding    [8]byte
}

// _IOR('X', 31, struct fsxattr), from linux/fs.h. Linux architecture families
// differ in the read-direction bits, so inherit those from x/sys' generated
// FS_IOC_GETFLAGS constant instead of baking in the amd64 request value.
// Querying the inode directly avoids treating localized or version-specific
// xfsprogs prose as authority.
const linuxFSIOCFSGetXAttr = (uintptr(unix.FS_IOC_GETFLAGS) & 0xc0000000) |
	(unsafe.Sizeof(linuxFSXAttr{}) << 16) |
	(uintptr('X') << 8) |
	31

// _IOW('X', 32, struct fsxattr), with the architecture's write-direction bits.
const linuxFSIOCFSSetXAttr = (uintptr(unix.FS_IOC_SETFLAGS) & 0xc0000000) |
	(unsafe.Sizeof(linuxFSXAttr{}) << 16) |
	(uintptr('X') << 8) |
	32

const (
	linuxXFSFilesystemMagic = 0x58465342
	linuxFSXFlagProjInherit = 0x00000200
)

type linuxXFSProjectAttributes struct{}

func openXFSRootDirectory(root *os.Root) (*os.File, error) {
	file, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	var filesystem unix.Statfs_t
	if err := unix.Fstatfs(int(file.Fd()), &filesystem); err != nil {
		_ = file.Close()
		return nil, err
	}
	if uint64(filesystem.Type) != linuxXFSFilesystemMagic {
		_ = file.Close()
		return nil, fmt.Errorf("opened directory is on filesystem type %#x, want XFS", filesystem.Type)
	}
	return file, nil
}

func (linuxXFSProjectAttributes) ReadProjectAttributes(root *os.Root) (linuxFSXAttr, error) {
	file, err := openXFSRootDirectory(root)
	if err != nil {
		return linuxFSXAttr{}, err
	}
	defer func() { _ = file.Close() }()
	return readXFSProjectAttributes(file)
}

func readXFSProjectAttributes(file *os.File) (linuxFSXAttr, error) {
	var attr linuxFSXAttr
	_, _, errno := unix.Syscall(
		unix.SYS_IOCTL,
		file.Fd(),
		linuxFSIOCFSGetXAttr,
		uintptr(unsafe.Pointer(&attr)), // #nosec G103 -- stable Linux fsxattr UAPI buffer
	)
	runtime.KeepAlive(file)
	if errno != 0 {
		return linuxFSXAttr{}, errno
	}
	return attr, nil
}

// SetProjectID changes only the inode represented by root. xfs_quota's -d 0
// suppresses descendant changes but still traverses the whole tree with nftw;
// an ioctl on the pinned directory descriptor cannot inspect tenant entries or
// re-resolve a replaced display path. Preserve unrelated flags and extent hints.
func (linuxXFSProjectAttributes) SetProjectID(root *os.Root, projectID uint32) error {
	file, err := openXFSRootDirectory(root)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	attr, err := readXFSProjectAttributes(file)
	if err != nil {
		return err
	}
	attr.ProjectID = projectID
	attr.XFlags |= linuxFSXFlagProjInherit
	_, _, errno := unix.Syscall(
		unix.SYS_IOCTL,
		file.Fd(),
		linuxFSIOCFSSetXAttr,
		uintptr(unsafe.Pointer(&attr)), // #nosec G103 -- stable Linux fsxattr UAPI buffer
	)
	runtime.KeepAlive(file)
	if errno != 0 {
		return errno
	}
	return nil
}

// DetachTombstoneRoot changes only the inode represented by root, the root
// directory of a tombstone. A directory in a project is itself charged to it,
// so the usage of a deleted volume's project could never reach zero while its
// tombstone exists. Project 0 without PROJINHERIT charges the directory to
// nothing. The tenant's files below keep their own project, so the deletion's
// zero-usage proof still covers them, and a writer that survived the rename
// stays bound by the project's limit.
//
// Never apply this to a live volume: new inodes created under a detached
// directory would be charged to no project.
func (linuxXFSProjectAttributes) DetachTombstoneRoot(root *os.Root) error {
	file, err := openXFSRootDirectory(root)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	attr, err := readXFSProjectAttributes(file)
	if err != nil {
		return err
	}
	attr.ProjectID = 0
	attr.XFlags &^= linuxFSXFlagProjInherit
	errno := xfsAttributeIoctl(int(file.Fd()), linuxFSIOCFSSetXAttr, &attr)
	runtime.KeepAlive(file)
	if errno != 0 {
		return errno
	}
	return nil
}

// DetachCondemnedAnchor runs on a directory fstree is about to cut a deeper
// subtree into. XFS refuses a rename into a PROJINHERIT directory of another
// project (EXDEV), and a cut must not depend on what project a tenant left a
// subtree in. Project 0 without PROJINHERIT takes the moved entry without
// charging anything to it; the tenant inodes inside keep their own project, so
// the deletion's zero-usage proof still covers them.
//
// It acts only on a directory on the volume root's device and on XFS; any
// other anchor is refused with fstree.ErrCrossDevice, which RemoveBeneath
// reports as a refused cut (fstree.ErrCutRefused), like any hook error. EPERM
// and ENOTTY skip the detach instead of failing it: the cut is then attempted
// as is, and fails as ErrCutRefused if the kernel refuses it.
//
// Never apply this to a live volume: new inodes created under a detached
// directory would be charged to no project. Only a condemned volume reaches it.
func (linuxXFSProjectAttributes) DetachCondemnedAnchor(anchorFD int, volumeRootDevice uint64) error {
	var stat unix.Stat_t
	if err := unix.Fstat(anchorFD, &stat); err != nil {
		return fmt.Errorf("stat cut anchor: %w", err)
	}
	if stat.Dev != volumeRootDevice {
		return fmt.Errorf("%w: cut anchor is not on the volume root's device", fstree.ErrCrossDevice)
	}
	var filesystem unix.Statfs_t
	if err := unix.Fstatfs(anchorFD, &filesystem); err != nil {
		return fmt.Errorf("statfs cut anchor: %w", err)
	}
	if uint64(filesystem.Type) != linuxXFSFilesystemMagic {
		return fmt.Errorf("%w: cut anchor is on filesystem type %#x, want XFS", fstree.ErrCrossDevice, filesystem.Type)
	}
	var attr linuxFSXAttr
	if errno := xfsAttributeIoctl(anchorFD, linuxFSIOCFSGetXAttr, &attr); errno != 0 {
		if errno == unix.EPERM || errno == unix.ENOTTY {
			return nil
		}
		return fmt.Errorf("read cut anchor project attributes: %w", errno)
	}
	attr.ProjectID = 0
	attr.XFlags &^= linuxFSXFlagProjInherit
	if errno := xfsAttributeIoctl(anchorFD, linuxFSIOCFSSetXAttr, &attr); errno != 0 {
		if errno == unix.EPERM || errno == unix.ENOTTY {
			return nil
		}
		return fmt.Errorf("detach cut anchor from its project: %w", errno)
	}
	return nil
}

// xfsAttributeIoctl issues one fsxattr ioctl on a raw descriptor the caller
// keeps open for the duration of the call.
func xfsAttributeIoctl(fd int, request uintptr, attr *linuxFSXAttr) unix.Errno {
	_, _, errno := unix.Syscall(
		unix.SYS_IOCTL,
		uintptr(fd),
		request,
		uintptr(unsafe.Pointer(attr)), // #nosec G103 -- stable Linux fsxattr UAPI buffer
	)
	return errno
}

// xfsLimitCmd is the `limit -p` command that sets the block hard limit (bhard) and
// the inode hard limit (ihard) for projID in a single quotactl. ihard is a plain
// integer count (no unit suffix). See ENG-548.
func xfsLimitCmd(projID uint32, quota string, ihard int64) string {
	return fmt.Sprintf("limit -p bhard=%s ihard=%d %d", quota, ihard, projID)
}

// xfsLimitClearCmd resets projID's block AND inode limits to 0 (0 == "no limit"),
// returning its dquot to the uninitialized state so the project drops out of
// `report -p` once its usage is also 0. Create/EnsureQuota set bhard+ihard, so
// zeroing all four clears every limit fred wrote. Used by Destroy (ENG-459/548).
func xfsLimitClearCmd(projID uint32) string {
	return fmt.Sprintf("limit -p bhard=0 bsoft=0 ihard=0 isoft=0 %d", projID)
}

// xfsProjectReportCmd requests a numeric, headerless row for exactly one
// project. Numeric output prevents /etc/projid aliases from turning a present
// dquot into an apparent miss; the bounds avoid scanning or parsing unrelated
// project rows when proving deletion safety.
func xfsProjectReportCmd(resource string, projID uint32) string {
	return fmt.Sprintf("report -p -%s -n -N -L %d -U %d", resource, projID, projID)
}

// xfsInodeGCTriggerCmd reads exactly project 0. XFS treats an ID-0 quota read
// as the start of a reporting scan and flushes or expedites pending inode-GC
// work for the containing mount (the kernel implementation is version-specific).
// The `quota` command uses XFS_GETQUOTA for that single ID rather than scanning
// the filesystem-global quota table. Cleanup still polls the exact retiring ID
// under a bounded context because accounting visibility is not guaranteed by
// the command boundary on every supported kernel.
func xfsInodeGCTriggerCmd() string {
	return "quota -p -i -n -N 0"
}

func createXFSStageDirectory(
	root *os.Root,
	stage xfsStageName,
) (*createdXFSStageDirectory, error) {
	err := root.Mkdir(stage.value(), 0700)
	switch {
	case err == nil:
		return &createdXFSStageDirectory{stage: stage}, nil
	case errors.Is(err, fs.ErrExist):
		return nil, nil
	default:
		return nil, err
	}
}

func (x *xfsVolumeManager) rollbackUndurableStage(
	root *os.Root,
	parent *fsidentity.Directory,
	createdStage *createdXFSStageDirectory,
	createdProjectID *createdXFSProjectIDReservation,
	phase string,
) error {
	return x.rollbackUndurableStageWith(
		createdStage,
		createdProjectID,
		phase,
		root.Remove,
		parent.Sync,
	)
}

func (x *xfsVolumeManager) rollbackUndurableStageWith(
	createdStage *createdXFSStageDirectory,
	createdProjectID *createdXFSProjectIDReservation,
	phase string,
	removeStage func(string) error,
	syncParent func() error,
) error {
	if createdStage == nil {
		return errors.New("refuse xfs stage rollback without mkdir authority")
	}
	if err := removeStage(createdStage.stage.value()); err != nil {
		return fmt.Errorf("%w: %w: remove empty xfs stage after %s failure: %w",
			ErrVolumeMutationRecoveryPending,
			backendidentity.ErrMutationOutcomeAmbiguous,
			phase, err)
	}
	if err := syncParent(); err != nil {
		return fmt.Errorf("%w: sync xfs root after %s rollback: %w",
			backendidentity.ErrMutationOutcomeAmbiguous, phase, err)
	}
	x.releaseCreatedProjectID(createdProjectID)
	return nil
}

func verifyXFSStagePublication(
	root *os.Root,
	stage xfsStageName,
	stagedInfo os.FileInfo,
) (bool, error) {
	stageInfo, stageErr := root.Lstat(stage.value())
	finalInfo, finalErr := root.Lstat(stage.volumeID.value())
	stageExists := stageErr == nil
	finalExists := finalErr == nil
	if stageErr != nil && !errors.Is(stageErr, fs.ErrNotExist) {
		return false, fmt.Errorf("re-read xfs stage after publish: %w", stageErr)
	}
	if finalErr != nil && !errors.Is(finalErr, fs.ErrNotExist) {
		return false, fmt.Errorf("re-read final xfs volume after publish: %w", finalErr)
	}
	if stageExists && (!stageInfo.IsDir() || stageInfo.Mode()&os.ModeSymlink != 0) {
		return false, fmt.Errorf("xfs stage %q changed type during publication", stage.value())
	}
	if finalExists && (!finalInfo.IsDir() || finalInfo.Mode()&os.ModeSymlink != 0) {
		return false, fmt.Errorf("final xfs volume %q is not a real directory", stage.volumeID.value())
	}
	switch {
	case !stageExists && finalExists:
		if !os.SameFile(stagedInfo, finalInfo) {
			return false, fmt.Errorf("final xfs volume %q is not the staged inode", stage.volumeID.value())
		}
		projID, err := readProjectIDFileAtRoot(root, stage.volumeID)
		if err != nil {
			return false, fmt.Errorf("read published xfs project marker: %w", err)
		}
		if projID != stage.projID {
			return false, fmt.Errorf("published xfs marker names project ID %d, expected %d", projID, stage.projID)
		}
		return true, nil
	case stageExists && !finalExists:
		if !os.SameFile(stagedInfo, stageInfo) {
			return false, fmt.Errorf("xfs stage %q changed inode during publication", stage.value())
		}
		return false, nil
	default:
		return false, fmt.Errorf("ambiguous xfs stage publication: stage_exists=%t final_exists=%t",
			stageExists, finalExists)
	}
}

func (x *xfsVolumeManager) publishXFSStage(
	root *os.Root,
	parent *fsidentity.Directory,
	stage xfsStageName,
) error {
	return x.publishXFSStageWith(root, parent, stage, parent.RenameNoReplace)
}

func (x *xfsVolumeManager) publishXFSStageWith(
	root *os.Root,
	parent *fsidentity.Directory,
	stage xfsStageName,
	rename func(oldName, newName string) error,
) error {
	stagedInfo, err := root.Lstat(stage.value())
	if err != nil {
		return fmt.Errorf("stat xfs stage before publication: %w", err)
	}
	if !stagedInfo.IsDir() || stagedInfo.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("xfs stage %q is not a real directory", stage.value())
	}
	publishErr := rename(stage.value(), stage.volumeID.value())
	published, rereadErr := verifyXFSStagePublication(root, stage, stagedInfo)
	if rereadErr != nil {
		ambiguous := fmt.Errorf("%w: verify xfs stage %q publication: %w",
			backendidentity.ErrMutationOutcomeAmbiguous, stage.value(), rereadErr)
		if publishErr == nil {
			return ambiguous
		}
		return errors.Join(fmt.Errorf("publish xfs stage %q: %w", stage.value(), publishErr), ambiguous)
	}
	if !published {
		if publishErr == nil {
			return fmt.Errorf("publish xfs stage %q reported success but the stage remains unpublished", stage.value())
		}
		return fmt.Errorf("publish xfs stage %q: %w", stage.value(), publishErr)
	}
	if err := parent.Sync(); err != nil {
		return fmt.Errorf("%w: xfs stage %q reached its final name but the parent sync failed: %w",
			backendidentity.ErrMutationOutcomeAmbiguous, stage.value(), err)
	}
	return nil
}

// condemnedXFSVolume is the opened directory of one tombstone, as the tree
// removal sees it. emptyCondemnedXFSDirectory, reached only through
// cleanupXFSTombstoneWith, is the only code that mints one, from a
// condemnedXFSRoot. Nothing that holds a live volume can therefore obtain one,
// nor the anchor detach that only it can build (pinned by
// TestDeleteHoldTypesHaveSingleConstructors).
type condemnedXFSVolume struct {
	tombstone  xfsTombstoneName
	dir        *os.File
	device     uint64
	attributes xfsProjectAttributes
}

// removeOptions is the only constructor of the cut-anchor detach. The detach
// is lazy: fstree runs it immediately before the call's first cut, so a tree
// within fstree's depth bound is removed without touching any project
// attribute. fstree lends the anchor only for the hook's call, and reports any
// error the hook returns as fstree.ErrCutRefused.
func (v condemnedXFSVolume) removeOptions() fstree.RemoveOptions {
	return fstree.RemoveOptions{BeforeFirstCut: func(anchor fstree.BorrowedDir) error {
		return anchor.Control(v.detachAnchor)
	}}
}

// detachAnchor detaches the lent cut anchor against the device of the volume
// root this deletion attested. It runs only inside the anchor's loan.
func (v condemnedXFSVolume) detachAnchor(anchorFD int) error {
	return v.attributes.DetachCondemnedAnchor(anchorFD, v.device)
}

// removeEntry removes one top-level entry of the condemned volume, and when it
// is a directory everything beneath it, with fstree's bounded descriptors and
// memory.
func (v condemnedXFSVolume) removeEntry(ctx context.Context, name fstree.Name) (fstree.RemoveReport, error) {
	return fstree.RemoveBeneath(ctx, v.dir, name, v.removeOptions())
}

// xfsRemoveTree removes one top-level entry of a condemned volume and reports
// what it removed, even when it fails part-way. The production implementation
// is removeCondemnedXFSEntry; tests substitute it to fail at chosen entries.
type xfsRemoveTree func(ctx context.Context, volume condemnedXFSVolume, name fstree.Name) (fstree.RemoveReport, error)

type xfsRemove func(root *os.Root, name string) error

// stopHold returns the hold for an attempt whose context has ended before
// step, or nil while it may continue. Every step that starts new work checks
// it first. Its context joins the caller, the Backend's lifetime and the
// attempt's budget, so an attempt stops at whichever ends first; a stopped
// attempt is held, never latched, because the tombstone keeps its authority and
// the next attempt continues from what is on disk.
func stopHold(ctx context.Context, tombstone xfsTombstoneName, step string) error {
	err := ctx.Err()
	if err == nil {
		return nil
	}
	return holdable(holdReasonForContext(err), fmt.Errorf("xfs tombstone %q stopped %s: %w", tombstone.value(), step, err))
}

// usageFailureReason is the reason for a zero-usage proof that ended without
// observing the usage: interrupted, or unreadable.
func usageFailureReason(ctx context.Context, err error) volumeDeleteHoldReason {
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return holdReasonForContext(err)
	case ctx.Err() != nil:
		return holdReasonForContext(ctx.Err())
	default:
		return holdReasonUsageUnprovable
	}
}

// removeCondemnedXFSEntry is the production xfsRemoveTree. Its errors carry at
// most one bounded entry name and a depth, never a path.
func removeCondemnedXFSEntry(ctx context.Context, volume condemnedXFSVolume, name fstree.Name) (fstree.RemoveReport, error) {
	report, err := volume.removeEntry(ctx, name)
	observeTreeRemoval(treeRemovalSiteTombstone, report, err)
	return report, err
}

func removeFromXFSRoot(root *os.Root, name string) error {
	return root.Remove(name)
}

// cleanupXFSTombstoneWith runs one cleanup attempt of tombstone and settles
// its outcome: completed, held (the hold table now records it), or latched.
// The tombstone keeps its project ID on every partial or ambiguous failure.
// The attempt stops at ctx's end; callers bound it (the inline budget, or one
// executor slice). Its only callers are firstDeleteAttempt and
// RetryHeldVolumeDelete (pinned by TestDeleteHoldTypesHaveSingleConstructors).
func (x *xfsVolumeManager) cleanupXFSTombstoneWith(
	ctx context.Context,
	tombstone xfsTombstoneName,
	removeContent xfsRemoveTree,
	removeTombstone xfsRemove,
) tombstoneCleanupOutcome {
	var attempt xfsDeleteAttempt
	err := x.runXFSTombstoneCleanup(ctx, tombstone, removeContent, removeTombstone, &attempt)
	return x.settleXFSTombstoneCleanup(tombstone, attempt, err)
}

// condemnedXFSRoot is one tombstone opened for cleanup. It binds the
// deletion, the tombstone's entry in the volume root, the opened directory
// and its identity, so that the code that removes content, detaches the root
// or clears limits cannot be handed a directory or a project of its caller's
// choosing. Only openXFSTombstone mints one, after it found the deletion
// recorded and attested the directory (pinned by
// TestDeleteHoldTypesHaveSingleConstructors).
type condemnedXFSRoot struct {
	tombstone xfsTombstoneName
	// name is the directory's entry in the volume root.
	name storagePathComponent
	// condemnedDir is the opened directory and condemnedInfo its identity.
	// Their names are unique in the package so that the guard can pin who
	// writes them, also in a literal whose type is elided.
	condemnedDir  *os.Root
	condemnedInfo os.FileInfo
}

// emptyCondemnedXFSDirectory empties one condemned directory with fstree and
// proves it empty and unchanged. It records in attempt whether it removed any
// content, even when it then fails. It is the only place that mints a
// condemnedXFSVolume (pinned by TestDeleteHoldTypesHaveSingleConstructors).
func (x *xfsVolumeManager) emptyCondemnedXFSDirectory(
	ctx context.Context,
	root *os.Root,
	condemned condemnedXFSRoot,
	removeContent xfsRemoveTree,
	attempt *xfsDeleteAttempt,
) error {
	tombstone, dirRoot, dirInfo := condemned.tombstone, condemned.condemnedDir, condemned.condemnedInfo
	label := string(condemned.name)
	markerID, markerErr := readProjectIDFileInVolumeRoot(dirRoot)
	switch {
	case markerErr == nil && markerID != tombstone.projID:
		return fmt.Errorf("xfs tombstone %q encodes project ID %d but volume marker names %d",
			tombstone.value(), tombstone.projID, markerID)
	case markerErr == nil:
	case errors.Is(markerErr, fs.ErrNotExist):
		// A prior attempt may have removed the marker before another entry
		// failed. The parent-durable typed sibling is the surviving authority.
	default:
		return fmt.Errorf("read marker from xfs volume %q under delete authority: %w",
			label, markerErr)
	}
	entries, err := readXFSRootEntries(dirRoot)
	if err != nil {
		return fmt.Errorf("list xfs volume %q under delete authority: %w", label, err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	dirStat, ok := dirInfo.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("stat xfs volume %q under delete authority: no device identity", label)
	}
	dir, err := dirRoot.Open(".")
	if err != nil {
		return fmt.Errorf("open xfs volume %q directory under delete authority: %w", label, err)
	}
	volume := condemnedXFSVolume{
		tombstone:  tombstone,
		dir:        dir,
		device:     dirStat.Dev,
		attributes: x.projectAttributes,
	}
	for _, entry := range entries {
		if err := stopHold(ctx, tombstone, "before removing an entry"); err != nil {
			_ = dir.Close()
			return err
		}
		name, err := fstree.ParseName(entry.Name())
		if err != nil {
			_ = dir.Close()
			return fmt.Errorf("xfs volume %q lists an entry that is not one path component: %w",
				label, err)
		}
		report, err := removeContent(ctx, volume, name)
		if report.Entries > 0 || report.Dirs > 0 {
			attempt.contentRemoved = true
		}
		if err != nil {
			_ = dir.Close()
			return holdable(holdReasonForTreeRemoval(classifyTreeRemoval(err)), fmt.Errorf(
				"remove content of xfs volume %q under tombstone %q: %w",
				label, tombstone.value(), err))
		}
	}
	if err := dir.Close(); err != nil {
		return fmt.Errorf("close xfs volume %q directory after removal: %w", label, err)
	}
	if err := stopHold(ctx, tombstone, "after removing the volume content"); err != nil {
		return err
	}
	if err := syncOSRoot(dirRoot); err != nil {
		return fmt.Errorf("sync emptied xfs volume %q: %w", label, err)
	}
	remaining, err := readXFSRootEntries(dirRoot)
	if err != nil {
		return fmt.Errorf("re-list emptied xfs volume %q: %w", label, err)
	}
	if len(remaining) != 0 {
		return holdable(holdReasonWriterActive, fmt.Errorf(
			"xfs volume %q gained content during removal", label))
	}
	currentInfo, rereadErr := root.Lstat(label)
	if rereadErr != nil {
		return fmt.Errorf("%w: re-read emptied xfs volume %q: %w",
			backendidentity.ErrMutationOutcomeAmbiguous, label, rereadErr)
	}
	if !os.SameFile(dirInfo, currentInfo) {
		return fmt.Errorf("xfs volume %q changed identity during removal", label)
	}
	return nil
}

// cleanupXFSStage consumes an exact, previously registered staging capability.
// It clears the dquot while the typed directory still records which project ID
// is being retired, then removes only an empty-or-marker-only stage. Every
// failure retains the stage and both map entries for an exact retry.
func (x *xfsVolumeManager) cleanupXFSStage(ctx context.Context, stage xfsStageName) (err error) {
	defer func() {
		if err != nil && !errors.Is(err, ErrVolumeMutationRecoveryPending) {
			err = fmt.Errorf("%w: xfs create-stage %q remains authoritative: %w",
				ErrVolumeMutationRecoveryPending, stage.value(), err)
		}
	}()
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return fmt.Errorf("open xfs root for stage cleanup: %w", err)
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()

	finalExists, err := managedDirectoryExistsAtRoot(root, stage.volumeID)
	if err != nil {
		return fmt.Errorf("inspect final volume before xfs stage cleanup: %w", err)
	}
	if finalExists {
		return fmt.Errorf("refuse to clean xfs stage %q while final volume %q exists",
			stage.value(), stage.volumeID.value())
	}
	cleanupProof, err := inspectXFSStageForCleanup(root, stage)
	if err != nil {
		return fmt.Errorf("attest xfs stage %q for cleanup: %w", stage.value(), err)
	}

	x.mu.Lock()
	authorityOK := x.volumeToID[stage.volumeID.value()] == stage.projID &&
		x.activeIDs[stage.projID] == stage.volumeID.value()
	x.mu.Unlock()
	if !authorityOK {
		return fmt.Errorf("refuse to clean xfs stage %q: project-ID authority conflicts with the active map",
			stage.value())
	}

	clearCtx, cancel := newDetachedBoundedContext(ctx, 30*time.Second)
	defer cancel()
	clearCmd := xfsLimitClearCmd(stage.projID)
	if out, err := exec.CommandContext(clearCtx, "xfs_quota", xfsQuotaArgs(clearCmd, x.mountPoint)...).CombinedOutput(); err != nil {
		volumeQuotaClearFailedTotal.Inc()
		return fmt.Errorf("clear xfs project quota for stage %q (id=%d): %w: %s",
			stage.value(), stage.projID, err, out)
	}

	// Re-attest after the external command. An operator or second process must
	// not turn a proven empty stage into deletion authority for arbitrary data.
	cleanupProofAfterClear, err := inspectXFSStageForCleanup(root, stage)
	if err != nil {
		return fmt.Errorf("re-attest xfs stage %q after quota clear: %w", stage.value(), err)
	}
	if !sameXFSStageCleanupProof(cleanupProof, cleanupProofAfterClear) {
		return fmt.Errorf("xfs stage %q changed identity or marker state during quota cleanup", stage.value())
	}
	finalExists, err = managedDirectoryExistsAtRoot(root, stage.volumeID)
	if err != nil {
		return fmt.Errorf("re-inspect final volume after xfs stage quota clear: %w", err)
	}
	if finalExists {
		return fmt.Errorf("final xfs volume %q appeared during stage cleanup", stage.volumeID.value())
	}

	if cleanupProof.markerPresent {
		stageRoot, err := openAttestedXFSStageRoot(root, stage)
		if err != nil {
			return fmt.Errorf("reopen marked xfs stage %q for cleanup: %w", stage.value(), err)
		}
		if err := stageRoot.Remove(projectIDFile); err != nil {
			_ = stageRoot.Close()
			return fmt.Errorf("remove xfs stage %q marker: %w", stage.value(), err)
		}
		if err := syncOSRoot(stageRoot); err != nil {
			_ = stageRoot.Close()
			return fmt.Errorf("sync xfs stage %q after marker removal: %w", stage.value(), err)
		}
		if err := stageRoot.Close(); err != nil {
			return fmt.Errorf("close xfs stage %q after marker removal: %w", stage.value(), err)
		}
	}
	if err := root.Remove(stage.value()); err != nil {
		return fmt.Errorf("remove empty xfs stage %q: %w", stage.value(), err)
	}
	if err := parent.Sync(); err != nil {
		return fmt.Errorf("sync xfs root after removing stage %q: %w", stage.value(), err)
	}

	x.mu.Lock()
	err = x.removeStageAuthorityLocked(stage)
	x.mu.Unlock()
	return err
}

func (x *xfsVolumeManager) failDurableXFSStageCreate(
	ctx context.Context,
	stage xfsStageName,
	cause error,
) error {
	cleanupErr := x.cleanupXFSStage(ctx, stage)
	if cleanupErr == nil {
		return cause
	}
	return errors.Join(
		cause,
		fmt.Errorf("%w: compensate failed xfs create while retaining stage %q: %w",
			ErrVolumeMutationRecoveryPending, stage.value(), cleanupErr),
	)
}

func (x *xfsVolumeManager) reuseExistingVolume(
	ctx context.Context,
	root *os.Root,
	volumeID managedVolumeName,
	quota string,
	ihard int64,
	sizeMB int64,
) (string, error) {
	dirPath := volumeID.hostPath(x.dataPath)
	exists, err := managedDirectoryExistsAtRoot(root, volumeID)
	if err != nil {
		return "", fmt.Errorf("inspect existing xfs volume %s: %w", dirPath, err)
	}
	if !exists {
		return "", fmt.Errorf("existing xfs volume %s disappeared before verification", dirPath)
	}
	volumeRoot, err := openAttestedManagedVolumeRoot(root, volumeID)
	if err != nil {
		return "", fmt.Errorf("open existing xfs volume %s: %w", dirPath, err)
	}
	defer func() { _ = volumeRoot.Close() }()
	projID, err := readProjectIDFileInVolumeRoot(volumeRoot)
	if err != nil {
		return "", fmt.Errorf("read project ID marker for existing volume %s: %w", dirPath, err)
	}

	// Register the marker's authority before issuing any quota command.
	x.mu.Lock()
	registerErr := x.registerProjectIDLocked(volumeID.value(), projID)
	x.mu.Unlock()
	if registerErr != nil {
		return "", fmt.Errorf("register existing xfs volume authority: %w", registerErr)
	}

	if err := x.ensureVolumeRootProject(ctx, volumeRoot, dirPath, projID); err != nil {
		return "", err
	}
	cmd := xfsLimitCmd(projID, quota, ihard)
	if out, err := exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs(cmd, x.mountPoint)...).CombinedOutput(); err != nil {
		return "", fmt.Errorf("xfs_quota limit on existing %s (id=%d, quota=%s): %w: %s", dirPath, projID, quota, err, out)
	}
	x.logger.Debug("reusing existing xfs quota directory", "path", dirPath, "project_id", projID, "quota_mb", sizeMB)
	return dirPath, nil
}

func (x *xfsVolumeManager) Create(ctx context.Context, id string, sizeMB int64) (string, bool, error) {
	volumeID, err := parseManagedVolumeName(id)
	if err != nil {
		return "", false, fmt.Errorf("validate xfs volume ID for create: %w", err)
	}
	dirPath := volumeID.hostPath(x.dataPath)
	quota := fmt.Sprintf("%dm", sizeMB)
	ihard := inodeHardLimit(sizeMB, x.minAvgFileBytes)
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return "", false, fmt.Errorf("open xfs volume root %s: %w", x.dataPath, err)
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()

	finalExists, err := managedDirectoryExistsAtRoot(root, volumeID)
	if err != nil {
		return "", false, fmt.Errorf("inspect final xfs volume %s: %w", dirPath, err)
	}
	if finalExists {
		if stage, known := x.durableStage(volumeID); known {
			stageExists, statErr := root.Lstat(stage.value())
			if statErr == nil && stageExists != nil {
				return "", false, fmt.Errorf("xfs final volume %q and durable stage %q coexist",
					volumeID.value(), stage.value())
			}
			if statErr != nil && !errors.Is(statErr, fs.ErrNotExist) {
				return "", false, fmt.Errorf("stat durable xfs stage %q: %w", stage.value(), statErr)
			}
		}
		resultPath, reuseErr := x.reuseExistingVolume(ctx, root, volumeID, quota, ihard, sizeMB)
		if reuseErr == nil {
			if stage, known := x.durableStage(volumeID); known {
				x.forgetDurableStage(stage)
			}
		}
		return resultPath, false, reuseErr
	}

	// Reserve the ID before naming the stage; the name is the durable allocation
	// record once the parent directory is synced.
	projID, createdProjectID, err := x.reserveProjectID(ctx, volumeID.value())
	if err != nil {
		return "", false, err
	}
	stage, err := newXFSStageName(projID, volumeID)
	if err != nil {
		x.releaseCreatedProjectID(createdProjectID)
		return "", false, err
	}
	createdStage, err := createXFSStageDirectory(root, stage)
	if err != nil {
		x.releaseCreatedProjectID(createdProjectID)
		return "", false, fmt.Errorf("create xfs stage %s: %w", stage.hostPath(x.dataPath), err)
	}
	if createdStage == nil {
		known, ok := x.durableStage(volumeID)
		if !ok || known != stage {
			x.releaseCreatedProjectID(createdProjectID)
			return "", false, fmt.Errorf("%w: refuse untracked preexisting xfs stage %q",
				ErrVolumeMutationRecoveryPending, stage.value())
		}
	} else {
		if err := parent.Sync(); err != nil {
			rollbackErr := x.rollbackUndurableStage(root, parent, createdStage, createdProjectID, "parent_sync")
			return "", false, errors.Join(
				fmt.Errorf("sync xfs root after creating stage %q: %w", stage.value(), err),
				rollbackErr,
			)
		}
		if err := x.rememberDurableStage(stage); err != nil {
			return "", false, fmt.Errorf("%w: %w: record parent-durable xfs create-stage %q: %w",
				ErrVolumeMutationRecoveryPending,
				backendidentity.ErrMutationOutcomeAmbiguous,
				stage.value(), err)
		}
	}

	if err := ensureXFSStageMarker(root, stage); err != nil {
		return "", false, x.failDurableXFSStageCreate(
			ctx, stage, fmt.Errorf("prepare xfs stage marker %q: %w", stage.value(), err),
		)
	}
	stagePath := parent.DisplayPath(stage.value())
	cmd := xfsProjectSetupCmd(filepath.Dir(stagePath), stage)
	if out, err := exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs(cmd, x.mountPoint)...).CombinedOutput(); err != nil {
		return "", false, x.failDurableXFSStageCreate(
			ctx,
			stage,
			fmt.Errorf("xfs_quota project setup for stage %s (id=%d): %w: %s", stagePath, projID, err, out),
		)
	}
	cmd = xfsLimitCmd(projID, quota, ihard)
	if out, err := exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs(cmd, x.mountPoint)...).CombinedOutput(); err != nil {
		return "", false, x.failDurableXFSStageCreate(
			ctx,
			stage,
			fmt.Errorf("xfs_quota limit for stage %s (id=%d, quota=%s): %w: %s", stagePath, projID, quota, err, out),
		)
	}
	if _, err := inspectXFSStage(root, stage); err != nil {
		return "", false, x.failDurableXFSStageCreate(
			ctx, stage, fmt.Errorf("re-attest xfs stage before publication: %w", err),
		)
	}
	if err := x.publishXFSStage(root, parent, stage); err != nil {
		return "", false, x.failDurableXFSStageCreate(ctx, stage, err)
	}
	x.forgetDurableStage(stage)

	x.logger.Debug("created xfs project quota directory", "path", dirPath, "project_id", projID, "quota_mb", sizeMB)
	return dirPath, true, nil
}

// ensureVolumeRootProject checks the descriptor-rooted kernel attributes before
// setting limits. Correctly tagged roots need no project setup; repair touches
// only the root and is checked again before accepting it. This keeps startup and
// reuse independent of the number of tenant entries and of live file churn.
func (x *xfsVolumeManager) ensureVolumeRootProject(
	ctx context.Context,
	volumeRoot *os.Root,
	dirPath string,
	projID uint32,
) error {
	attr, err := x.projectAttributes.ReadProjectAttributes(volumeRoot)
	if err != nil {
		return fmt.Errorf("read xfs root project attributes for %s: %w", dirPath, err)
	}
	if attr.ProjectID == projID && attr.XFlags&linuxFSXFlagProjInherit != 0 {
		return nil
	}
	previousProjectID, previousFlags := attr.ProjectID, attr.XFlags
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := x.projectAttributes.SetProjectID(volumeRoot, projID); err != nil {
		return fmt.Errorf("xfs root project setup for %s (id=%d): %w", dirPath, projID, err)
	}
	attr, err = x.projectAttributes.ReadProjectAttributes(volumeRoot)
	if err != nil {
		return fmt.Errorf("verify xfs root project attributes for %s: %w", dirPath, err)
	}
	if attr.ProjectID != projID || attr.XFlags&linuxFSXFlagProjInherit == 0 {
		return fmt.Errorf("xfs root project setup for %s did not establish project %d with inheritance (id=%d, xflags=%#x)",
			dirPath, projID, attr.ProjectID, attr.XFlags)
	}
	x.logger.Warn("repaired xfs volume root project attributes; descendants require offline verification",
		"path", dirPath, "project_id", projID,
		"previous_project_id", previousProjectID, "previous_xflags", previousFlags)
	return nil
}

// EnsureQuota verifies the volume root's project association and inheritance,
// then re-applies block (bhard) and inode (ihard) limits using the project ID in
// .fred-project-id. A missing association is repaired on the root only, never
// by walking tenant data. It answers volumeQuotaAbsent if the directory is
// absent (never creates), so a concurrent deprovision is never resurrected,
// and volumeQuotaDeletePending, touching nothing, for a name whose deletion is
// pending.
func (x *xfsVolumeManager) EnsureQuota(ctx context.Context, id string, sizeMB int64) (volumeQuotaOutcome, error) {
	volumeID, err := parseManagedVolumeName(id)
	if err != nil {
		return 0, fmt.Errorf("validate xfs volume ID for quota: %w", err)
	}
	dirPath := volumeID.hostPath(x.dataPath)
	root, err := os.OpenRoot(x.dataPath)
	if err != nil {
		return 0, fmt.Errorf("open xfs volume root %s: %w", x.dataPath, err)
	}
	defer func() { _ = root.Close() }()
	info, err := root.Lstat(volumeID.value())
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return volumeQuotaAbsent, nil // vanished (e.g. concurrent deprovision): nothing to enforce
		}
		return 0, fmt.Errorf("stat volume dir %s: %w", dirPath, err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return 0, fmt.Errorf("existing xfs volume %s is not a real directory", dirPath)
	}
	volumeRoot, err := openAttestedManagedVolumeRoot(root, volumeID)
	if err != nil {
		return 0, fmt.Errorf("open existing xfs volume %s: %w", dirPath, err)
	}
	defer func() { _ = volumeRoot.Close() }()
	projID, err := readProjectIDFileInVolumeRoot(volumeRoot)
	if err != nil {
		return 0, fmt.Errorf("read project ID marker for %s: %w", dirPath, err)
	}

	x.mu.Lock()
	registerErr := x.registerProjectIDLocked(volumeID.value(), projID)
	x.mu.Unlock()
	if registerErr != nil {
		return 0, fmt.Errorf("register existing xfs volume authority: %w", registerErr)
	}

	if err := x.ensureVolumeRootProject(ctx, volumeRoot, dirPath, projID); err != nil {
		return 0, err
	}
	limitCmd := xfsLimitCmd(projID, fmt.Sprintf("%dm", sizeMB), inodeHardLimit(sizeMB, x.minAvgFileBytes))
	if out, err := exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs(limitCmd, x.mountPoint)...).CombinedOutput(); err != nil {
		return 0, fmt.Errorf("xfs_quota limit for %s (id=%d): %w: %s", dirPath, projID, err, out)
	}
	x.logger.Debug("re-applied xfs project quota", "path", dirPath, "project_id", projID, "quota_mb", sizeMB)
	return volumeQuotaApplied, nil
}

// Destroy deletes one managed volume by renaming it to its tombstone
// (destroyByRename). The synced rename commits the deletion and frees the
// volume's name; the caller's ownership check happened before it. Destroy
// answers nil from then on, whatever the tombstone's cleanup reaches, and that
// answer reaches its caller only through afterVolumeDestroy, which first
// publishes the bound that admission counts for the tombstone.
//
// The read that sizes the tombstone and the first cleanup attempt run inline
// and share liveXFSDeleteBudget, which ends early when the caller or the
// Backend stops; a size read that does not answer in time leaves the volume
// as it is. Only while a starting Backend
// defers deletions (from Start's entry until its hold executor runs) is it not
// attempted at all, and the tombstone held at once. Only the hold executor
// (RetryHeldVolumeDelete) runs held work.
//
// A name whose volume is already gone has nothing to delete and answers nil;
// the tombstones that carried it are the executor's.
func (x *xfsVolumeManager) Destroy(ctx context.Context, id string) error {
	return x.destroyWith(ctx, id, removeCondemnedXFSEntry)
}

func (x *xfsVolumeManager) destroyWith(ctx context.Context, id string, removeAll xfsRemoveTree) error {
	return x.destroyWithin(ctx, id, removeAll, liveXFSDeleteBudget)
}

// destroyWithin is Destroy with its inline budget given: the time the read
// that sizes the tombstone and the first cleanup attempt may take together.
func (x *xfsVolumeManager) destroyWithin(
	ctx context.Context,
	id string,
	removeAll xfsRemoveTree,
	inlineBudget time.Duration,
) error {
	volumeID, err := parseManagedVolumeName(id)
	if err != nil {
		return fmt.Errorf("validate xfs volume ID for destroy: %w", err)
	}
	dirPath := volumeID.hostPath(x.dataPath)
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return fmt.Errorf("open xfs volume root %s: %w", x.dataPath, err)
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()
	exists, err := managedDirectoryExistsAtRoot(root, volumeID)
	if err != nil {
		return fmt.Errorf("stat xfs volume %s for destroy: %w", dirPath, err)
	}
	if stage, known := x.durableStage(volumeID); known {
		stageInfo, statErr := root.Lstat(stage.value())
		switch {
		case statErr == nil && exists:
			return fmt.Errorf("refuse to destroy xfs volume %q while durable stage %q coexists",
				volumeID.value(), stage.value())
		case statErr == nil:
			if !stageInfo.IsDir() || stageInfo.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("durable xfs stage %q is not a real directory", stage.value())
			}
			return x.cleanupXFSStage(ctx, stage)
		case !errors.Is(statErr, fs.ErrNotExist):
			return fmt.Errorf("stat durable xfs stage %q for destroy: %w", stage.value(), statErr)
		case !exists:
			return fmt.Errorf("durable xfs stage %q and final volume %q are both absent; refusing ambiguous cleanup",
				stage.value(), volumeID.value())
		}
	}
	if recovered, known := x.recoveredStage(volumeID); known {
		return fmt.Errorf("xfs volume %q has startup-recovered stage %q; startup recovery must clean it",
			volumeID.value(), recovered.stage.value())
	}

	// Resolve the projID before recursive removal: its .fred-project-id marker is
	// the original authority. Deletion starts only after a separate typed sibling
	// has made that project/name authority parent-durable.
	if exists {
		// A canonical-looking plain directory is not sufficient deletion
		// authority. Require the same real-directory and marker proof used by
		// startup inventory before removing any tenant data. The attestation is
		// a read; it runs to its answer even if the caller has stopped, and the
		// removal below then stops at once.
		if err := x.AttestManagedVolume(context.WithoutCancel(ctx), volumeID); err != nil {
			return fmt.Errorf("attest xfs volume %s for destroy: %w", dirPath, err)
		}
	}
	projID, hasProjID := x.resolveProjectID(root, volumeID)
	if exists && !hasProjID {
		return fmt.Errorf("refuse to destroy xfs volume %s: project ID authority conflicts with the active map", dirPath)
	}

	if exists {
		// Register the exact marker before minting the durable delete capability.
		// Validate normally populated both maps at startup; this also keeps direct,
		// isolated manager use safe and makes a partial deletion retryable in-process.
		x.mu.Lock()
		registerErr := x.registerProjectIDLocked(volumeID.value(), projID)
		x.mu.Unlock()
		if registerErr != nil {
			return fmt.Errorf("register xfs volume authority before destroy: %w", registerErr)
		}
	} else if !hasProjID {
		// Distinguish an idempotent already-gone volume from a corrupt one-sided
		// in-memory authority map. Silently dropping the latter could make its
		// project ID reusable while an open-unlinked inode is still charged to it.
		x.mu.Lock()
		_, mapped, mapErr := x.mappedProjectIDLocked(volumeID.value())
		x.mu.Unlock()
		if mapErr != nil {
			return fmt.Errorf("validate absent xfs volume authority before destroy: %w", mapErr)
		}
		if mapped {
			return fmt.Errorf("absent xfs volume %q has project-ID authority that could not be resolved",
				volumeID.value())
		}
		x.logger.Debug("xfs quota directory already absent", "path", dirPath)
		return nil
	}

	// The deletion is committed by renaming the volume to its tombstone. Even
	// if the final directory disappeared out-of-band before this call, the live
	// collision-checked map still proves which dquot belongs to the volume: an
	// empty tombstone then carries that authority, because an open-unlinked
	// project inode can still consume and grow after its pathname is gone, and
	// a limit must never be cleared merely because the namespace is absent.
	return x.destroyByRename(ctx, root, parent, volumeID, projID, exists, removeAll, inlineBudget)
}

// firstDeleteAttempt runs the first cleanup attempt of a freshly durable
// tombstone inline under liveXFSDeleteBudget, or, while a starting Backend defers
// deletions, holds it at once without attempting it so that Start never waits
// on a tenant tree.
func (x *xfsVolumeManager) firstDeleteAttempt(
	ctx context.Context,
	tombstone xfsTombstoneName,
	removeContent xfsRemoveTree,
) error {
	if x.deletesDeferred() {
		outcome := x.recordXFSTombstoneOutcome(tombstone, xfsDeleteAttempt{},
			holdable(holdReasonDeadline, errInlineDeleteDeferred), false)
		return outcome.destroyAnswer()
	}
	budget, cancel := context.WithTimeout(ctx, liveXFSDeleteBudget)
	defer cancel()
	return x.cleanupXFSTombstoneWith(budget, tombstone, removeContent, removeFromXFSRoot).destroyAnswer()
}

// ListForProof is the on-disk listing united with every name whose deletion
// has not settled its caller (a volume renamed to a tombstone that is not yet
// acknowledged as counted), sorted and de-duplicated. The latch used to keep
// consumers from reading such a name's absence as completion; this listing now
// does (ENG-1117). The registry is read after the disk, so a tombstone
// recorded between the two reads cannot hide a name the listing missed.
func (x *xfsVolumeManager) ListForProof(ctx context.Context) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	listed, err := x.rootWatch.listForProof(x.dataPath)
	if err != nil {
		return nil, err
	}
	x.mu.Lock()
	deleting := x.removalVisibleDeleteNamesLocked()
	x.mu.Unlock()
	return unionSortedNames(listed, deleting), nil
}

// AttestManagedVolume proves that the exact XFS volume entry is a real
// directory with a descriptor-read, regular, non-symlink project marker and a
// nonzero project ID. Validate rebuilds the in-memory map from the same marker;
// this narrower method lets the storage-identity proof repeat the check under
// its caller-owned deadline immediately before publication.
//
// It also accepts a name that is absent because its volume was renamed to a
// tombstone admission does not count yet (ENG-1117): the inventory proof
// keeps listing that name until then. Such a name has no directory, so the
// attestation says nothing a launch could bind; a launch reaches a volume
// through Create, which makes a new one under the name.
func (x *xfsVolumeManager) AttestManagedVolume(ctx context.Context, name managedVolumeName) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := os.OpenRoot(x.dataPath)
	if err != nil {
		return fmt.Errorf("open xfs volume root %s: %w", x.dataPath, err)
	}
	defer func() { _ = root.Close() }()
	exists, err := managedDirectoryExistsAtRoot(root, name)
	if err != nil {
		return fmt.Errorf("stat xfs volume %s: %w", name.hostPath(x.dataPath), err)
	}
	if !exists {
		return x.attestAbsentDeletingVolume(root, name)
	}
	if _, markerErr := readProjectIDFileAtRoot(root, name); markerErr != nil {
		return fmt.Errorf("read xfs project ID marker for %s: %w", name.hostPath(x.dataPath), markerErr)
	}
	return nil
}

// attestAbsentDeletingVolume attests a name ListForProof lists although its
// directory is gone: a volume renamed to a tombstone that admission does not
// count yet. Each such tombstone must still be the attested directory that
// reserves its project. Any other absent name is an error.
func (x *xfsVolumeManager) attestAbsentDeletingVolume(root *os.Root, name managedVolumeName) error {
	x.mu.Lock()
	tombstones := x.uncountedTombstonesOfLocked(name)
	x.mu.Unlock()
	if len(tombstones) == 0 {
		return fmt.Errorf("xfs volume %s does not exist", name.hostPath(x.dataPath))
	}
	for _, tombstone := range tombstones {
		if err := inspectXFSTombstone(root, tombstone); err != nil {
			return fmt.Errorf("attest xfs tombstone %q of absent volume %s: %w",
				tombstone.value(), name.hostPath(x.dataPath), err)
		}
	}
	return nil
}

func (x *xfsVolumeManager) mappedProjectIDLocked(volumeID string) (uint32, bool, error) {
	reverseID, reverseOK := x.volumeToID[volumeID]
	forwardID := uint32(0)
	forwardCount := 0
	for projID, owner := range x.activeIDs {
		if owner == volumeID {
			forwardID = projID
			forwardCount++
		}
	}
	if forwardCount > 1 {
		return 0, false, fmt.Errorf("xfs volume %q has multiple forward project-ID mappings", volumeID)
	}
	if reverseOK != (forwardCount == 1) {
		return 0, false, fmt.Errorf("xfs volume %q has one-sided project-ID authority", volumeID)
	}
	if !reverseOK {
		return 0, false, nil
	}
	if reverseID == 0 || forwardID != reverseID || x.activeIDs[reverseID] != volumeID {
		return 0, false, fmt.Errorf("xfs volume %q has inconsistent project-ID authority", volumeID)
	}
	return reverseID, true, nil
}

// commitXFSVolumeRename renames one already-attested managed volume to another
// managed name and proves the result: the destination must hold the volume's
// project marker, unchanged.
func commitXFSVolumeRename(
	root *os.Root,
	oldVolume, newVolume managedVolumeName,
	projID uint32,
	sourceInfo os.FileInfo,
	rename func(string, string) error,
	syncParent func() error,
) error {
	return commitXFSDirectoryRename(root, xfsDirectoryRename{
		oldName:    storagePathComponent(oldVolume),
		newName:    storagePathComponent(newVolume),
		sourceInfo: sourceInfo,
		attestDestination: func() error {
			newProjID, err := readProjectIDFileAtRoot(root, newVolume)
			if err != nil {
				return fmt.Errorf("attest renamed xfs volume: %w", err)
			}
			if newProjID != projID {
				return fmt.Errorf("renamed xfs marker changed from project ID %d to %d", projID, newProjID)
			}
			return nil
		},
	}, rename, syncParent)
}

// xfsDirectoryRename is one rename of an attested directory to another name
// in the volume root. Both names are validated path components, so neither
// can leave the root.
//
// The type does not itself prove that attestDestination looks at newName, or
// that sourceInfo was read from oldName. Only a wrapper that binds all four to
// one operation may build it: commitXFSVolumeRename and
// commitXFSTombstoneRename are the only ones, pinned by
// TestDeleteHoldTypesHaveSingleConstructors. A new kind of rename gets its own
// wrapper there, not a literal at its call site.
type xfsDirectoryRename struct {
	oldName, newName storagePathComponent
	// sourceInfo is the directory the caller attested under oldName. The
	// rename is committed only when newName is that same inode.
	sourceInfo os.FileInfo
	// attestDestination proves what the caller requires of the directory
	// once it is under newName. Its error makes the outcome ambiguous.
	attestDestination func() error
}

// commitXFSDirectoryRename crosses the filesystem publication boundary for one
// already-attested source. A rename syscall error is not by itself proof that
// the namespace stayed unchanged: re-read both names and accept a committed
// result only when the destination is the exact source inode and passes the
// caller's attestation. Once committed, failure to verify or sync the parent
// leaves crash durability unknown and is therefore a typed ambiguous outcome.
func commitXFSDirectoryRename(
	root *os.Root,
	commit xfsDirectoryRename,
	rename func(string, string) error,
	syncParent func() error,
) error {
	oldName, newName := string(commit.oldName), string(commit.newName)
	// Refused before anything is renamed: found afterwards, either would be
	// an ambiguous outcome of this function's own making.
	if commit.sourceInfo == nil || commit.attestDestination == nil {
		return fmt.Errorf("refuse to rename xfs volume %q to %q without an attested source and a destination attestation",
			oldName, newName)
	}
	renameErr := rename(oldName, newName)
	joinAmbiguity := func(ambiguous error) error {
		if renameErr == nil {
			return ambiguous
		}
		return errors.Join(
			fmt.Errorf("rename xfs volume %q to %q: %w", oldName, newName, renameErr),
			ambiguous,
		)
	}

	oldInfo, oldErr := root.Lstat(oldName)
	newInfo, newErr := root.Lstat(newName)
	oldExists := oldErr == nil
	newExists := newErr == nil
	if oldErr != nil && !errors.Is(oldErr, fs.ErrNotExist) {
		return joinAmbiguity(fmt.Errorf("%w: re-read old xfs volume after rename: %w",
			backendidentity.ErrMutationOutcomeAmbiguous, oldErr))
	}
	if newErr != nil && !errors.Is(newErr, fs.ErrNotExist) {
		return joinAmbiguity(fmt.Errorf("%w: re-read destination xfs volume after rename: %w",
			backendidentity.ErrMutationOutcomeAmbiguous, newErr))
	}

	switch {
	case oldExists && !newExists:
		if !oldInfo.IsDir() || oldInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(commit.sourceInfo, oldInfo) {
			return fmt.Errorf("%w: xfs rename source %q changed identity while the destination remained absent",
				backendidentity.ErrMutationOutcomeAmbiguous, oldName)
		}
		if renameErr == nil {
			return fmt.Errorf("%w: xfs rename %q to %q reported success but the source remains",
				backendidentity.ErrMutationOutcomeAmbiguous, oldName, newName)
		}
		return fmt.Errorf("rename xfs volume %q to %q: %w", oldName, newName, renameErr)
	case !oldExists && newExists:
		if !newInfo.IsDir() || newInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(commit.sourceInfo, newInfo) {
			return fmt.Errorf("%w: xfs rename destination %q is not the attested source inode",
				backendidentity.ErrMutationOutcomeAmbiguous, newName)
		}
		if err := commit.attestDestination(); err != nil {
			return fmt.Errorf("%w: %w", backendidentity.ErrMutationOutcomeAmbiguous, err)
		}
	default:
		return joinAmbiguity(fmt.Errorf("%w: ambiguous xfs rename result: old_exists=%t new_exists=%t",
			backendidentity.ErrMutationOutcomeAmbiguous, oldExists, newExists))
	}

	if err := syncParent(); err != nil {
		return fmt.Errorf("%w: xfs volume %q reached destination %q but the parent sync failed: %w",
			backendidentity.ErrMutationOutcomeAmbiguous, oldName, newName, err)
	}
	return nil
}

// RenameVolume renames the volume directory and updates the in-memory
// projectID maps so subsequent Create/Destroy calls on the new name
// resolve to the same XFS project ID (preserving the quota and the
// .fred-project-id marker file inside the directory).
//
// xfs project metadata is keyed by inode and survives a directory
// rename, so no xfs_quota reapplication is needed. The maps are updated
// atomically under x.mu after a successful descriptor-rooted rename so a
// concurrent Create on the new name cannot observe an inconsistent state.
func (x *xfsVolumeManager) RenameVolume(ctx context.Context, oldName, newName string) error {
	oldVolume, err := parseManagedVolumeName(oldName)
	if err != nil {
		return fmt.Errorf("validate old xfs volume ID for rename: %w", err)
	}
	newVolume, err := parseManagedVolumeName(newName)
	if err != nil {
		return fmt.Errorf("validate new xfs volume ID for rename: %w", err)
	}
	if oldVolume == newVolume {
		return errors.New("old and new xfs volume names must differ")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return fmt.Errorf("open xfs volume root %s: %w", x.dataPath, err)
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()
	// The lock covers stage refusal, prevalidation, the no-replace rename and
	// the checked map transition. No local Create/Destroy can publish map
	// authority for either name while this decision is in progress.
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, candidate := range []managedVolumeName{oldVolume, newVolume} {
		if pending := x.pendingMutationNamesLocked(candidate); len(pending) != 0 {
			return fmt.Errorf("refuse to rename xfs volume %q while volume mutation %s is pending",
				candidate.value(), strings.Join(pending, ", "))
		}
	}
	oldExists, oldStatErr := managedDirectoryExistsAtRoot(root, oldVolume)
	newExists, newStatErr := managedDirectoryExistsAtRoot(root, newVolume)
	if oldStatErr != nil {
		return fmt.Errorf("stat old xfs volume %s: %w", oldVolume.hostPath(x.dataPath), oldStatErr)
	}
	if newStatErr != nil {
		return fmt.Errorf("stat new xfs volume %s: %w", newVolume.hostPath(x.dataPath), newStatErr)
	}
	if oldExists == newExists {
		if oldExists {
			return fmt.Errorf("both old (%s) and new (%s) xfs volume paths exist; manual intervention required",
				oldVolume.hostPath(x.dataPath), newVolume.hostPath(x.dataPath))
		}
		return fmt.Errorf("neither old (%s) nor new (%s) xfs volume path exists",
			oldVolume.hostPath(x.dataPath), newVolume.hostPath(x.dataPath))
	}
	physicalVolume := oldVolume
	if newExists {
		physicalVolume = newVolume
	}
	physicalInfo, err := root.Lstat(physicalVolume.value())
	if err != nil {
		return fmt.Errorf("stat xfs volume before rename: %w", err)
	}
	projID, err := readProjectIDFileAtRoot(root, physicalVolume)
	if err != nil {
		return fmt.Errorf("attest xfs volume before rename: %w", err)
	}

	oldID, oldMapped, err := x.mappedProjectIDLocked(oldVolume.value())
	if err != nil {
		return fmt.Errorf("validate old xfs rename authority: %w", err)
	}
	newID, newMapped, err := x.mappedProjectIDLocked(newVolume.value())
	if err != nil {
		return fmt.Errorf("validate destination xfs rename authority: %w", err)
	}
	if oldMapped && oldID != projID {
		return fmt.Errorf("old xfs volume %q maps to project ID %d, marker names %d",
			oldVolume.value(), oldID, projID)
	}
	if newMapped && newID != projID {
		return fmt.Errorf("destination xfs volume %q maps to project ID %d, marker names %d",
			newVolume.value(), newID, projID)
	}
	if oldMapped && newMapped {
		return fmt.Errorf("old and destination xfs volume names both carry project-ID authority")
	}
	if owner, ok := x.activeIDs[projID]; ok && owner != oldVolume.value() && owner != newVolume.value() {
		return fmt.Errorf("xfs project ID %d is owned by foreign volume %q", projID, owner)
	}
	if oldExists && newMapped {
		return fmt.Errorf("destination xfs volume %q already has project-ID authority before rename",
			newVolume.value())
	}

	if oldExists {
		if err := commitXFSVolumeRename(
			root,
			oldVolume,
			newVolume,
			projID,
			physicalInfo,
			parent.RenameNoReplace,
			parent.Sync,
		); err != nil {
			return err
		}
	} else {
		// Idempotent retry: this invocation did not mutate the namespace, so a
		// failed attestation is an ordinary refusal rather than a newly ambiguous
		// side effect.
		newInfo, err := root.Lstat(newVolume.value())
		if err != nil {
			return fmt.Errorf("re-read destination xfs volume on rename retry: %w", err)
		}
		if !newInfo.IsDir() || newInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(physicalInfo, newInfo) {
			return fmt.Errorf("destination xfs volume %q changed identity during rename retry", newVolume.value())
		}
		newProjID, err := readProjectIDFileAtRoot(root, newVolume)
		if err != nil {
			return fmt.Errorf("attest renamed xfs volume on retry: %w", err)
		}
		if newProjID != projID {
			return fmt.Errorf("renamed xfs marker changed from project ID %d to %d", projID, newProjID)
		}
	}

	if oldMapped {
		delete(x.volumeToID, oldVolume.value())
	}
	delete(x.activeIDs, projID)
	x.activeIDs[projID] = newVolume.value()
	x.volumeToID[newVolume.value()] = projID
	return nil
}

// HostPath returns the absolute path of the volume directory under the
// configured data path. The directory may or may not exist; callers use it
// only to address a validated managed-volume identity before creation or
// while executing an authority-bound rename.
func (x *xfsVolumeManager) HostPath(name string) string {
	volumeID, err := parseManagedVolumeName(name)
	if err != nil {
		return rejectedManagedVolumeHostPath(x.dataPath, name)
	}
	return volumeID.hostPath(x.dataPath)
}

// Kind identifies the xfs backend.
func (x *xfsVolumeManager) Kind() string { return "xfs" }

// xfsBlockBytes is the XFS quota report block unit (1 KiB blocks).
const xfsBlockBytes = 1024

// Usage returns the project's used bytes from the XFS project-quota report.
// The "Used" column is in 1 KiB blocks; multiply by xfsBlockBytes. XFS quota
// accounting is kernel-maintained and real-time (no rescan). Must use
// `xfs_quota -x`; generic quota/repquota do not work with XFS project quotas.
func (x *xfsVolumeManager) Usage(ctx context.Context, id string) (int64, error) {
	volumeID, err := parseManagedVolumeName(id)
	if err != nil {
		return 0, fmt.Errorf("validate xfs volume ID for usage: %w", err)
	}
	dirPath := volumeID.hostPath(x.dataPath)
	root, err := os.OpenRoot(x.dataPath)
	if err != nil {
		return 0, fmt.Errorf("open xfs volume root %s: %w", x.dataPath, err)
	}
	defer func() { _ = root.Close() }()
	projID, err := readProjectIDFileAtRoot(root, volumeID)
	if err != nil {
		return 0, fmt.Errorf("read project ID marker for %s: %w", dirPath, err)
	}
	row, err := x.readProjectQuotaRow(ctx, projID, xfsQuotaBlocks)
	if err != nil {
		return 0, fmt.Errorf("read used blocks for proj %d under %s: %w", projID, dirPath, err)
	}
	used, err := row.usageBytes()
	if err != nil {
		return 0, fmt.Errorf("measure volume usage under %s: %w", dirPath, err)
	}
	return used, nil
}

// usageBytes requires positive evidence of a block measurement. An absent
// project can settle a deletion, but cannot establish that a volume fits.
func (row xfsProjectQuotaRow) usageBytes() (int64, error) {
	if !row.parsedFromReport || row.quotaResource != xfsQuotaBlocks {
		return 0, errors.New("volume usage requires a parsed XFS block report")
	}
	if !row.found {
		return 0, fmt.Errorf("project id %d not found in xfs_quota report output", row.projID)
	}
	if row.used < 0 || row.used > math.MaxInt64/xfsBlockBytes {
		return 0, fmt.Errorf("project %d usage of %d blocks is outside the supported byte range", row.projID, row.used)
	}
	return row.used * xfsBlockBytes, nil
}

// parseXfsReportRow is the only constructor of xfsProjectQuotaRow. It parses
// the numeric row of exactly projID from `report -p -n -N` output of
// resource, and records that resource on the row:
//
//	#<projid>   <used>   <soft>   <hard>   <warn/grace>
//
// Every row's project ID must be numeric, projID may appear at most once, and
// its used value, and its hard limit when the row carries the limit columns,
// must be non-negative integers.
func parseXfsReportRow(out string, projID uint32, resource xfsQuotaResource) (xfsProjectQuotaRow, error) {
	if resource.flag() == "" {
		return xfsProjectQuotaRow{}, fmt.Errorf("unsupported xfs project quota resource %d", resource)
	}
	want := strconv.FormatUint(uint64(projID), 10)
	row := xfsProjectQuotaRow{projID: projID, quotaResource: resource, parsedFromReport: true}
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) < 2 {
			return xfsProjectQuotaRow{}, fmt.Errorf("malformed xfs_quota report row %q", line)
		}
		first := strings.TrimPrefix(fields[0], "#")
		numericID, idErr := strconv.ParseUint(first, 10, 32)
		if idErr != nil {
			return xfsProjectQuotaRow{}, fmt.Errorf("xfs_quota report returned nonnumeric project ID %q: %w", fields[0], idErr)
		}
		if strconv.FormatUint(numericID, 10) != want {
			continue
		}
		used, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return xfsProjectQuotaRow{}, fmt.Errorf("parse project %d used value %q: %w", projID, fields[1], err)
		}
		if used < 0 {
			return xfsProjectQuotaRow{}, fmt.Errorf("project %d has negative used value %d", projID, used)
		}
		if row.found {
			return xfsProjectQuotaRow{}, fmt.Errorf("project id %d appears more than once in xfs_quota report output", projID)
		}
		row.found, row.used = true, used
		if len(fields) >= 4 {
			hard, err := strconv.ParseInt(fields[3], 10, 64)
			if err != nil || hard < 0 {
				return xfsProjectQuotaRow{}, fmt.Errorf("parse project %d hard limit %q: invalid", projID, fields[3])
			}
			row.hard, row.limitsKnown = hard, true
		}
	}
	return row, nil
}

// xfsQuotaReport keeps the machine-readable channel distinct from diagnostics.
// A caller can accept a strictly parsed exact row while refusing to treat an
// empty stdout as authoritative absence when the tool also emitted a warning.
type xfsQuotaReport struct {
	stdout     []byte
	diagnostic string
}

func runXFSQuotaReport(ctx context.Context, command, mountPoint string) (xfsQuotaReport, error) {
	process := exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs(command, mountPoint)...)
	var stderr strings.Builder
	process.Stderr = &stderr
	stdout, err := process.Output()
	diagnostic := strings.TrimSpace(stderr.String())
	if err != nil {
		if diagnostic == "" {
			return xfsQuotaReport{}, err
		}
		return xfsQuotaReport{}, fmt.Errorf("%w: stderr: %s", err, diagnostic)
	}
	return xfsQuotaReport{stdout: stdout, diagnostic: diagnostic}, nil
}

func (x *xfsVolumeManager) readProjectQuotaUsage(ctx context.Context, projID uint32, resource xfsQuotaResource) (int64, error) {
	row, err := x.readProjectQuotaRow(ctx, projID, resource)
	if err != nil {
		return 0, err
	}
	return row.used, nil
}

// readProjectQuotaRow reads projID's exact report row for resource. A
// missing row is an authoritative absence (no initialized dquot, so neither
// usage nor a limit) only when xfs_quota emitted no diagnostic.
func (x *xfsVolumeManager) readProjectQuotaRow(
	ctx context.Context, projID uint32, resource xfsQuotaResource,
) (xfsProjectQuotaRow, error) {
	if resource.flag() == "" {
		return xfsProjectQuotaRow{}, fmt.Errorf("unsupported xfs project quota resource %d", resource)
	}
	command := xfsProjectReportCmd(resource.flag(), projID)
	report, err := runXFSQuotaReport(ctx, command, x.mountPoint)
	if err != nil {
		return xfsProjectQuotaRow{}, fmt.Errorf("xfs_quota %s for project %d: %w", command, projID, err)
	}
	row, err := parseXfsReportRow(string(report.stdout), projID, resource)
	if err != nil {
		if report.diagnostic != "" {
			err = errors.Join(err, fmt.Errorf("xfs_quota diagnostic: %s", report.diagnostic))
		}
		return xfsProjectQuotaRow{}, err
	}
	if !row.found {
		if report.diagnostic != "" {
			return xfsProjectQuotaRow{}, fmt.Errorf("xfs_quota cannot prove quota state for project %d: %s", projID, report.diagnostic)
		}
		return row, nil
	}
	if report.diagnostic != "" {
		x.logger.Warn("xfs_quota emitted a diagnostic alongside an exact usage row",
			"project_id", projID, "resource", resource, "diagnostic", report.diagnostic)
	}
	return row, nil
}

// xfsProjectUsageObservation is the last complete reading of a project's
// usage: its block row and its inode count, read in the same round.
type xfsProjectUsageObservation struct {
	blocks   int64
	inodes   int64
	blockRow xfsProjectQuotaRow
	complete bool
}

// waitForZeroProjectQuotaUsage triggers pending inode inactivation once, then
// polls projID's exact block and inode rows until both read zero or ctx ends.
// It returns the last complete observation together with the error that ended
// the wait, if any, so a caller can tell "usage seen nonzero" from "usage
// never read".
func (x *xfsVolumeManager) waitForZeroProjectQuotaUsage(
	ctx context.Context,
	projID uint32,
) (xfsProjectUsageObservation, error) {
	const (
		initialPollInterval = 100 * time.Millisecond
		maximumPollInterval = time.Second
	)
	pollInterval := initialPollInterval
	var last xfsProjectUsageObservation

	triggerCmd := xfsInodeGCTriggerCmd()
	if out, triggerErr := exec.CommandContext(
		ctx, "xfs_quota", xfsQuotaArgs(triggerCmd, x.mountPoint)...,
	).CombinedOutput(); triggerErr != nil {
		return last, fmt.Errorf("xfs_quota %s before project %d usage proof: %w: %s",
			triggerCmd, projID, triggerErr, out)
	}

	for {
		blockRow, err := x.readProjectQuotaRow(ctx, projID, xfsQuotaBlocks)
		if err != nil {
			return last, err
		}
		inodes, err := x.readProjectQuotaUsage(ctx, projID, xfsQuotaInodes)
		if err != nil {
			return last, err
		}
		last = xfsProjectUsageObservation{blocks: blockRow.used, inodes: inodes, blockRow: blockRow, complete: true}
		if last.blocks == 0 && last.inodes == 0 {
			return last, nil
		}

		timer := time.NewTimer(pollInterval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return last, ctx.Err()
		case <-timer.C:
		}
		pollInterval = min(2*pollInterval, maximumPollInterval)
	}
}

// One listing owns both descriptor capabilities and all names read
// through them. An unrelated path lookup cannot supply part of the scan.
type xfsProjectListing struct {
	root    *os.Root
	parent  *fsidentity.Directory
	mount   uint64
	entries []os.DirEntry
	ids     []string
}

func (l xfsProjectListing) close() {
	_ = l.root.Close()
	_ = l.parent.Close()
}

func (x *xfsVolumeManager) listProjects() (xfsProjectListing, error) {
	var none xfsProjectListing
	// Opening the directory is part of the observation. Even before pin,
	// an older descriptor must never replace a newer provisional baseline.
	w := &x.rootWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return none, fmt.Errorf("open xfs volume root for active ID scan: %w", err)
	}
	listing := xfsProjectListing{root: root, parent: parent}
	id := parent.Identity()
	if !id.Valid() || w.pinned && (!w.seen || w.dev != id.Device || w.ino != id.Inode) {
		listing.close()
		return none, fmt.Errorf("%w: xfs scan requires the pinned root", errVolumeRootIdentityDrift)
	}
	mount, err := capabilityMountID(root, parent)
	if err != nil {
		listing.close()
		return none, fmt.Errorf("read xfs volume root mount for active ID scan: %w", err)
	}
	listing.mount = mount
	listing.entries, err = readXFSRootEntries(root)
	if err != nil {
		listing.close()
		return none, fmt.Errorf("list xfs root for interrupted mutation scan: %w", err)
	}
	listing.ids, err = w.acceptListingLocked(x.dataPath, managedVolumeDirectories(listing.entries), volumeRootIdentity{dev: id.Device, ino: id.Inode})
	if err != nil {
		listing.close()
		return none, err
	}
	return listing, nil
}

func (x *xfsVolumeManager) loadProjectIDs() error {
	listing, err := x.listProjects()
	if err != nil {
		return err
	}
	defer listing.close()
	root, parent := listing.root, listing.parent
	entries, ids := listing.entries, listing.ids

	candidateActive := make(map[uint32]string)
	candidateReverse := make(map[string]uint32)
	candidateRecovered := make(map[string]recoveredXFSStage)
	candidateRecoveredDeletes := make(map[uint32]recoveredXFSTombstone)
	registerCandidate := func(volumeID string, projID uint32) error {
		if projID == 0 {
			return errors.New("xfs project ID 0 is reserved for the default project")
		}
		if oldID, ok := candidateReverse[volumeID]; ok && oldID != projID {
			return fmt.Errorf("xfs volume %q has conflicting project IDs %d and %d", volumeID, oldID, projID)
		}
		if oldVolume, ok := candidateActive[projID]; ok && oldVolume != volumeID {
			return fmt.Errorf("duplicate project ID %d: volumes %q and %q", projID, oldVolume, volumeID)
		}
		candidateActive[projID] = volumeID
		candidateReverse[volumeID] = projID
		return nil
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	// Delete authority must be loaded before ordinary volumes: a prior partial
	// RemoveAll may have unlinked the inner project marker, and the exact typed
	// sibling is the only reason that otherwise-invalid volume is safe to resume.
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), xfsTombstonePrefix) {
			continue
		}
		tombstone, parseErr := parseXFSTombstoneName(entry.Name())
		if errors.Is(parseErr, errXFSLegacyDeleteStage) {
			return fmt.Errorf("xfs volume root holds %q, a volume deletion a 0.14 backend left unfinished; "+
				"this release cannot finish it: start 0.14 again and let it finish every held deletion before upgrading",
				entry.Name())
		}
		if parseErr != nil {
			return fmt.Errorf("reject malformed entry in reserved xfs tombstone namespace: %w", parseErr)
		}
		// A tombstone reserves its project ID under its own name and nothing
		// else: its volume's name is free, so a volume, a create stage or
		// other tombstones may carry that name too.
		if inspectErr := inspectXFSTombstone(root, tombstone); inspectErr != nil {
			return fmt.Errorf("attest xfs tombstone %q: %w", tombstone.value(), inspectErr)
		}
		if owner, taken := candidateActive[tombstone.projID]; taken {
			return fmt.Errorf("duplicate project ID %d: %q and xfs tombstone %q", tombstone.projID, owner, tombstone.value())
		}
		candidateActive[tombstone.projID] = tombstone.value()
		candidateRecoveredDeletes[tombstone.projID] = recoveredXFSTombstone{tombstone: tombstone}
	}

	sort.Strings(ids)
	for _, vid := range ids {
		volumeID, parseErr := parseManagedVolumeName(vid)
		if parseErr != nil {
			return fmt.Errorf("validate managed volume name %q during active ID scan: %w", vid, parseErr)
		}
		exists, statErr := managedDirectoryExistsAtRoot(root, volumeID)
		if statErr != nil {
			return fmt.Errorf("stat volume %s during active ID scan: %w", volumeID.hostPath(x.dataPath), statErr)
		}
		if !exists {
			return fmt.Errorf("volume %s disappeared during active ID scan", volumeID.hostPath(x.dataPath))
		}
		projID, readErr := readProjectIDFileAtRoot(root, volumeID)
		if readErr != nil {
			return fmt.Errorf("read project ID marker for volume %s: %w", volumeID.value(), readErr)
		}
		if registerErr := registerCandidate(volumeID.value(), projID); registerErr != nil {
			return fmt.Errorf("register xfs volume %s during active ID scan: %w", volumeID.value(), registerErr)
		}
	}

	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), xfsStagePrefix) {
			continue
		}
		stage, parseErr := parseXFSStageName(entry.Name())
		if parseErr != nil {
			return fmt.Errorf("reject malformed entry in reserved xfs stage namespace: %w", parseErr)
		}
		if _, duplicate := candidateRecovered[stage.volumeID.value()]; duplicate {
			return fmt.Errorf("multiple xfs stages target volume %q", stage.volumeID.value())
		}
		finalExists, statErr := managedDirectoryExistsAtRoot(root, stage.volumeID)
		if statErr != nil {
			return fmt.Errorf("inspect final volume for xfs stage %q: %w", stage.value(), statErr)
		}
		if finalExists {
			return fmt.Errorf("xfs stage %q and final volume %q coexist",
				stage.value(), stage.volumeID.value())
		}
		if _, inspectErr := inspectXFSStageForCleanup(root, stage); inspectErr != nil {
			return fmt.Errorf("attest interrupted xfs create %q: %w", stage.value(), inspectErr)
		}
		if registerErr := registerCandidate(stage.volumeID.value(), stage.projID); registerErr != nil {
			return fmt.Errorf("register interrupted xfs create %q: %w", stage.value(), registerErr)
		}
		candidateRecovered[stage.volumeID.value()] = recoveredXFSStage{stage: stage}
	}

	imports, err := scanXFSImports(root, entries, candidateActive, candidateReverse)
	if err != nil {
		return fmt.Errorf("reserve xfs imports: %w", err)
	}

	// Every recovered tombstone becomes a due hold: Start never removes or
	// waits on tenant data itself, the hold executor does. The tombstone and
	// its project authority are attested above.
	now := time.Now()
	candidateHolds := make([]*xfsDeleteHold, 0, len(candidateRecoveredDeletes))
	for _, recovered := range candidateRecoveredDeletes {
		hold, ok := recoveredXFSDeleteHold(recovered.tombstone, now)
		if !ok {
			return fmt.Errorf("register recovered xfs delete %q as a hold", recovered.tombstone.value())
		}
		candidateHolds = append(candidateHolds, hold)
	}
	sort.Slice(candidateHolds, func(i, j int) bool {
		return candidateHolds[i].tombstone.value() < candidateHolds[j].tombstone.value()
	})

	if parent.VerifyPath() != nil {
		return fmt.Errorf("%w: xfs volume root changed during active ID scan", errVolumeRootIdentityDrift)
	}
	currentMount, err := statxPathMountID(x.dataPath)
	if err != nil {
		return fmt.Errorf("stat xfs volume root mount during active ID scan: %w", err)
	}
	if currentMount != listing.mount {
		return fmt.Errorf("%w: xfs volume root mount changed during active ID scan", errVolumeRootIdentityDrift)
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if len(x.durableStages) != 0 || len(x.durableTombstones) != 0 || len(x.liveImports) != 0 {
		return errors.New("refuse startup xfs scan while live durable stages are registered")
	}
	// The directory identity distinguishes a first scan from a
	// completed scan on a kernel that provides no mount IDs. A later
	// scan cannot upgrade an unknown mount to a transfer credential.
	if x.scannedVolumeRoot.Valid() && (!x.scannedVolumeRoot.Equal(parent.Identity()) || x.scannedVolumeMount != listing.mount) {
		return fmt.Errorf("%w: xfs scan requires the original parent mount", errVolumeRootIdentityDrift)
	}
	x.activeIDs = candidateActive
	x.volumeToID = candidateReverse
	x.recoveredStages = candidateRecovered
	x.importNames = imports
	x.scannedVolumeRoot = parent.Identity()
	x.scannedVolumeMount = listing.mount
	x.recoveredTombstones = candidateRecoveredDeletes
	// Each recovered tombstone is counted in admission from here on.
	x.deleteHolds = nil
	for _, hold := range candidateHolds {
		x.recordHoldLocked(hold)
	}
	return nil
}

// RequireNoInterruptedVolumeMutations is a read-only publication gate. Validate has
// already converted every reserved stage pathname into typed, conflict-checked
// evidence; explicit adoption and preflight must reject that evidence rather
// than changing the filesystem they are proving.
func (x *xfsVolumeManager) RequireNoInterruptedVolumeMutations(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	x.mu.Lock()
	names := make([]string, 0,
		len(x.recoveredStages)+len(x.durableStages)+len(x.recoveredTombstones)+len(x.durableTombstones)+len(x.importNames))
	for _, n := range x.importNames {
		names = append(names, n.value())
	}
	for _, recovered := range x.recoveredStages {
		names = append(names, recovered.stage.value())
	}
	for _, stage := range x.durableStages {
		names = append(names, stage.value())
	}
	for _, recovered := range x.recoveredTombstones {
		names = append(names, recovered.tombstone.value())
	}
	for _, tombstone := range x.durableTombstones {
		names = append(names, tombstone.value())
	}
	x.mu.Unlock()
	if len(names) == 0 {
		return nil
	}
	sort.Strings(names)
	return fmt.Errorf("xfs volume root contains interrupted creates/deletes or imports: %s", strings.Join(names, ", "))
}

// RecoverInterruptedVolumeMutations consumes startup-scanned create stages but
// never publishes one: its requested quota is not durable, and operation
// recovery settles rather than replaying the original provision request.
// Cleanup is exact and retains both filesystem evidence and project-ID
// reservations on failure; a failure fails Start, because a create stage holds
// no tenant data and cannot be reached by one.
//
// Tombstones are not cleaned here. Validate registered each as a hold, which
// counts it in admission, and the hold executor finishes them after Start.
// This only makes the observed root durable before the Backend serves.
// An import name never grants ordinary recovery authority.
func (x *xfsVolumeManager) RecoverInterruptedVolumeMutations(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := x.syncRecoveredNamespace(); err != nil {
		return err
	}
	x.mu.Lock()
	stages := make([]xfsStageName, 0, len(x.recoveredStages))
	for _, recovered := range x.recoveredStages {
		stages = append(stages, recovered.stage)
	}
	x.mu.Unlock()
	sort.Slice(stages, func(i, j int) bool { return stages[i].value() < stages[j].value() })
	for _, stage := range stages {
		if err := ctx.Err(); err != nil {
			return err
		}
		x.mu.Lock()
		recovered, ok := x.recoveredStages[stage.volumeID.value()]
		x.mu.Unlock()
		if !ok || recovered.stage != stage {
			return fmt.Errorf("xfs recovered-stage authority changed for %q", stage.value())
		}
		if err := x.cleanupXFSStage(ctx, stage); err != nil {
			return fmt.Errorf("recover interrupted xfs create %q: %w", stage.value(), err)
		}
	}
	return nil
}

func (x *xfsVolumeManager) Validate() error {
	// Check xfs_quota binary exists.
	if _, err := exec.LookPath("xfs_quota"); err != nil {
		return fmt.Errorf("xfs_quota binary not found: %w", err)
	}

	// Check pquota mount option by attempting a quota report.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs("report -p", x.mountPoint)...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("xfs project quotas not available at %s (mount with pquota option): %w: %s",
			x.mountPoint, err, out)
	}

	// Setting an XFS project quota (project -s / limit -p → quotactl
	// Q_XSETQLIM) requires CAP_SYS_ADMIN. The report probe above is a READ and
	// succeeds without it, so it cannot detect a missing capability — which is
	// exactly how an under-privileged daemon silently failed to enforce quotas
	// (ENG-454). Fail fast at startup rather than rejecting every provision.
	if err := requireCapSysAdmin(x.Kind(), x.logger); err != nil {
		return err
	}
	if err := requireTreeRemovalSupport(x.dataPath); err != nil {
		return err
	}

	// Populate activeIDs from existing volume marker files.
	return x.loadProjectIDs()
}
