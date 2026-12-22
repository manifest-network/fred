package docker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/manifest-network/fred/internal/backendidentity"
)

// The XFS half of held volume deletions (ENG-1117); volume_delete_hold.go has
// the overview.
//
// One cleanup attempt of a tombstone ends in exactly one
// tombstoneCleanupOutcome: completed, held, or latched. Only failures on a reviewed
// allowlist can be held, and the allowlist is expressed in the type system: an
// allowlisted return site wraps its error with holdable(reason, err), the only
// constructor of xfsDeleteHoldCause, and classifyXFSTombstoneCleanup is a
// total function whose default arm latches. An error that did not pass through
// holdable, or whose chain carries an ambiguous outcome or a recovery-pending
// authority contradiction, therefore cannot become a hold.

const (
	// liveXFSDeleteBudget bounds the inline cleanup of a first-time Destroy
	// whenever no starting Backend defers it. A deletion that needs longer is
	// held and the hold executor finishes it. The budget also honors caller
	// cancellation and the Backend's lifetime (the storage-mutation bracket
	// joins both).
	liveXFSDeleteBudget = 10 * time.Second
	// xfsQuotaClearTimeout bounds the single limit-clear quotactl. It runs
	// detached from cancellation so it is never killed half-way, and starts only
	// while the attempt's budget remains.
	xfsQuotaClearTimeout = 10 * time.Second
	// volumeDeleteHoldInitialBackoff and volumeDeleteHoldMaxBackoff space the
	// executor's retries of a hold that is not making progress.
	volumeDeleteHoldInitialBackoff = 30 * time.Second
	volumeDeleteHoldMaxBackoff     = 30 * time.Minute
)

// volumeDeleteHoldReason is the closed set of reasons a deletion can be held.
// The type is unexported and only these constants exist; there is no way to
// make one up from a string.
type volumeDeleteHoldReason uint8

const (
	// holdReasonRecovered: the tombstone was found at startup; no attempt yet.
	holdReasonRecovered volumeDeleteHoldReason = iota + 1
	// holdReasonDeadline: the attempt's budget ran out (or Start deferred it).
	holdReasonDeadline
	// holdReasonStopped: the caller or the Backend stopped the attempt.
	holdReasonStopped
	// holdReasonRemovalFailed: removing tenant content failed with an errno
	// fstree does not classify (EIO, EMFILE, ...).
	holdReasonRemovalFailed
	// holdReasonTreeChanged: the tree moved under the removal.
	holdReasonTreeChanged
	// holdReasonCrossDevice: the tree crosses a filesystem or mount boundary.
	holdReasonCrossDevice
	// holdReasonUndeletable: an entry cannot be removed (EPERM, EACCES, EBUSY,
	// EROFS), e.g. an operator-set immutable flag or a host mount.
	holdReasonUndeletable
	// holdReasonCutRefused: the tree is deeper than the removal's bound and the
	// cut, or the cut anchor's detach, was refused.
	holdReasonCutRefused
	// holdReasonWriterActive: the emptied volume gained content.
	holdReasonWriterActive
	// holdReasonUsageUnprovable: the zero-usage proof could not be read.
	holdReasonUsageUnprovable
	// holdReasonUsageNonzero: the project still charges blocks or inodes.
	holdReasonUsageNonzero
	// holdReasonQuotaClearFailed: the limit clear failed; the limits may
	// already be cleared.
	holdReasonQuotaClearFailed
	// holdReasonTombstoneRemovalFailed: the tombstone is still there after its rmdir;
	// the limits are already cleared.
	holdReasonTombstoneRemovalFailed
	// holdReasonRootDetachFailed: the tombstone's root is still in the
	// volume's project after its detach, so the project's usage cannot reach
	// zero yet.
	holdReasonRootDetachFailed
)

// String returns the reason's stable log and runbook label.
func (r volumeDeleteHoldReason) String() string {
	switch r {
	case holdReasonRecovered:
		return "recovered"
	case holdReasonDeadline:
		return "deadline"
	case holdReasonStopped:
		return "stopped"
	case holdReasonRemovalFailed:
		return "removal_failed"
	case holdReasonTreeChanged:
		return "tree_changed"
	case holdReasonCrossDevice:
		return "cross_device"
	case holdReasonUndeletable:
		return "undeletable"
	case holdReasonCutRefused:
		return "cut_refused"
	case holdReasonWriterActive:
		return "writer_active"
	case holdReasonUsageUnprovable:
		return "usage_unprovable"
	case holdReasonUsageNonzero:
		return "usage_nonzero"
	case holdReasonQuotaClearFailed:
		return "quota_clear_failed"
	case holdReasonTombstoneRemovalFailed:
		return "tombstone_removal_failed"
	case holdReasonRootDetachFailed:
		return "root_detach_failed"
	default:
		return "unknown"
	}
}

// keepsProgressing reports whether a hold with this reason stays due: its
// last attempt was interrupted or never made, not refused, so the next pass
// continues where it stopped instead of backing off.
func (r volumeDeleteHoldReason) keepsProgressing() bool {
	switch r {
	case holdReasonRecovered, holdReasonDeadline, holdReasonStopped:
		return true
	default:
		return false
	}
}

// holdReasonForContext maps an interrupted attempt to its reason.
func holdReasonForContext(err error) volumeDeleteHoldReason {
	if errors.Is(err, context.DeadlineExceeded) {
		return holdReasonDeadline
	}
	return holdReasonStopped
}

// holdReasonForTreeRemoval maps a failed fstree removal to its reason, from the
// same total classification the tree-removal metric uses. Only context errors
// mean the attempt was interrupted; every other class is a refusal.
func holdReasonForTreeRemoval(class treeRemovalClass) volumeDeleteHoldReason {
	switch class {
	case treeRemovalDeadline:
		return holdReasonDeadline
	case treeRemovalCanceled:
		return holdReasonStopped
	case treeRemovalCrossDevice:
		return holdReasonCrossDevice
	case treeRemovalCutRefused:
		return holdReasonCutRefused
	case treeRemovalTreeChanged:
		return holdReasonTreeChanged
	case treeRemovalUndeletable:
		return holdReasonUndeletable
	default:
		return holdReasonRemovalFailed
	}
}

// xfsDeleteHoldCause marks a cleanup error as confined to one volume's
// deletion. holdable is its only constructor and classifyXFSTombstoneCleanup
// its only reader.
type xfsDeleteHoldCause struct {
	reason volumeDeleteHoldReason
	err    error
}

// holdable marks err, returned from a reviewed allowlisted site of the
// tombstone cleanup, as holdable for reason. Nothing else can make an error
// holdable.
func holdable(reason volumeDeleteHoldReason, err error) *xfsDeleteHoldCause {
	if err == nil {
		err = fmt.Errorf("xfs volume deletion held (%s)", reason)
	}
	return &xfsDeleteHoldCause{reason: reason, err: err}
}

func (c *xfsDeleteHoldCause) Error() string { return c.err.Error() }

func (c *xfsDeleteHoldCause) Unwrap() error { return c.err }

// errInlineDeleteDeferred is the cause of a first-time delete that Start hands
// to the hold executor without attempting it.
var errInlineDeleteDeferred = errors.New("deletion deferred to the hold executor until startup completes")

// errTombstoneRecovered is the cause of a hold registered for a tombstone
// found at startup.
var errTombstoneRecovered = errors.New("tombstone recovered at startup")

// xfsQuotaResource is the closed set of resources a project quota report
// measures. The type is unexported and only these constants exist.
type xfsQuotaResource uint8

const (
	// xfsQuotaBlocks: 1 KiB blocks (`report -b`).
	xfsQuotaBlocks xfsQuotaResource = iota + 1
	// xfsQuotaInodes: inodes (`report -i`).
	xfsQuotaInodes
)

// flag is the resource's xfs_quota report flag, "" for a value outside the
// set.
func (r xfsQuotaResource) flag() string {
	switch r {
	case xfsQuotaBlocks:
		return "b"
	case xfsQuotaInodes:
		return "i"
	default:
		return ""
	}
}

// xfsProjectQuotaRow is one strictly parsed numeric `xfs_quota report -p` row
// for an exact project, in the units of its quotaResource (1 KiB blocks, or
// inodes). Only parseXfsReportRow builds one with parsedFromReport set; the
// zero row that travels beside a read error has it clear and sizes nothing.
type xfsProjectQuotaRow struct {
	projID uint32
	// quotaResource is the resource the report measured, set only by
	// parseXfsReportRow (pinned by TestDeleteHoldTypesHaveSingleConstructors),
	// so an inode row can never size a footprint in blocks.
	quotaResource xfsQuotaResource
	// parsedFromReport is set only by a successful parseXfsReportRow. A
	// footprint is sized only from a row that carries it, so a failed read
	// can never pass for an absent dquot. Pinned by
	// TestDeleteHoldTypesHaveSingleConstructors.
	parsedFromReport bool
	// found is false when the report has no row: no initialized dquot, so no
	// usage and no limit.
	found bool
	used  int64
	// hard is the hard limit, 0 for none. limitsKnown is false when the row
	// carried no limit columns.
	hard        int64
	limitsKnown bool
}

// residualFootprintMB bounds what a deleted volume's project can still charge
// to the disk: its block hard limit, or its used blocks when they are larger
// or the project has no limit, in MiB rounded up. residualFootprintFromRow
// builds a sized one only from a parsed block row, and
// residualFootprintFromTombstone only from the bound in a tombstone's name,
// which was read the same way, so a footprint can never be a guess. The zero
// value is unsized.
type residualFootprintMB struct {
	mb int64
	// fromParsedRow is set only by residualFootprintFromRow, and
	// fromTombstoneName only by residualFootprintFromTombstone (both pinned by
	// TestDeleteHoldTypesHaveSingleConstructors).
	fromParsedRow     bool
	fromTombstoneName bool
}

// sized reports whether the footprint has a source: a parsed quota row, or
// the bound in a tombstone's name, which was itself sized from one.
func (f residualFootprintMB) sized() bool { return f.fromParsedRow || f.fromTombstoneName }

// residualFootprintFromRow sizes a residual hold from its project's block row.
// It reports false for a row that was not parsed from a report (the zero row
// beside a read error), for a row of another resource (inodes), and for one
// that did not carry its limits.
func residualFootprintFromRow(row xfsProjectQuotaRow) (residualFootprintMB, bool) {
	switch {
	case !row.parsedFromReport, row.quotaResource != xfsQuotaBlocks:
		return residualFootprintMB{}, false
	case !row.found:
		return residualFootprintMB{mb: 0, fromParsedRow: true}, true
	case !row.limitsKnown:
		return residualFootprintMB{}, false
	}
	kib := max(row.used, row.hard)
	return residualFootprintMB{mb: (kib + 1023) / 1024, fromParsedRow: true}, true
}

// xfsDeleteHold is one held tombstone, keyed by its project ID in the
// manager's hold table under x.mu. The tombstone is its durable record.
type xfsDeleteHold struct {
	tombstone xfsTombstoneName
	// footprint is what admission counts for the tombstone until it is gone:
	// the bound in its name. A hold cannot exist without a sized one.
	footprint residualFootprintMB
	reason    volumeDeleteHoldReason
	attempts  int
	// failures counts consecutive attempts that ended with a reason that backs
	// off; an interrupted attempt resets it.
	failures int
	// contentRemoved: the last attempt removed content of the condemned
	// volume (xfsDeleteAttempt.contentRemoved).
	contentRemoved bool
	since          time.Time
	lastAttempt    time.Time
	nextAttempt    time.Time
	// residualSeq numbers this hold among every hold the manager has had,
	// so that a publication acknowledges exactly the holds it counted, and
	// residualAcknowledged records that one counted this hold's footprint.
	// Only recordHoldLocked and AcknowledgeResidualAccounting write them.
	residualSeq          uint64
	residualAcknowledged bool
}

// newXFSDeleteHold is the only constructor of a hold record, and it accepts
// only a held outcome, which only classifyXFSTombstoneCleanup produces from a
// holdable cause and a sized footprint. Every hold therefore traces back to an
// allowlisted site and carries what admission counts for it. Its caller puts
// it in the hold table through recordHoldLocked.
func newXFSDeleteHold(outcome tombstoneCleanupOutcome, now time.Time) (*xfsDeleteHold, bool) {
	if outcome.kind != cleanupHeld || !outcome.footprint.sized() {
		return nil, false
	}
	return &xfsDeleteHold{
		tombstone: outcome.tombstone, footprint: outcome.footprint, reason: outcome.reason,
		since: now, nextAttempt: now,
	}, true
}

// settlesCaller reports whether the readers that infer a deletion's
// completion without a destroy of their own (ListForProof, PrecheckDestroy)
// may treat the hold as settled: an
// admission publication already counted its footprint. Until then those
// readers see the volume as still there, so nothing releases a caller's
// accounting before the pool counts the tombstone instead (make before
// break). Destroy's own answer is not gated: it reaches its caller only
// through afterVolumeDestroy, which publishes, and so acknowledges, the
// footprint first.
func (h *xfsDeleteHold) settlesCaller() bool { return h.residualAcknowledged }

// recordHoldLocked puts a new hold in the hold table. Its footprint counts
// toward admission from then on, under a fresh sequence, and it is
// unacknowledged until a publication that counted it says so
// (AcknowledgeResidualAccounting). It is the only writer of the table for a
// new hold. The caller holds x.mu.
func (x *xfsVolumeManager) recordHoldLocked(hold *xfsDeleteHold) {
	x.lastResidualSeq++
	hold.residualSeq, hold.residualAcknowledged = x.lastResidualSeq, false
	if x.deleteHolds == nil {
		x.deleteHolds = make(map[uint32]*xfsDeleteHold)
	}
	x.deleteHolds[hold.tombstone.projID] = hold
}

// AcknowledgeResidualAccounting records that an admission publication counted
// the holds the tokens name, so their callers may settle, and returns the
// volumes of the holds it acknowledged now. A token names one hold by its
// project ID and its sequence: a hold that ended since the publication's
// snapshot, even if another now has its project ID, is not acknowledged. It
// changes only the manager's memory.
func (x *xfsVolumeManager) AcknowledgeResidualAccounting(tokens []residualAccountingToken) []managedVolumeName {
	if len(tokens) == 0 {
		return nil
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	var acknowledged []managedVolumeName
	for _, token := range tokens {
		hold, ok := x.deleteHolds[token.projectID]
		if !ok || hold.residualSeq != token.seq || hold.residualAcknowledged {
			continue
		}
		hold.residualAcknowledged = true
		acknowledged = append(acknowledged, hold.tombstone.volumeID)
	}
	return acknowledged
}

func (h *xfsDeleteHold) view() volumeDeleteHoldView {
	return volumeDeleteHoldView{
		volume:         h.tombstone.volumeID,
		tombstone:      h.tombstone.value(),
		projectID:      h.tombstone.projID,
		footprintMB:    h.footprint.mb,
		reason:         h.reason,
		attempts:       h.attempts,
		contentRemoved: h.contentRemoved,
		since:          h.since,
		lastAttempt:    h.lastAttempt,
		nextAttempt:    h.nextAttempt,
		callerSettled:  h.settlesCaller(),
		residualSeq:    h.residualSeq,
	}
}

// volumeDeleteHoldBackoff is the wait after the failures-th consecutive
// attempt that did not make progress: 30 s doubling, capped at 30 min.
func volumeDeleteHoldBackoff(failures int) time.Duration {
	backoff := volumeDeleteHoldInitialBackoff
	for range max(failures-1, 0) {
		backoff *= 2
		if backoff >= volumeDeleteHoldMaxBackoff {
			return volumeDeleteHoldMaxBackoff
		}
	}
	return backoff
}

// xfsDeleteAttempt records how far one cleanup attempt got, as facts the
// attempt itself observed.
type xfsDeleteAttempt struct {
	// contentRemoved: the attempt's tree removal unlinked at least one entry
	// or directory of the tombstone.
	contentRemoved bool
}

// tombstoneCleanupKind is the closed set of cleanup outcomes.
type tombstoneCleanupKind uint8

const (
	cleanupCompleted tombstoneCleanupKind = iota + 1
	cleanupHeld
	cleanupLatched
)

// tombstoneCleanupOutcome is the result of one tombstone cleanup attempt.
// classifyXFSTombstoneCleanup is its only producer, and result its only
// conversion into the manager's error contract.
type tombstoneCleanupOutcome struct {
	kind      tombstoneCleanupKind
	tombstone xfsTombstoneName
	// footprint is what admission counts for a held tombstone: sized, from
	// the bound in its name.
	footprint residualFootprintMB
	reason    volumeDeleteHoldReason
	err       error
}

// classifyXFSTombstoneCleanup is the total classification of one attempt's
// error, and the only place a hold cause is read. Its default arm is the latch.
func classifyXFSTombstoneCleanup(tombstone xfsTombstoneName, err error) tombstoneCleanupOutcome {
	switch {
	case err == nil:
		return tombstoneCleanupOutcome{kind: cleanupCompleted, tombstone: tombstone}
	case errors.Is(err, backendidentity.ErrMutationOutcomeAmbiguous),
		errors.Is(err, ErrVolumeMutationRecoveryPending):
		return tombstoneCleanupOutcome{kind: cleanupLatched, tombstone: tombstone, err: err}
	}
	var cause *xfsDeleteHoldCause
	if !errors.As(err, &cause) {
		return tombstoneCleanupOutcome{kind: cleanupLatched, tombstone: tombstone, err: err}
	}
	// A tombstone is counted at its name's bound from its first record,
	// whatever an attempt reached and even when none ran yet.
	footprint := residualFootprintFromTombstone(tombstone)
	if !footprint.sized() {
		return tombstoneCleanupOutcome{kind: cleanupLatched, tombstone: tombstone,
			err: fmt.Errorf("xfs tombstone %q carries no bound: %w", tombstone.value(), err)}
	}
	return tombstoneCleanupOutcome{
		kind: cleanupHeld, tombstone: tombstone, footprint: footprint, reason: cause.reason, err: err,
	}
}

// finalPathObservation is one Lstat of a volume's path.
type finalPathObservation uint8

const (
	finalPathAbsent finalPathObservation = iota + 1
	finalPathPresent
	finalPathUnknown
)

func (o finalPathObservation) absent() bool { return o == finalPathAbsent }

// observeFinalPathPinned reads a volume's path without the bracket, so it binds
// the read to the pinned data-root identity itself: the Lstat goes through the
// same descriptor whose device and inode match the pin. An unpinned or
// replaced root yields finalPathUnknown, never a confident absence.
func (x *xfsVolumeManager) observeFinalPathPinned(name managedVolumeName) finalPathObservation {
	dir, err := os.Open(x.dataPath)
	if err != nil {
		return finalPathUnknown
	}
	defer func() { _ = dir.Close() }()
	var root unix.Stat_t
	if err := unix.Fstat(int(dir.Fd()), &root); err != nil {
		return finalPathUnknown
	}
	if !x.rootWatch.pinnedTo(root.Dev, root.Ino) {
		return finalPathUnknown
	}
	var entry unix.Stat_t
	err = unix.Fstatat(int(dir.Fd()), name.value(), &entry, unix.AT_SYMLINK_NOFOLLOW)
	switch {
	case err == nil:
		return finalPathPresent
	case errors.Is(err, unix.ENOENT):
		return finalPathAbsent
	default:
		return finalPathUnknown
	}
}

// result is the conversion of a cleanup outcome into the manager's error
// contract, as the hold executor reads it:
//
//   - completed: nil;
//   - held: ErrVolumeDeleteHeld wrapping the cleanup's chain;
//   - latched: ErrVolumeMutationRecoveryPending.
func (o tombstoneCleanupOutcome) result() error {
	switch o.kind {
	case cleanupCompleted:
		return nil
	case cleanupHeld:
		return fmt.Errorf("%w (reason=%s): %w", ErrVolumeDeleteHeld, o.reason, o.err)
	default:
		if errors.Is(o.err, ErrVolumeMutationRecoveryPending) {
			return o.err
		}
		return fmt.Errorf("%w: xfs tombstone %q remains authoritative: %w",
			ErrVolumeMutationRecoveryPending, o.tombstone.value(), o.err)
	}
}

// destroyAnswer is the answer of the Destroy that made the tombstone. Its
// synced rename committed the deletion, so a tombstone that is merely still
// held is a success; that answer reaches its caller only through
// afterVolumeDestroy, which first publishes the bound admission counts.
func (o tombstoneCleanupOutcome) destroyAnswer() error {
	if o.kind == cleanupHeld {
		return nil
	}
	return o.result()
}

// counter is the outcome's volume_delete_outcomes_total series.
func (o tombstoneCleanupOutcome) counter() prometheus.Counter {
	switch o.kind {
	case cleanupCompleted:
		return volumeDeleteOutcomes.completed
	case cleanupHeld:
		return volumeDeleteOutcomes.heldResidual
	default:
		return volumeDeleteOutcomes.latched
	}
}

// settleXFSTombstoneCleanup classifies one attempt's error and records the
// outcome in the hold table, the outcome counter and the log, before the
// attempt's caller sees it.
func (x *xfsVolumeManager) settleXFSTombstoneCleanup(
	tombstone xfsTombstoneName,
	attempt xfsDeleteAttempt,
	err error,
) tombstoneCleanupOutcome {
	return x.recordXFSTombstoneOutcome(tombstone, attempt, err, true)
}

// recordXFSTombstoneOutcome is settleXFSTombstoneCleanup's body. attempted
// is false when no cleanup ran (Start's deferral of a first-time delete, and
// its sizing of recovered holds): that counts no attempt, no backoff and no
// outcome.
func (x *xfsVolumeManager) recordXFSTombstoneOutcome(
	tombstone xfsTombstoneName,
	attempt xfsDeleteAttempt,
	err error,
	attempted bool,
) tombstoneCleanupOutcome {
	now := time.Now()
	x.mu.Lock()
	volume := tombstone.volumeID.value()
	previous := x.deleteHolds[tombstone.projID]
	if previous != nil && previous.tombstone != tombstone {
		previous = nil
	}
	outcome := classifyXFSTombstoneCleanup(tombstone, err)
	var (
		hold    volumeDeleteHoldView
		changed bool
	)
	switch outcome.kind {
	case cleanupCompleted:
		// The cleanup released the project ID before this runs, and without
		// the lease's lock another lease may already hold that ID with a
		// deletion of its own. Only this deletion's hold goes: never whatever
		// is recorded under the ID, and never by its volume's name, which
		// other tombstones share.
		if hold, ok := x.deleteHolds[tombstone.projID]; ok && hold.tombstone == tombstone {
			delete(x.deleteHolds, tombstone.projID)
		}
	case cleanupHeld:
		current := previous
		if current == nil {
			// The outcome is held, so it carries a sized footprint. No other
			// deletion can be recorded under this ID: a deletion that is held
			// has not released its project, so no other volume can have been
			// given it.
			current, _ = newXFSDeleteHold(outcome, now)
			x.recordHoldLocked(current)
		}
		changed = previous == nil || previous.reason != outcome.reason
		current.reason = outcome.reason
		if attempted {
			current.attempts++
			current.lastAttempt = now
			current.contentRemoved = attempt.contentRemoved
			switch {
			case outcome.reason.keepsProgressing():
				current.failures = 0
				current.nextAttempt = now
			default:
				current.failures++
				current.nextAttempt = now.Add(volumeDeleteHoldBackoff(current.failures))
			}
		}
		hold = current.view()
	}
	x.mu.Unlock()

	if attempted {
		outcome.counter().Inc()
	}
	switch outcome.kind {
	case cleanupCompleted:
		if previous != nil {
			x.logger.Info("held volume delete completed",
				"volume_id", volume, "tombstone", tombstone.value(), "project_id", tombstone.projID,
				"attempts", previous.attempts+1)
		}
	case cleanupHeld:
		// A deletion that is merely still running (interrupted, deferred, or
		// recovered and not yet retried) needs no operator: INFO. A refusal
		// does: WARN. An unchanged hold is DEBUG.
		level := x.logger.Debug
		switch {
		case changed && hold.reason.keepsProgressing():
			level = x.logger.Info
		case changed:
			level = x.logger.Warn
		}
		level("volume delete held",
			"volume_id", volume, "tombstone", tombstone.value(), "project_id", tombstone.projID,
			"reason", hold.reason.String(), "attempts", hold.attempts,
			"next_attempt", hold.nextAttempt, "error", outcome.err)
	default:
		x.logger.Error("volume delete cannot proceed; storage authority must be recovered by a fresh start",
			"volume_id", volume, "tombstone", tombstone.value(), "project_id", tombstone.projID, "error", outcome.err)
	}
	return outcome
}

// recoveredXFSDeleteHold is the hold the startup scan registers for a
// tombstone found on disk: reason recovered, due at once.
func recoveredXFSDeleteHold(tombstone xfsTombstoneName, now time.Time) (*xfsDeleteHold, bool) {
	outcome := classifyXFSTombstoneCleanup(tombstone,
		holdable(holdReasonRecovered, errTombstoneRecovered))
	return newXFSDeleteHold(outcome, now)
}

// heldDeletionOf returns a copy of tombstone's hold, if it has one. The zero hold
// it returns otherwise has no reason.
func (x *xfsVolumeManager) heldDeletionOf(tombstone xfsTombstoneName) (xfsDeleteHold, bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	hold, ok := x.deleteHolds[tombstone.projID]
	if !ok || hold.tombstone != tombstone {
		return xfsDeleteHold{}, false
	}
	return *hold, true
}

// DeferDeletesUntilExecutorRuns opens a deferral of first-time deletions;
// see volumeDeleteDeferral. Deletions stay deferred while any deferral is
// open, and each deferral is ended at most once and ends only itself, so a
// repeated End can never reopen inline deletion under a Start whose own
// deferral is still open.
func (x *xfsVolumeManager) DeferDeletesUntilExecutorRuns() volumeDeleteDeferral {
	x.openDeleteDeferrals.Add(1)
	var once sync.Once
	return volumeDeleteDeferral{release: func() {
		once.Do(func() { x.openDeleteDeferrals.Add(-1) })
	}}
}

// deletesDeferred reports whether a starting Backend defers this manager's
// first-time deletions to its hold executor.
func (x *xfsVolumeManager) deletesDeferred() bool {
	return x.openDeleteDeferrals.Load() > 0
}

// RetryHeldVolumeDelete runs one attempt of the held deletion of id under the
// caller's context, which the hold executor bounds to one slice. A name that is
// no longer held needs no work.
func (x *xfsVolumeManager) RetryHeldVolumeDelete(ctx context.Context, id string) error {
	// A tombstone is addressed by its own name: its volume's name may be
	// another volume's by now, or several tombstones'. The name is only
	// compared with the held ones, never read as a tombstone itself.
	tombstone, held := x.heldTombstoneNamed(id)
	if !held {
		// Finished since it was listed, or never a tombstone of this manager.
		return nil
	}
	return x.cleanupXFSTombstoneWith(ctx, tombstone, removeCondemnedXFSEntry, removeFromXFSRoot).result()
}

// heldTombstoneNamed returns the held tombstone whose name is exactly name.
func (x *xfsVolumeManager) heldTombstoneNamed(name string) (xfsTombstoneName, bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, hold := range x.deleteHolds {
		if hold.tombstone.value() == name {
			return hold.tombstone, true
		}
	}
	return xfsTombstoneName{}, false
}

// VolumeDeleteHolds returns the manager's held tombstones in one consistent
// view under x.mu, each under its own name.
func (x *xfsVolumeManager) VolumeDeleteHolds() volumeDeleteHoldSnapshot {
	x.mu.Lock()
	defer x.mu.Unlock()
	snapshot := volumeDeleteHoldSnapshot{holds: make(map[string]volumeDeleteHoldView, len(x.deleteHolds))}
	for _, hold := range x.deleteHolds {
		view := hold.view()
		snapshot.holds[view.id()] = view
	}
	return snapshot
}

// PrecheckDestroy answers a destroy without the namespace lock when the
// manager's own state is enough. See volumeReader.
func (x *xfsVolumeManager) PrecheckDestroy(name managedVolumeName) (destroyPrecheckVerdict, error) {
	// Observe before reading the maps: a create or delete that begins before
	// the Lstat leaves a mapping, a create stage or a tombstone record the
	// check below then sees.
	if !x.observeFinalPathPinned(name).absent() {
		return destroyPrecheckNeedsLock, nil
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if len(x.pendingMutationNamesLocked(name)) != 0 {
		return destroyPrecheckNeedsLock, nil
	}
	if len(x.uncountedTombstonesOfLocked(name)) != 0 {
		// The name is gone, but admission does not count its tombstone yet.
		// Only a destroy, which publishes before it answers, may say so.
		return destroyPrecheckUncounted, nil
	}
	if _, mapped := x.volumeToID[name.value()]; mapped {
		return destroyPrecheckNeedsLock, nil
	}
	for _, owner := range x.activeIDs {
		if owner == name.value() {
			return destroyPrecheckNeedsLock, nil
		}
	}
	return destroyPrecheckGone, nil
}

// RequireNoUnheldVolumeMutations is Start's gate; see volumeReader. Every
// create stage, and every tombstone without a hold for exactly it, refuses.
func (x *xfsVolumeManager) RequireNoUnheldVolumeMutations(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	x.mu.Lock()
	var names []string
	// A directory alone gives no evidence of a funded import. Until
	// the booking owner vouches for it, startup must not admit work.
	for _, n := range x.importNames {
		names = append(names, n.value())
	}
	for _, recovered := range x.recoveredStages {
		names = append(names, recovered.stage.value())
	}
	for _, stage := range x.durableStages {
		names = append(names, stage.value())
	}
	unheld := func(tombstone xfsTombstoneName) bool {
		hold, ok := x.deleteHolds[tombstone.projID]
		return !ok || hold.tombstone != tombstone
	}
	for _, recovered := range x.recoveredTombstones {
		if unheld(recovered.tombstone) {
			names = append(names, recovered.tombstone.value())
		}
	}
	for _, tombstone := range x.durableTombstones {
		if unheld(tombstone) {
			names = append(names, tombstone.value())
		}
	}
	x.mu.Unlock()
	if len(names) == 0 {
		return nil
	}
	sort.Strings(names)
	return fmt.Errorf("xfs volume root contains interrupted creates or unheld deletes or imports: %s", strings.Join(names, ", "))
}

// removalVisibleDeleteNamesLocked returns the name of every volume with a
// tombstone that has not settled its caller: its rename is in flight, or its
// hold is not yet acknowledged as counted. ListForProof unions them with the
// on-disk listing so that no consumer reads such a name's absence as
// completion. A volume whose tombstones are all acknowledged is settled; the
// admission pool accounts for them instead. The caller holds x.mu.
func (x *xfsVolumeManager) removalVisibleDeleteNamesLocked() []string {
	var names []string
	add := func(tombstone xfsTombstoneName) {
		if hold, ok := x.deleteHolds[tombstone.projID]; ok && hold.tombstone == tombstone && hold.settlesCaller() {
			return
		}
		names = append(names, tombstone.volumeID.value())
	}
	for _, tombstone := range x.durableTombstones {
		add(tombstone)
	}
	for _, recovered := range x.recoveredTombstones {
		add(recovered.tombstone)
	}
	return names
}

// tombstoneCountedLocked reports whether an admission publication has counted
// the tombstone: it is held, and its hold is acknowledged. The caller holds
// x.mu.
func (x *xfsVolumeManager) tombstoneCountedLocked(tombstone xfsTombstoneName) bool {
	hold, ok := x.deleteHolds[tombstone.projID]
	return ok && hold.tombstone == tombstone && hold.settlesCaller()
}

// uncountedTombstonesOfLocked returns the tombstones of the volumes that
// carried name which no admission publication has counted yet. The caller
// holds x.mu.
func (x *xfsVolumeManager) uncountedTombstonesOfLocked(name managedVolumeName) []xfsTombstoneName {
	var tombstones []xfsTombstoneName
	add := func(tombstone xfsTombstoneName) {
		if tombstone.volumeID == name && !x.tombstoneCountedLocked(tombstone) &&
			!slices.Contains(tombstones, tombstone) {
			tombstones = append(tombstones, tombstone)
		}
	}
	for _, tombstone := range x.durableTombstones {
		add(tombstone)
	}
	for _, recovered := range x.recoveredTombstones {
		add(recovered.tombstone)
	}
	return tombstones
}

// unionSortedNames returns the sorted, de-duplicated union of two listings.
func unionSortedNames(listed, extra []string) []string {
	seen := make(map[string]struct{}, len(listed)+len(extra))
	union := make([]string, 0, len(listed)+len(extra))
	for _, group := range [][]string{listed, extra} {
		for _, name := range group {
			if _, dup := seen[name]; dup {
				continue
			}
			seen[name] = struct{}{}
			union = append(union, name)
		}
	}
	sort.Strings(union)
	return union
}

// syncRecoveredNamespace makes every recovered tombstone and private
// import durable before serving. Absence needs the same barrier. If the
// previous process died after unlink and before its parent sync, an ID
// might look free while its old name can still return after power loss.
// One sync covers all names, including an empty root. No quota reads.
func (x *xfsVolumeManager) syncRecoveredNamespace() error {
	x.mu.Lock()
	scanned := x.scannedVolumeRoot
	scannedMount := x.scannedVolumeMount
	x.mu.Unlock()
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return fmt.Errorf("open xfs root to make recovered namespace durable: %w", err)
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()
	if !parent.Identity().Equal(scanned) {
		return fmt.Errorf("%w: xfs recovery requires the scanned root", errVolumeRootIdentityDrift)
	}
	mount, mountErr := capabilityMountID(root, parent)
	if mountErr != nil {
		return fmt.Errorf("read xfs volume root mount during recovery: %w", mountErr)
	}
	if scannedMount != 0 && mount != scannedMount {
		return fmt.Errorf("%w: xfs recovery requires the scanned root", errVolumeRootIdentityDrift)
	}
	if err := parent.Sync(); err != nil {
		return fmt.Errorf("make recovered xfs namespace durable: %w", err)
	}
	// Sync may block. Recheck the name while the synced capabilities
	// still pin the mount, including on a kernel without mount IDs.
	current, err := statxPathMountID(x.dataPath)
	if err != nil {
		return fmt.Errorf("stat xfs volume root mount after recovery sync: %w", err)
	}
	if current != mount || parent.VerifyPath() != nil {
		return fmt.Errorf("%w: xfs root changed during recovery sync", errVolumeRootIdentityDrift)
	}
	return nil
}
