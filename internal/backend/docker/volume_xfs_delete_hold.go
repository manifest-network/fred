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
// deleteStageOutcome: completed, held, or latched. Only failures on a reviewed
// allowlist can be held, and the allowlist is expressed in the type system: an
// allowlisted return site wraps its error with holdable(reason, err), the only
// constructor of xfsDeleteHoldCause, and classifyXFSDeleteStageCleanup is a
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
	// holdReasonRecovered: the stage was found at startup; no attempt yet.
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
	// holdReasonStageRemovalFailed: the stage is still there after its rmdir;
	// the limits are already cleared.
	holdReasonStageRemovalFailed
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
	case holdReasonStageRemovalFailed:
		return "stage_removal_failed"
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
// deletion. holdable is its only constructor and classifyXFSDeleteStageCleanup
// its only reader.
type xfsDeleteHoldCause struct {
	reason volumeDeleteHoldReason
	err    error
}

// holdable marks err, returned from a reviewed allowlisted site of the
// delete-stage cleanup, as holdable for reason. Nothing else can make an error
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

// errDeleteStageRecovered is the cause of a hold registered for a tombstone
// found at startup.
var errDeleteStageRecovered = errors.New("tombstone recovered at startup")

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

// xfsDeleteHoldPhaseKind is the closed set of hold phases. Its zero value is
// the removal phase, the one that is not counted.
type xfsDeleteHoldPhaseKind uint8

const (
	// holdPhaseRemoval: not counted in admission. The only XFS hold in it is
	// a tombstone the startup scan found and Start has not yet made durable
	// and counted (classifyRecoveredDeleteHolds); the Backend does not serve
	// before that.
	holdPhaseRemoval xfsDeleteHoldPhaseKind = iota
	// holdPhaseUnsized: a deletion whose footprint is not known, which
	// withholds disk admission. The XFS manager puts no hold in it: a
	// tombstone's name carries its bound.
	holdPhaseUnsized
	// holdPhaseResidual: the deletion is durable and the admission pool
	// counts the footprint. Every tombstone is in it from its first record.
	holdPhaseResidual
)

// xfsDeleteHoldPhase is the phase of a hold, with the footprint the admission
// pool counts for a residual one. Only residualHoldPhase builds a non-zero
// one, and a residual phase cannot exist without a sized footprint (pinned by
// TestDeleteHoldTypesHaveSingleConstructors).
type xfsDeleteHoldPhase struct {
	kind      xfsDeleteHoldPhaseKind
	footprint residualFootprintMB
}

// residualHoldPhase is the residual phase for a sized footprint. An unsized
// footprint yields false: there is no residual phase without one.
func residualHoldPhase(footprint residualFootprintMB) (xfsDeleteHoldPhase, bool) {
	if !footprint.sized() {
		return xfsDeleteHoldPhase{}, false
	}
	return xfsDeleteHoldPhase{kind: holdPhaseResidual, footprint: footprint}, true
}

// residual reports whether the hold is in the residual phase. A residual
// hold settles its caller only once an admission publication counted its
// footprint (xfsDeleteHold.settlesCaller); the phase alone never answers that.
func (p xfsDeleteHoldPhase) residual() bool { return p.kind == holdPhaseResidual }

func (p xfsDeleteHoldPhase) label() string { return p.kind.label() }

// label is the phase's stable log and metric label.
func (k xfsDeleteHoldPhaseKind) label() string {
	switch k {
	case holdPhaseUnsized:
		return volumeDeleteHoldPhaseUnsized
	case holdPhaseResidual:
		return volumeDeleteHoldPhaseResidual
	default:
		return volumeDeleteHoldPhaseRemoval
	}
}

// xfsDeleteHold is one held tombstone, keyed by its project ID in the
// manager's hold table under x.mu. The tombstone is its durable record.
type xfsDeleteHold struct {
	stage    xfsDeleteStageName
	phase    xfsDeleteHoldPhase
	reason   volumeDeleteHoldReason
	attempts int
	// failures counts consecutive attempts that ended with a reason that backs
	// off; an interrupted attempt resets it.
	failures int
	// contentRemoved: the last attempt removed content of the condemned
	// volume (xfsDeleteAttempt.contentRemoved).
	contentRemoved bool
	since          time.Time
	lastAttempt    time.Time
	nextAttempt    time.Time
	// residualSeq numbers this hold's current entry into the residual phase,
	// and residualAcknowledged records that an admission publication counted
	// its footprint. Only setHoldPhaseLocked and
	// AcknowledgeResidualAccounting write them.
	residualSeq          uint64
	residualAcknowledged bool
}

// newXFSDeleteHold is the only constructor of a hold record, and it accepts
// only a held outcome, which only classifyXFSDeleteStageCleanup produces from a
// holdable cause. Every hold therefore traces back to an allowlisted site. The
// record starts in the removal phase; its caller sets the outcome's phase
// through setHoldPhaseLocked, the only writer of a hold's phase.
func newXFSDeleteHold(outcome deleteStageOutcome, now time.Time) (*xfsDeleteHold, bool) {
	if outcome.kind != deleteStageHeld {
		return nil, false
	}
	return &xfsDeleteHold{
		stage: outcome.stage, reason: outcome.reason,
		since: now, nextAttempt: now,
	}, true
}

// settlesCaller reports whether the readers that infer a deletion's
// completion without a destroy of their own (ListForProof, PrecheckDestroy,
// the hold snapshot's close-wait predicates) may treat the hold as settled: a
// residual hold whose footprint an admission publication already counted.
// Until then those readers see it exactly like the removal phase, so nothing
// releases a caller's accounting before the pool counts the project instead
// (make before break). Destroy's own answer is not gated: it reaches its
// caller only through afterVolumeDestroy, which publishes, and so
// acknowledges, the footprint first.
func (h *xfsDeleteHold) settlesCaller() bool { return h.phase.residual() && h.residualAcknowledged }

// setHoldPhaseLocked is the only writer of a hold's phase. A hold entering
// the residual phase starts unacknowledged under a fresh sequence: its
// footprint counts toward admission from then on, but it keeps holding its
// caller until AcknowledgeResidualAccounting. A hold that stays residual keeps
// its sequence and acknowledgment; one that leaves the phase drops both. The
// caller holds x.mu.
func (x *xfsVolumeManager) setHoldPhaseLocked(hold *xfsDeleteHold, phase xfsDeleteHoldPhase) {
	switch {
	case !phase.residual():
		hold.residualSeq, hold.residualAcknowledged = 0, false
	case !hold.phase.residual():
		x.lastResidualSeq++
		hold.residualSeq, hold.residualAcknowledged = x.lastResidualSeq, false
	}
	hold.phase = phase
}

// AcknowledgeResidualAccounting records that an admission publication counted
// the residual holds the tokens name, so their callers may settle, and
// returns the holds it acknowledged now. A token names one entry into the
// residual phase: a hold that left the phase, or entered it again, since the
// publication's snapshot is not acknowledged. It changes only the manager's
// memory.
func (x *xfsVolumeManager) AcknowledgeResidualAccounting(tokens []residualAccountingToken) []managedVolumeName {
	if len(tokens) == 0 {
		return nil
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	var acknowledged []managedVolumeName
	for _, token := range tokens {
		hold, ok := x.deleteHolds[token.projectID]
		if !ok || !hold.phase.residual() || hold.residualSeq != token.seq || hold.residualAcknowledged {
			continue
		}
		hold.residualAcknowledged = true
		acknowledged = append(acknowledged, hold.stage.volumeID)
	}
	return acknowledged
}

func (h *xfsDeleteHold) view() volumeDeleteHoldView {
	return volumeDeleteHoldView{
		volume: h.stage.volumeID,
		// Every deletion the XFS manager holds is a tombstone.
		tombstone:      true,
		stage:          h.stage.value(),
		projectID:      h.stage.projID,
		phase:          h.phase.kind,
		footprintMB:    h.phase.footprint.mb,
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

// deleteStageOutcomeKind is the closed set of cleanup outcomes.
type deleteStageOutcomeKind uint8

const (
	deleteStageCompleted deleteStageOutcomeKind = iota + 1
	deleteStageHeld
	deleteStageLatched
)

// deleteStageOutcome is the result of one delete-stage cleanup attempt.
// classifyXFSDeleteStageCleanup is its only producer, and result its only
// conversion into the manager's error contract.
type deleteStageOutcome struct {
	kind   deleteStageOutcomeKind
	stage  xfsDeleteStageName
	phase  xfsDeleteHoldPhase
	reason volumeDeleteHoldReason
	err    error
	// callerSettled: the hold is residual and stays acknowledged as counted
	// (xfsDeleteHold.settlesCaller after setHoldPhaseLocked records it). Only
	// PrecheckDestroy reads it; Destroy's own answer does not.
	callerSettled bool
}

// classifyXFSDeleteStageCleanup is the total classification of one attempt's
// error, and the only place a hold cause is read. Its default arm is the latch.
// previous is the hold before the attempt, or nil.
func classifyXFSDeleteStageCleanup(
	stage xfsDeleteStageName,
	previous *xfsDeleteHold,
	err error,
) deleteStageOutcome {
	switch {
	case err == nil:
		return deleteStageOutcome{kind: deleteStageCompleted, stage: stage}
	case errors.Is(err, backendidentity.ErrMutationOutcomeAmbiguous),
		errors.Is(err, ErrVolumeMutationRecoveryPending):
		return deleteStageOutcome{kind: deleteStageLatched, stage: stage, err: err}
	}
	var cause *xfsDeleteHoldCause
	if !errors.As(err, &cause) {
		return deleteStageOutcome{kind: deleteStageLatched, stage: stage, err: err}
	}
	// A tombstone is counted at its name's bound from its first record,
	// whatever an attempt reached and even when none ran yet.
	phase, sized := residualHoldPhase(residualFootprintFromTombstone(stage))
	if !sized {
		return deleteStageOutcome{kind: deleteStageLatched, stage: stage,
			err: fmt.Errorf("xfs tombstone %q carries no bound: %w", stage.value(), err)}
	}
	return deleteStageOutcome{
		kind:   deleteStageHeld,
		stage:  stage,
		phase:  phase,
		reason: cause.reason,
		err:    err,
		// setHoldPhaseLocked keeps an acknowledged residual hold acknowledged
		// only while it stays residual; any other hold settles no caller yet.
		callerSettled: phase.residual() && previous != nil && previous.settlesCaller(),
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
func (o deleteStageOutcome) result() error {
	switch o.kind {
	case deleteStageCompleted:
		return nil
	case deleteStageHeld:
		return fmt.Errorf("%w (phase=%s reason=%s): %w", ErrVolumeDeleteHeld, o.phase.label(), o.reason, o.err)
	default:
		if errors.Is(o.err, ErrVolumeMutationRecoveryPending) {
			return o.err
		}
		return fmt.Errorf("%w: xfs tombstone %q remains authoritative: %w",
			ErrVolumeMutationRecoveryPending, o.stage.value(), o.err)
	}
}

// destroyAnswer is the answer of the Destroy that made the tombstone. Its
// synced rename committed the deletion, so a tombstone that is merely still
// held is a success; that answer reaches its caller only through
// afterVolumeDestroy, which first publishes the bound admission counts.
func (o deleteStageOutcome) destroyAnswer() error {
	if o.kind == deleteStageHeld {
		return nil
	}
	return o.result()
}

// counter is the outcome's volume_delete_outcomes_total series.
func (o deleteStageOutcome) counter() prometheus.Counter {
	switch {
	case o.kind == deleteStageCompleted:
		return volumeDeleteOutcomes.completed
	case o.kind == deleteStageHeld && o.phase.kind == holdPhaseResidual:
		return volumeDeleteOutcomes.heldResidual
	case o.kind == deleteStageHeld && o.phase.kind == holdPhaseUnsized:
		return volumeDeleteOutcomes.heldUnsized
	case o.kind == deleteStageHeld:
		return volumeDeleteOutcomes.heldRemoval
	default:
		return volumeDeleteOutcomes.latched
	}
}

// settleXFSDeleteStageCleanup classifies one attempt's error and records the
// outcome in the hold table, the outcome counter and the log, before the
// attempt's caller sees it.
func (x *xfsVolumeManager) settleXFSDeleteStageCleanup(
	stage xfsDeleteStageName,
	attempt xfsDeleteAttempt,
	err error,
) deleteStageOutcome {
	return x.recordXFSDeleteStageOutcome(stage, attempt, err, true)
}

// recordXFSDeleteStageOutcome is settleXFSDeleteStageCleanup's body. attempted
// is false when no cleanup ran (Start's deferral of a first-time delete, and
// its sizing of recovered holds): that counts no attempt, no backoff and no
// outcome.
func (x *xfsVolumeManager) recordXFSDeleteStageOutcome(
	stage xfsDeleteStageName,
	attempt xfsDeleteAttempt,
	err error,
	attempted bool,
) deleteStageOutcome {
	now := time.Now()
	x.mu.Lock()
	volume := stage.volumeID.value()
	previous := x.deleteHolds[stage.projID]
	if previous != nil && previous.stage != stage {
		previous = nil
	}
	outcome := classifyXFSDeleteStageCleanup(stage, previous, err)
	var (
		hold    volumeDeleteHoldView
		changed bool
	)
	switch outcome.kind {
	case deleteStageCompleted:
		// The cleanup released the project ID before this runs, and without
		// the lease's lock another lease may already hold that ID with a
		// deletion of its own. Only this deletion's hold goes: never whatever
		// is recorded under the ID, and never by its volume's name, which
		// other tombstones share.
		if hold, ok := x.deleteHolds[stage.projID]; ok && hold.stage == stage {
			delete(x.deleteHolds, stage.projID)
		}
	case deleteStageHeld:
		current := previous
		if current == nil {
			current, _ = newXFSDeleteHold(outcome, now)
		}
		changed = previous == nil || previous.phase != outcome.phase || previous.reason != outcome.reason
		x.setHoldPhaseLocked(current, outcome.phase)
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
		if x.deleteHolds == nil {
			x.deleteHolds = make(map[uint32]*xfsDeleteHold)
		}
		// No other deletion can be recorded under this ID: a deletion that
		// is held has not released its project, so no other volume can have
		// been given it.
		x.deleteHolds[stage.projID] = current
		hold = current.view()
	}
	x.mu.Unlock()

	if attempted {
		outcome.counter().Inc()
	}
	switch outcome.kind {
	case deleteStageCompleted:
		if previous != nil {
			x.logger.Info("held volume delete completed",
				"volume_id", volume, "delete_stage", stage.value(), "project_id", stage.projID,
				"attempts", previous.attempts+1)
		}
	case deleteStageHeld:
		// A deletion that is merely still running (interrupted, deferred, or
		// recovered and not yet retried) needs no operator: INFO. A refusal
		// does: WARN. An unchanged hold is DEBUG.
		level := x.logger.Debug
		switch {
		case changed && hold.reason.keepsProgressing() && hold.phase != holdPhaseUnsized:
			level = x.logger.Info
		case changed:
			level = x.logger.Warn
		}
		level("volume delete held",
			"volume_id", volume, "delete_stage", stage.value(), "project_id", stage.projID,
			"phase", hold.phaseLabel(), "reason", hold.reason.String(), "attempts", hold.attempts,
			"next_attempt", hold.nextAttempt, "error", outcome.err)
	default:
		x.logger.Error("volume delete cannot proceed; storage authority must be recovered by a fresh start",
			"volume_id", volume, "delete_stage", stage.value(), "project_id", stage.projID, "error", outcome.err)
	}
	return outcome
}

// recoveredXFSDeleteHold is the hold the startup scan registers for a
// tombstone found on disk: reason recovered, due at once, and not counted
// until classifyRecoveredDeleteHolds has made it durable.
func recoveredXFSDeleteHold(stage xfsDeleteStageName, now time.Time) (*xfsDeleteHold, bool) {
	outcome := classifyXFSDeleteStageCleanup(stage, nil,
		holdable(holdReasonRecovered, errDeleteStageRecovered))
	return newXFSDeleteHold(outcome, now)
}

// heldDeletionOf returns a copy of stage's hold, if it has one. The zero hold
// it returns otherwise is in the removal phase with no reason.
func (x *xfsVolumeManager) heldDeletionOf(stage xfsDeleteStageName) (xfsDeleteHold, bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	hold, ok := x.deleteHolds[stage.projID]
	if !ok || hold.stage != stage {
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
	stage, held := x.heldTombstoneNamed(id)
	if !held {
		// Finished since it was listed, or never a tombstone of this manager.
		return nil
	}
	return x.cleanupXFSDeleteStageWith(ctx, stage, removeCondemnedXFSEntry, removeFromXFSRoot).result()
}

// heldTombstoneNamed returns the held tombstone whose name is exactly name.
func (x *xfsVolumeManager) heldTombstoneNamed(name string) (xfsDeleteStageName, bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, hold := range x.deleteHolds {
		if hold.stage.value() == name {
			return hold.stage, true
		}
	}
	return xfsDeleteStageName{}, false
}

// VolumeDeleteHolds returns the manager's pending deletions and holds, and
// which names its memory still tracks, in one consistent view under x.mu.
func (x *xfsVolumeManager) VolumeDeleteHolds() volumeDeleteHoldSnapshot {
	x.mu.Lock()
	defer x.mu.Unlock()
	snapshot := volumeDeleteHoldSnapshot{
		pending: make(map[string]struct{}, len(x.durableDeleteStages)+len(x.recoveredDeleteStages)),
		holds:   make(map[string]volumeDeleteHoldView, len(x.deleteHolds)),
		staged: make(map[string]struct{},
			len(x.durableDeleteStages)+len(x.recoveredDeleteStages)+len(x.durableStages)+len(x.recoveredStages)),
		mapped:    make(map[string]struct{}, len(x.volumeToID)),
		uncounted: make(map[string]struct{}),
	}
	// A tombstone does not hold its volume's name, so it makes no name
	// pending or staged. Its hold is in the view under its own name, and its
	// volume's name is uncounted until a publication has counted the hold.
	for _, stage := range x.durableDeleteStages {
		if !x.tombstoneCountedLocked(stage) {
			snapshot.uncounted[stage.volumeID.value()] = struct{}{}
		}
	}
	for _, recovered := range x.recoveredDeleteStages {
		if !x.tombstoneCountedLocked(recovered.stage) {
			snapshot.uncounted[recovered.stage.volumeID.value()] = struct{}{}
		}
	}
	for volume := range x.durableStages {
		snapshot.staged[volume] = struct{}{}
	}
	for volume := range x.recoveredStages {
		snapshot.staged[volume] = struct{}{}
	}
	for volume := range x.volumeToID {
		snapshot.mapped[volume] = struct{}{}
	}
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
	// the Lstat leaves a mapping or stage the check below then sees.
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
		return destroyPrecheckNeedsLock, nil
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
	for _, recovered := range x.recoveredStages {
		names = append(names, recovered.stage.value())
	}
	for _, stage := range x.durableStages {
		names = append(names, stage.value())
	}
	unheld := func(stage xfsDeleteStageName) bool {
		hold, ok := x.deleteHolds[stage.projID]
		return !ok || hold.stage != stage
	}
	for _, recovered := range x.recoveredDeleteStages {
		if unheld(recovered.stage) {
			names = append(names, recovered.stage.value())
		}
	}
	for _, stage := range x.durableDeleteStages {
		if unheld(stage) {
			names = append(names, stage.value())
		}
	}
	x.mu.Unlock()
	if len(names) == 0 {
		return nil
	}
	sort.Strings(names)
	return fmt.Errorf("xfs volume root contains interrupted creates or unheld deletes: %s", strings.Join(names, ", "))
}

// removalVisibleDeleteNamesLocked returns the name of every volume with a
// tombstone that has not settled its caller: its rename is in flight, or its
// hold is not yet acknowledged as counted. ListForProof unions them with the
// on-disk listing so that no consumer reads such a name's absence as
// completion. A volume whose tombstones are all acknowledged is settled; the
// admission pool accounts for them instead. The caller holds x.mu.
func (x *xfsVolumeManager) removalVisibleDeleteNamesLocked() []string {
	var names []string
	add := func(stage xfsDeleteStageName) {
		if hold, ok := x.deleteHolds[stage.projID]; ok && hold.stage == stage && hold.settlesCaller() {
			return
		}
		names = append(names, stage.volumeID.value())
	}
	for _, stage := range x.durableDeleteStages {
		add(stage)
	}
	for _, recovered := range x.recoveredDeleteStages {
		add(recovered.stage)
	}
	return names
}

// tombstoneCountedLocked reports whether an admission publication has counted
// the tombstone: it is held, and its hold is acknowledged. The caller holds
// x.mu.
func (x *xfsVolumeManager) tombstoneCountedLocked(stage xfsDeleteStageName) bool {
	hold, ok := x.deleteHolds[stage.projID]
	return ok && hold.stage == stage && hold.settlesCaller()
}

// uncountedTombstonesOfLocked returns the tombstones of the volumes that
// carried name which no admission publication has counted yet. The caller
// holds x.mu.
func (x *xfsVolumeManager) uncountedTombstonesOfLocked(name managedVolumeName) []xfsDeleteStageName {
	var tombstones []xfsDeleteStageName
	add := func(stage xfsDeleteStageName) {
		if stage.volumeID == name && !x.tombstoneCountedLocked(stage) &&
			!slices.Contains(tombstones, stage) {
			tombstones = append(tombstones, stage)
		}
	}
	for _, stage := range x.durableDeleteStages {
		add(stage)
	}
	for _, recovered := range x.recoveredDeleteStages {
		add(recovered.stage)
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

// classifyRecoveredDeleteHolds counts every tombstone the startup scan found,
// before the Backend serves. A tombstone found on disk was renamed by a
// process that may have died before its parent sync, and that process may
// already have answered its caller. One sync makes every one of them durable,
// and each is then counted at the bound in its name. It reads no quota and
// removes nothing. A sync that fails is a fault of the shared root and fails
// Start.
func (x *xfsVolumeManager) classifyRecoveredDeleteHolds() error {
	x.mu.Lock()
	var candidates []xfsDeleteStageName
	for _, hold := range x.deleteHolds {
		if hold.reason == holdReasonRecovered && hold.attempts == 0 && hold.phase.kind == holdPhaseRemoval {
			candidates = append(candidates, hold.stage)
		}
	}
	x.mu.Unlock()
	if len(candidates) == 0 {
		return nil
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].value() < candidates[j].value() })
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return fmt.Errorf("open xfs root to count recovered tombstones: %w", err)
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()
	if err := parent.Sync(); err != nil {
		return fmt.Errorf("make recovered xfs tombstones durable: %w", err)
	}
	for _, stage := range candidates {
		phase, sized := residualHoldPhase(residualFootprintFromTombstone(stage))
		if !sized {
			return fmt.Errorf("recovered xfs tombstone %q carries no bound", stage.value())
		}
		x.setRecoveredHoldPhase(stage, phase)
	}
	return nil
}

// setRecoveredHoldPhase records Start's classification of a recovered hold
// that has had no attempt yet. It counts no attempt and no outcome.
func (x *xfsVolumeManager) setRecoveredHoldPhase(stage xfsDeleteStageName, phase xfsDeleteHoldPhase) {
	x.mu.Lock()
	hold, ok := x.deleteHolds[stage.projID]
	if !ok || hold.stage != stage || hold.attempts != 0 {
		x.mu.Unlock()
		return
	}
	x.setHoldPhaseLocked(hold, phase)
	view := hold.view()
	x.mu.Unlock()
	if phase.kind == holdPhaseUnsized {
		x.logger.Warn("volume delete held",
			"volume_id", stage.volumeID.value(), "delete_stage", stage.value(), "project_id", stage.projID,
			"phase", view.phaseLabel(), "reason", view.reason.String(), "attempts", view.attempts,
			"next_attempt", view.nextAttempt, "error", errDeleteStageRecovered)
	}
}
