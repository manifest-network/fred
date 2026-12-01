package docker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/manifest-network/fred/internal/util"
)

// Held volume deletions (ENG-1117).
//
// A volume is deleted by renaming its directory to a tombstone, and the
// rename commits the deletion (volume_xfs_tombstone.go). A tombstone whose
// cleanup the XFS manager could not finish, for a reason confined to that one
// deletion, is held instead of stopping the Backend. The tombstone's name is
// the only durable record; the hold lives in the manager's memory and is
// rebuilt from the name at startup. While held:
//
//   - the volume's name is free: a new volume may carry it;
//   - the tombstone's project ID stays reserved, with its limits;
//   - the admission account includes the bound in the tombstone's name from
//     the hold's first record. The pool counts it from the next successful
//     publication, which also acknowledges the hold. The Destroy that made
//     the tombstone answers nil, but that answer reaches its caller only
//     through afterVolumeDestroy, which publishes first. Every reader that
//     infers completion without a destroy of its own (ListForProof,
//     PrecheckDestroy) treats the volume as still there until the hold is
//     acknowledged. So no caller releases its own accounting before the pool
//     counts the tombstone instead (make before break).
//
// No close and no operation waits for a tombstone. Only the background hold
// executor runs held work, through RetryHeldVolumeDelete in the
// storage-mutation bracket under the lease's namespace lock.

// volumeDeleteDeferral is Backend.Start's deferral of a volume manager's
// deletions. While one is open, a Destroy commits its rename and hands the
// tombstone to the hold executor without attempting its cleanup, so that
// Start never waits on a tenant tree. Start opens it at its entry
// and ends it when the executor starts, or when Start returns before that.
//
// A manager is constructed with no deferral open, so a manager that no
// Backend is starting (an offline tool, or a test driving a manager directly)
// deletes inline under its short budget and never depends on an executor it
// does not have. Only DeferDeletesUntilExecutorRuns opens a deferral, and the
// composition file is its only production caller (forbidigo); only the
// returned value ends it. The zero value defers nothing.
type volumeDeleteDeferral struct {
	release func()
}

// End ends the deferral. Ending it again, or ending the zero value, does
// nothing.
func (d volumeDeleteDeferral) End() {
	if d.release != nil {
		d.release()
	}
}

const (
	// volumeDeleteHoldInterval paces the hold executor. Its first pass runs as
	// soon as Start returns.
	volumeDeleteHoldInterval = 30 * time.Second
	// volumeDeleteHoldPassBudget bounds one pass over the due holds.
	volumeDeleteHoldPassBudget = 60 * time.Second
	// volumeDeleteHoldSlice bounds one hold's attempt, so one large tree
	// cannot hold its lease's namespace, or the pass, for long; an attempt cut
	// short is held with reason deadline and stays due.
	volumeDeleteHoldSlice = 15 * time.Second
	// volumeDeleteHoldMinSlice is the least budget worth starting an attempt.
	volumeDeleteHoldMinSlice = time.Second
	// volumeDeleteHoldWorkers bounds how many attempts one pass runs at once.
	// Two attempts never share a lease (they would contend for its namespace
	// lock), so one very large deletion cannot serialize every other lease's.
	volumeDeleteHoldWorkers = 2
	// volumeDeleteHoldComponent labels the executor's recovered panics.
	volumeDeleteHoldComponent = "docker_volume_delete_hold"
)

// volumeDeleteHoldView is a read-only copy of one hold. It grants nothing: the
// executor's retry re-reads the hold under the manager's lock.
type volumeDeleteHoldView struct {
	// volume is the volume the tombstone deleted. Its name is free: a new
	// volume may carry it, and so may other tombstones.
	volume managedVolumeName
	// tombstone is its name, which is what addresses the hold.
	tombstone   string
	projectID   uint32
	footprintMB int64
	reason      volumeDeleteHoldReason
	attempts    int
	// contentRemoved: the last attempt removed content of the tombstone. It
	// is the only evidence that an interrupted attempt moved the deletion
	// forward.
	contentRemoved bool
	since          time.Time
	lastAttempt    time.Time
	nextAttempt    time.Time
	// callerSettled: an admission publication counted the hold's footprint
	// (xfsDeleteHold.settlesCaller).
	callerSettled bool
	// residualSeq names this hold among every hold the manager has had.
	residualSeq uint64
}

// id is the name that addresses this deletion, in a snapshot and for a retry:
// the tombstone's own name.
func (v volumeDeleteHoldView) id() string { return v.tombstone }

// volumeDeleteHoldSnapshot is one point-in-time view of a manager's held
// tombstones, each under the name that addresses it. Managers that never hold
// a deletion return the zero value.
type volumeDeleteHoldSnapshot struct {
	holds map[string]volumeDeleteHoldView
}

// residualAccountingToken names one hold that an admission publication
// counted: the project ID its deletion retires, and its sequence. Only
// admissionAccount builds one.
type residualAccountingToken struct {
	projectID uint32
	seq       uint64
}

// heldDeletionAccount is the admission pool's view of the held tombstones:
// the sum of their bounds, and the holds not yet acknowledged as counted.
type heldDeletionAccount struct {
	residualMB     int64
	unacknowledged []residualAccountingToken
}

// admissionAccount sums the bounds of the held tombstones, saturating rather
// than wrapping, and names the holds that a successful publication of this
// account may acknowledge.
func (s volumeDeleteHoldSnapshot) admissionAccount() heldDeletionAccount {
	var account heldDeletionAccount
	for _, hold := range s.holds {
		if !hold.callerSettled {
			account.unacknowledged = append(account.unacknowledged,
				residualAccountingToken{projectID: hold.projectID, seq: hold.residualSeq})
		}
		if hold.footprintMB > math.MaxInt64-account.residualMB {
			account.residualMB = math.MaxInt64
			continue
		}
		account.residualMB += hold.footprintMB
	}
	return account
}

// tombstoneTotals is the held tombstones of a snapshot: how many, the sum of
// their bounds in MiB, and when the oldest was first held (zero when none).
type tombstoneTotals struct {
	count     int
	countedMB int64
	oldest    time.Time
}

// tombstones sums the held tombstones, saturating rather than wrapping.
func (s volumeDeleteHoldSnapshot) tombstones() tombstoneTotals {
	var totals tombstoneTotals
	for _, hold := range s.holds {
		totals.count++
		if hold.footprintMB > math.MaxInt64-totals.countedMB {
			totals.countedMB = math.MaxInt64
		} else {
			totals.countedMB += hold.footprintMB
		}
		if totals.oldest.IsZero() || hold.since.Before(totals.oldest) {
			totals.oldest = hold.since
		}
	}
	return totals
}

// compareHeldDeletions orders two held deletions by volume, then by tombstone:
// several tombstones may share a volume's name.
func compareHeldDeletions(a, b volumeDeleteHoldView) int {
	if c := strings.Compare(a.volume.value(), b.volume.value()); c != 0 {
		return c
	}
	return strings.Compare(a.tombstone, b.tombstone)
}

// dueInOrder returns the holds due at now, least recently attempted first
// (never-attempted first), then by name, so one pass's budget rotates over
// every hold instead of starving the ones a busy hold keeps behind it.
func (s volumeDeleteHoldSnapshot) dueInOrder(now time.Time) []volumeDeleteHoldView {
	due := make([]volumeDeleteHoldView, 0, len(s.holds))
	for _, hold := range s.holds {
		if !now.Before(hold.nextAttempt) {
			due = append(due, hold)
		}
	}
	slices.SortFunc(due, func(a, b volumeDeleteHoldView) int {
		if c := a.lastAttempt.Compare(b.lastAttempt); c != 0 {
			return c
		}
		return compareHeldDeletions(a, b)
	})
	return due
}

// afterVolumeDestroy publishes, before a destroy's caller can act on its
// answer, any tombstone the destroy left held or finished: a held tombstone
// settles its caller, so its bound must already be in the admission pool, and
// the publication acknowledges it for every other reader too. Every destroy
// entry point in the composition file calls it. A failed publication fails
// the destroy, so the caller keeps its own accounting and retries.
func (b *Backend) afterVolumeDestroy(destroyErr error) error {
	if err := b.refreshHeldResidualAccounting(); err != nil {
		return errors.Join(destroyErr, fmt.Errorf("account held volume deletions: %w", err))
	}
	return destroyErr
}

// destroyPrecheckVerdict is PrecheckDestroy's closed answer. Its zero value is
// the conservative one: take the namespace lock and call Destroy.
type destroyPrecheckVerdict uint8

const (
	// destroyPrecheckNeedsLock: the manager cannot answer from its own state.
	destroyPrecheckNeedsLock destroyPrecheckVerdict = iota
	// destroyPrecheckGone: an identity-bound Lstat proved the volume's path
	// absent, and the name has no create stage, no project mapping and no
	// tombstone that admission does not count yet; the destroy answers nil
	// without the lock.
	destroyPrecheckGone
	// destroyPrecheckUncounted: an identity-bound Lstat proved the path
	// absent, but the volume was renamed to a tombstone that admission does
	// not count yet. The name is not a volume and must not be read as one
	// (retained, renamed, requota'd), and it is not settled either: only a
	// locked destroy, which publishes before it answers, settles it.
	destroyPrecheckUncounted
)

// precheckDestroy answers a destroy of id from the manager's own state,
// without the lease's namespace lock (ENG-1117): a positively absent name
// with nothing pending answers nil. answered is false when the destroy must
// take the lock. It is what keeps a close, the reaper, or HTTP Deprovision
// from waiting behind the hold executor's slice on a name that needs no work.
// A malformed name is answered with its parse error, as the locked destroy
// would.
func (b *Backend) precheckDestroy(id string) (answered bool, err error) {
	// The locked path refuses every destroy once storage authority latched
	// (authorizeStorageMutation); the lock-free answer must refuse as well, or
	// a caller could settle on a memory-and-Lstat "gone" after the latch.
	if authorityErr := b.terminalStorageAuthorityError(); authorityErr != nil {
		return true, fmt.Errorf("destroy volume %q: %w", id, authorityErr)
	}
	name, parseErr := parseManagedVolumeName(id)
	if parseErr != nil {
		return true, fmt.Errorf("destroy volume %q: %w", id, parseErr)
	}
	verdict, err := b.volumes.PrecheckDestroy(name)
	if err != nil {
		return true, err
	}
	return verdict == destroyPrecheckGone, nil
}

// volumeDeleteHoldPassReport is what one executor pass did.
type volumeDeleteHoldPassReport struct {
	// attempted counts the holds the pass retried.
	attempted int
	// progressed is set when an attempt reached the manager and moved its
	// hold forward: it completed, or ran out of its slice after removing
	// content. The executor then starts its next pass at once instead of
	// waiting for its interval.
	progressed bool
}

// volumeDeleteHoldExecutorState is the hold executor's own memory: when it
// last dispatched each hold, so that a hold whose attempts fail before they
// reach the manager (and so never update the hold's lastAttempt) still
// rotates behind the others.
type volumeDeleteHoldExecutorState struct {
	mu             sync.Mutex
	lastDispatched map[string]time.Time
}

// dispatched records that hold name was handed to an attempt at now.
func (s *volumeDeleteHoldExecutorState) dispatched(name string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastDispatched == nil {
		s.lastDispatched = make(map[string]time.Time)
	}
	s.lastDispatched[name] = now
}

// order sorts due in place for dispatch: by the later of the manager's last
// attempt and this executor's last dispatch, oldest first, then by name. It
// forgets the dispatch times of names no longer held.
func (s *volumeDeleteHoldExecutorState) order(due []volumeDeleteHoldView, held volumeDeleteHoldSnapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for name := range s.lastDispatched {
		if _, ok := held.holds[name]; !ok {
			delete(s.lastDispatched, name)
		}
	}
	last := func(hold volumeDeleteHoldView) time.Time {
		if dispatched := s.lastDispatched[hold.id()]; dispatched.After(hold.lastAttempt) {
			return dispatched
		}
		return hold.lastAttempt
	}
	slices.SortStableFunc(due, func(a, b volumeDeleteHoldView) int {
		if c := last(a).Compare(last(b)); c != 0 {
			return c
		}
		return compareHeldDeletions(a, b)
	})
}

// holdDispatchQueue hands one pass's due holds to its workers in order, and
// never two holds of the same lease at once.
type holdDispatchQueue struct {
	mu    sync.Mutex
	ready *sync.Cond
	queue []volumeDeleteHoldView
	busy  map[string]struct{}
}

func newHoldDispatchQueue(due []volumeDeleteHoldView) *holdDispatchQueue {
	q := &holdDispatchQueue{queue: due, busy: make(map[string]struct{})}
	q.ready = sync.NewCond(&q.mu)
	return q
}

// next returns the first queued hold whose lease no attempt is working on,
// waiting while every queued hold's lease is busy. It reports false once the
// queue is empty or ctx (the pass budget) can no longer fit an attempt.
func (q *holdDispatchQueue) next(ctx context.Context) (volumeDeleteHoldView, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for {
		if len(q.queue) == 0 || ctx.Err() != nil {
			return volumeDeleteHoldView{}, false
		}
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < volumeDeleteHoldMinSlice {
			return volumeDeleteHoldView{}, false
		}
		for i, hold := range q.queue {
			lease := managedVolumeLeaseUUID(hold.volume)
			if _, busy := q.busy[lease]; busy {
				continue
			}
			q.queue = slices.Delete(q.queue, i, i+1)
			q.busy[lease] = struct{}{}
			return hold, true
		}
		// Every queued hold's lease has an attempt running; each ends within
		// its slice and wakes this worker.
		q.ready.Wait()
	}
}

// finish releases hold's lease to the next queued hold.
func (q *holdDispatchQueue) finish(hold volumeDeleteHoldView) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.busy, managedVolumeLeaseUUID(hold.volume))
	q.ready.Broadcast()
}

// runVolumeDeleteHoldPass retries the due holds, one bounded slice each, until
// ctx (the pass budget) runs out: least recently tried first, up to
// volumeDeleteHoldWorkers at once on different leases. Each
// retry runs through retry, which the composition binds to the
// storage-mutation bracket under the hold's lease namespace; it never takes the
// global recovery gate, so one hold never stalls another lease.
func (b *Backend) runVolumeDeleteHoldPass(
	ctx context.Context,
	now time.Time,
	retry backgroundHeldVolumeDeleteRetry,
) volumeDeleteHoldPassReport {
	var report volumeDeleteHoldPassReport
	if retry == nil {
		return report
	}
	held := b.volumes.VolumeDeleteHolds()
	due := held.dueInOrder(now)
	b.holdExecutor.order(due, held)
	queue := newHoldDispatchQueue(due)
	var reportMu sync.Mutex
	var workers sync.WaitGroup
	for range volumeDeleteHoldWorkers {
		workers.Go(func() {
			for {
				hold, ok := queue.next(ctx)
				if !ok {
					return
				}
				b.holdExecutor.dispatched(hold.id(), time.Now())
				attempt := b.attemptHeldVolumeDelete(ctx, hold, retry)
				queue.finish(hold)
				reportMu.Lock()
				report.attempted++
				report.progressed = report.progressed || attempt.progressed
				reportMu.Unlock()
			}
		})
	}
	workers.Wait()
	return report
}

// heldDeleteAttempt is what one attempt did to its hold.
type heldDeleteAttempt struct {
	// progressed: the manager recorded the attempt and the hold moved
	// forward (see volumeDeleteHoldPassReport.progressed).
	progressed bool
}

// attemptHeldVolumeDelete runs one bounded attempt of hold inside its own
// panic boundary, since it runs on a pass worker goroutine, and classifies
// what it did from the manager's hold table before and after.
func (b *Backend) attemptHeldVolumeDelete(
	ctx context.Context,
	hold volumeDeleteHoldView,
	retry backgroundHeldVolumeDeleteRetry,
) heldDeleteAttempt {
	var attempt heldDeleteAttempt
	util.RunCleanupIteration(func() error {
		slice, cancel := context.WithTimeout(ctx, volumeDeleteHoldSlice)
		err := retry(slice, hold)
		cancel()
		if err != nil && !errors.Is(err, ErrVolumeDeleteHeld) {
			b.logger.Warn("held volume delete retry failed",
				"volume_id", hold.volume.value(), "tombstone", hold.tombstone, "error", err)
		}
		after, stillHeld := b.volumes.VolumeDeleteHolds().holds[hold.id()]
		attempt = classifyHeldDeleteAttempt(hold, after, stillHeld, time.Now())
		return nil
	}, volumeDeleteHoldComponent, func(any) {
		volumeDeleteHoldCleanupPanics.Inc()
	})
	return attempt
}

// classifyHeldDeleteAttempt compares a hold before and after one attempt. An
// attempt that never reached the manager leaves attempts unchanged and is no
// progress, so an executor whose retries fail early waits for its interval
// instead of spinning. An interrupted attempt is progress only when it removed
// content: a slice spent waiting on the quota subsystem (the zero-usage proof,
// the limit clear) moved nothing forward, so the next pass waits for the
// interval too.
func classifyHeldDeleteAttempt(
	before, after volumeDeleteHoldView,
	stillHeld bool,
	now time.Time,
) heldDeleteAttempt {
	if !stillHeld {
		return heldDeleteAttempt{progressed: true}
	}
	if after.tombstone != before.tombstone || after.attempts <= before.attempts {
		return heldDeleteAttempt{}
	}
	return heldDeleteAttempt{
		progressed: after.reason.keepsProgressing() && after.contentRemoved && !now.Before(after.nextAttempt),
	}
}

// volumeDeleteHoldLoop is the hold executor, the only runner of held
// deletion work. It runs on the Backend's lifetime: first as soon as it
// starts, then on volumeDeleteHoldInterval, except that a pass which moved a
// hold forward is followed at once by the next. It is work-conserving within
// each pass's budget and each attempt's slice, and every pass rotates over all
// due holds, so a large deletion gets consecutive slices without starving the
// others.
func (b *Backend) volumeDeleteHoldLoop() {
	ticker := time.NewTicker(volumeDeleteHoldInterval)
	defer ticker.Stop()
	for b.stopCtx.Err() == nil {
		if b.runVolumeDeleteHoldIteration() {
			continue
		}
		select {
		case <-b.stopCtx.Done():
			return
		case <-ticker.C:
		}
	}
}

// runVolumeDeleteHoldIteration is one executor pass inside the cleanup panic
// boundary: retry the due holds under the pass budget and sample the gauges.
// It reports whether the pass moved a hold forward.
func (b *Backend) runVolumeDeleteHoldIteration() (progressed bool) {
	util.RunCleanupIteration(func() error {
		passCtx, cancel := context.WithTimeout(b.stopCtx, volumeDeleteHoldPassBudget)
		report := b.backgroundMaintenance.retryHeldVolumeDeletes(passCtx)
		cancel()
		b.sampleVolumeDeleteHoldMetrics()
		progressed = report.progressed
		return nil
	}, volumeDeleteHoldComponent, func(any) {
		volumeDeleteHoldCleanupPanics.Inc()
	})
	return progressed
}

// sampleVolumeDeleteHoldMetrics projects the manager's holds into the
// Backend-owned gauges.
func (b *Backend) sampleVolumeDeleteHoldMetrics() {
	tombstones := b.volumes.VolumeDeleteHolds().tombstones()
	volumeTombstones.Set(float64(tombstones.count))
	volumeTombstoneBytes.Set(float64(tombstones.countedMB) * (1 << 20))
	oldest := 0.0
	if !tombstones.oldest.IsZero() {
		oldest = float64(tombstones.oldest.Unix())
	}
	volumeTombstoneOldestTimestamp.Set(oldest)
}
