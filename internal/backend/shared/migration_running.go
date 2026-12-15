package shared

import (
	"encoding/hex"
	"errors"
	"fmt"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
	"github.com/manifest-network/fred/internal/migration"
)

var (
	ErrRunningSourceConflict  = errors.New("running migration source unavailable or changed")
	ErrCloseSubmissionPending = errors.New("migration close submission unresolved")
)

// RecoveryLimit covers the right to retain already charged bytes. It is
// independent of the ordinary eviction window and the destination pool.
type RecoveryLimit struct {
	Count  int
	DiskMB int64
}

// RunningSourceConfig is frozen at store open. All three limits must be
// funded, including the default partition when no partition is configured.
// Reducing any limit can refuse a new hold but never cancels an old one.
type RunningSourceConfig struct {
	Host            RecoveryLimit
	Tenant          RecoveryLimit
	Partition       RecoveryLimit
	PartitionSource string
}

func (l *RecoveryLimit) consume(mb int64) error {
	if mb <= 0 || l.Count <= 0 || l.DiskMB < mb {
		return fmt.Errorf("%w: running migration recovery allowance", backend.ErrInsufficientResources)
	}
	l.Count--
	l.DiskMB -= mb
	return nil
}

func (c RunningSourceConfig) admit(tx *bolt.Tx, next runningRecord) error {
	// Decrement a local copy, avoiding overflow even under a smaller config.
	count := func(r runningRecord) error {
		if err := c.Host.consume(r.DiskMB); err != nil {
			return err
		}
		if r.Source.Intent.Tenant != next.Source.Intent.Tenant {
			return nil
		}
		if err := c.Tenant.consume(r.DiskMB); err != nil {
			return err
		}
		if r.Partition == next.Partition {
			return c.Partition.consume(r.DiskMB)
		}
		return nil
	}
	if err := count(next); err != nil {
		return err
	}
	_, owners, err := runningBuckets(tx)
	if err != nil || owners == nil {
		return err
	}
	var held uint64
	err = owners.ForEach(func(lease, _ []byte) error {
		held++
		r, err := runningOwner(tx, string(lease))
		if err != nil {
			return err
		}
		if r == nil {
			return ErrRunningSourceConflict
		}
		return count(*r)
	})
	if err != nil {
		return err
	}
	if held != owners.Sequence() {
		return errors.New("running migration owner count mismatch")
	}
	return nil
}

// RunningSourcePin is scoped to the settlement which admitted the request.
// A fence can be reported to the coordinator. It grants no right to close
// a lease, access volumes or cancel an outstanding reservation.
type RunningSourcePin struct {
	issuer        *CloseSettlement
	runningSource migration.RunningSource
	runningFence  uint64
}

func (p RunningSourcePin) Fence() uint64 { return p.runningFence }

// Keep the two journals' key spaces disjoint even when malicious commands
// use the same migration ID for two different leases. Lease lock first,
// then the source key lock. Ordinary lease mutations never take the latter.
func (s *CloseSettlement) lockMigrationSource(lease string) func() {
	unlock := s.lockLease(lease)
	s.retentions.sourceCommands.Lock()
	return func() {
		s.retentions.sourceCommands.Unlock()
		unlock()
	}
}

func (s *CloseSettlement) rejectRunningKey(i migration.Intent) error {
	return s.callbacks.view(func(tx *bolt.Tx) error {
		r, err := readRunningRequest(tx, i.Key())
		if err != nil {
			return err
		}
		if r != nil {
			return ErrRunningSourceConflict
		}
		return nil
	})
}

func (s *CloseSettlement) rejectRetainedKey(i migration.Intent) error {
	return s.retentions.view(func(tx *bolt.Tx) error {
		r, err := readMigrationSource(tx, i.Key())
		if err != nil {
			return err
		}
		if r != nil {
			return ErrRunningSourceConflict
		}
		return nil
	})
}

// A completed maintenance operation can leave no head. A present head
// must be the succeeded operation for this lease and principal.
func runningHead(tx *bolt.Tx, i migration.Intent) (string, OperationID, error) {
	head, found, err := getLeaseMutationHeadTx(tx, i.SourceLease)
	if err != nil {
		return "", OperationID{}, err
	}
	if !found {
		return sourceDigest([]byte("fred:running-source:no-head:v1")), OperationID{}, nil
	}
	op, ok := head.(operationLeaseMutationHead)
	if !ok || op.claim.entry.State != operationIntentSucceeded ||
		op.claim.Tenant() != i.Tenant || op.claim.ProviderUUID() != i.ProviderUUID ||
		op.claim.Backend() != i.Source.Backend || op.claim.BackendStorageID().String() != i.Source.StorageID {
		return "", OperationID{}, ErrRunningSourceConflict
	}
	return sourceDigest(tx.Bucket(callbackLeaseMutationHeadBucketName).Get([]byte(i.SourceLease))), op.claim.OperationID(), nil
}

// runningRelease uses exactly the immutable release which would authorize
// a projected close. Legacy or incomplete runtime identity fails closed.
func (s *CloseSettlement) runningRelease(i migration.Intent) (Release, migration.RunningSource, error) {
	var none migration.RunningSource
	if !s.retentions.ownsMigrationSource(i) {
		return Release{}, none, ErrRunningSourceConflict
	}
	row, err := s.retentions.Get(i.SourceLease)
	if err != nil {
		return Release{}, none, err
	}
	if row != nil {
		return Release{}, none, ErrRunningSourceConflict
	}
	release, claim, found, err := s.releases.claimForClose(i.SourceLease)
	if err != nil {
		return Release{}, none, err
	}
	identity, ok := release.RuntimeIdentity()
	if !found || !ok || release.Status != "active" || !identity.OperationID().Valid() ||
		identity.Tenant() != i.Tenant || identity.ProviderUUID() != i.ProviderUUID ||
		release.OperationID != identity.OperationID() {
		return Release{}, none, ErrRunningSourceConflict
	}
	digest := claim.Digest()
	return release, migration.RunningSource{
		Intent: i, ReleaseVersion: claim.Version(), ReleaseSHA256: hex.EncodeToString(digest[:]),
	}, nil
}

func observeRunningHead(tx *bolt.Tx, release Release, source migration.RunningSource) (migration.RunningSource, error) {
	digest, operation, err := runningHead(tx, source.Intent)
	if err != nil {
		return migration.RunningSource{}, err
	}
	if !operation.IsZero() && operation != release.OperationID {
		return migration.RunningSource{}, ErrRunningSourceConflict
	}
	source.HeadSHA256 = digest
	return source, nil
}

// ObserveRunningSource returns a detached observation for the signed pin.
// A mutation may win immediately after this method releases the lease gate.
func (s *CloseSettlement) ObserveRunningSource(i migration.Intent) (migration.RunningSource, error) {
	var none migration.RunningSource
	if !s.valid() || i.Validate() != nil {
		return none, ErrRunningSourceConflict
	}
	unlock := s.lockLease(i.SourceLease)
	defer unlock()
	release, source, err := s.runningRelease(i)
	if err != nil {
		return none, err
	}
	err = s.callbacks.view(func(tx *bolt.Tx) error {
		var readErr error
		source, readErr = observeRunningHead(tx, release, source)
		return readErr
	})
	if err != nil {
		return none, err
	}
	return source, nil
}

func (c RunningSourceConfig) price(release Release, source migration.RunningSource) (runningRecord, error) {
	disk, err := SumSKUResourceSnapshotDiskMB(release.Items, release.ResourceProfiles)
	if err != nil || disk <= 0 {
		return runningRecord{}, ErrRunningSourceConflict
	}
	stack, err := manifest.ParseStoredPayload(release.Manifest)
	if err != nil {
		return runningRecord{}, err
	}
	if err := manifest.ValidateStackAgainstItems(stack, release.Items); err != nil {
		return runningRecord{}, err
	}
	selector, err := ParsePartitionSource(c.PartitionSource)
	if err != nil {
		return runningRecord{}, err
	}
	partition, _, _ := ExtractPartition(selector, PartitionInputs{Manifest: stack})
	return runningRecord{Source: source, Phase: runningHeld, DiskMB: disk, Partition: partition}, nil
}

func (s *CloseSettlement) PinRunningSource(command migration.PinRunning) (RunningSourcePin, error) {
	var none RunningSourcePin
	if !s.valid() {
		return none, ErrRunningSourceConflict
	}
	store := s.retentions
	request, err := store.migrationAuthority.PinRunning(command)
	if err != nil {
		return none, err
	}
	unlock := s.lockMigrationSource(request.Intent.SourceLease)
	defer unlock()
	if err := s.rejectRetainedKey(request.Intent); err != nil {
		return none, err
	}
	// Defer a full journal error until the exact ownership check below.
	slot, slotErr := s.sourceSlotFor(request.Intent)
	release, source, err := s.runningRelease(request.Intent)
	if err != nil {
		return none, err
	}
	var result runningRecord
	err = s.callbacks.update(func(tx *bolt.Tx) error {
		verified, err := store.migrationAuthority.PinRunning(command)
		if err != nil {
			return err
		}
		current, err := observeRunningHead(tx, release, source)
		if err != nil {
			return err
		}
		if current != verified {
			return ErrRunningSourceConflict
		}
		existing, err := readRunningRequest(tx, verified.Intent.Key())
		if err != nil {
			return err
		}
		if existing != nil {
			if existing.Source != verified || (existing.Phase != runningHeld && existing.Phase != runningArmed) {
				return ErrRunningSourceConflict
			}
			if slotErr != nil {
				return slotErr
			}
			result = *existing
			return nil
		}
		// An exclusive owner is decisive even under a saturated budget.
		owner, err := runningOwner(tx, verified.Intent.SourceLease)
		if err != nil {
			return err
		}
		if owner != nil {
			return ErrRunningSourceConflict
		}
		if slotErr != nil {
			return slotErr
		}
		if !slot.matches(store, verified.Intent) {
			return ErrRunningSourceConflict
		}
		next, err := store.runningConfig.price(release, verified)
		if err != nil {
			return err
		}
		if err := store.runningConfig.admit(tx, next); err != nil {
			return err
		}
		result, err = writeRunningRequest(tx, next)
		return err
	})
	if err != nil {
		return none, err
	}
	return RunningSourcePin{issuer: s, runningSource: result.Source, runningFence: result.Fence}, nil
}

// ArmRunningClose acknowledges only the still-current reservation named by
// a provider command. It records permission for a possible external close.
// It does not submit a transaction or start a local teardown.
func (s *CloseSettlement) ArmRunningClose(pin RunningSourcePin, command migration.ArmClose) error {
	if !s.valid() || pin.issuer != s || pin.runningFence == 0 {
		return ErrRunningSourceConflict
	}
	store := s.retentions
	unlock := s.lockMigrationSource(pin.runningSource.Intent.SourceLease)
	defer unlock()
	release, source, err := s.runningRelease(pin.runningSource.Intent)
	if err != nil {
		return err
	}
	return s.callbacks.update(func(tx *bolt.Tx) error {
		binding, err := store.migrationAuthority.ArmClose(command)
		if err != nil {
			return err
		}
		current, err := observeRunningHead(tx, release, source)
		if err != nil {
			return err
		}
		if binding.Source != current || current != pin.runningSource || binding.SourceFence != pin.runningFence {
			return ErrRunningSourceConflict
		}
		r, err := readRunningRequest(tx, current.Intent.Key())
		if err != nil {
			return err
		}
		if r == nil || r.Source != current || r.Fence != binding.SourceFence {
			return ErrRunningSourceConflict
		}
		if r.Phase == runningArmed && r.binding() == binding {
			return nil
		}
		if r.Phase != runningHeld {
			return ErrRunningSourceConflict
		}
		r.Phase = runningArmed
		r.Submission = &closeSubmission{DestinationFence: binding.DestinationFence, TransactionSHA256: binding.TransactionSHA256}
		_, err = writeRunningRequest(tx, *r)
		return err
	})
}

// AbortRunningSource persists the cancellation even when a previously
// authorized close could still land. Report that outcome only after commit.
// An abort arriving before a delayed pin installs a permanent replay fence.
func (s *CloseSettlement) AbortRunningSource(command migration.AbortRunning) error {
	if !s.valid() {
		return ErrRunningSourceConflict
	}
	store := s.retentions
	request, err := store.migrationAuthority.AbortRunning(command)
	if err != nil {
		return err
	}
	if !store.ownsMigrationSource(request.Intent) {
		return ErrRunningSourceConflict
	}
	unlock := s.lockMigrationSource(request.Intent.SourceLease)
	defer unlock()
	closed, err := s.closedRunningOwner(request)
	if err != nil {
		return err
	}
	if closed != nil {
		return store.abortClosedRunning(command, *closed)
	}
	// Only this exact protected close may span both journals.
	var retained *migrationSourceRecord
	if err := store.view(func(tx *bolt.Tx) error {
		var err error
		retained, err = readMigrationSource(tx, request.Intent.Key())
		return err
	}); err != nil {
		return err
	}
	var outcome error
	err = s.callbacks.update(func(tx *bolt.Tx) error {
		source, err := store.migrationAuthority.AbortRunning(command)
		if err != nil {
			return err
		}
		r, err := readRunningRequest(tx, source.Intent.Key())
		if err != nil {
			return err
		}
		if retained != nil && (r == nil || !r.protection().owns(retained)) {
			return ErrRunningSourceConflict
		}
		if r == nil {
			_, err = writeRunningRequest(tx, runningRecord{Source: source, Phase: runningReleased})
			return err
		}
		if r.Source != source {
			return ErrRunningSourceConflict
		}
		switch r.Phase {
		case runningHeld:
			r.Phase, r.DiskMB, r.Partition = runningReleased, 0, ""
		case runningArmed:
			r.Phase = runningPending
			outcome = ErrCloseSubmissionPending
		case runningPending:
			outcome = ErrCloseSubmissionPending
			return nil
		case runningClosing:
			r.Phase = runningCancelClosing
		case runningCancelClosing, runningReleased, runningExcluded:
			return nil
		default:
			return ErrRunningSourceConflict
		}
		_, err = writeRunningRequest(tx, *r)
		return err
	})
	if err != nil {
		return err
	}
	return outcome
}

// ExcludeRunningClose releases the recovery allowance only after a durable
// abort and the matching provider assertion of definitive exclusion.
func (s *CloseSettlement) ExcludeRunningClose(command migration.ExcludeClose) error {
	if !s.valid() {
		return ErrRunningSourceConflict
	}
	store := s.retentions
	request, err := store.migrationAuthority.ExcludeClose(command)
	if err != nil {
		return err
	}
	if !store.ownsMigrationSource(request.Source.Intent) {
		return ErrRunningSourceConflict
	}
	unlock := s.lockMigrationSource(request.Source.Intent.SourceLease)
	defer unlock()
	return s.callbacks.update(func(tx *bolt.Tx) error {
		binding, err := store.migrationAuthority.ExcludeClose(command)
		if err != nil {
			return err
		}
		r, err := readRunningRequest(tx, binding.Source.Intent.Key())
		if err != nil {
			return err
		}
		if r == nil || r.binding() != binding {
			return ErrRunningSourceConflict
		}
		if r.Phase == runningExcluded {
			return nil
		}
		if r.Phase != runningPending {
			return ErrRunningSourceConflict
		}
		r.Phase, r.DiskMB, r.Partition = runningExcluded, 0, ""
		_, err = writeRunningRequest(tx, *r)
		return err
	})
}

// Rejoin the two primary journals when constructing the service. Copy
// only the active lease keys out of the read transaction. Revalidate each
// hold under its gate before inspecting the matching release and retention.
// A changed configuration cannot turn a missing release into a refund.
func (s *CloseSettlement) verifyRunningSources() error {
	if err := s.verifySourceCapacity(); err != nil {
		return err
	}
	var leases []string
	if err := s.callbacks.view(func(tx *bolt.Tx) error {
		_, owners, err := runningBuckets(tx)
		if err != nil || owners == nil {
			return err
		}
		return owners.ForEach(func(lease, _ []byte) error {
			leases = append(leases, string(lease))
			return nil
		})
	}); err != nil {
		return err
	}
	for _, lease := range leases {
		if err := s.verifyRunningLease(lease); err != nil {
			return err
		}
	}
	return nil
}

func (s *CloseSettlement) verifyRunningLease(lease string) error {
	unlock := s.lockMigrationSource(lease)
	defer unlock()
	var r *runningRecord
	if err := s.callbacks.view(func(tx *bolt.Tx) error {
		var err error
		r, err = runningOwner(tx, lease)
		return err
	}); err != nil {
		return err
	}
	if r == nil {
		return nil
	} // cancellation won before this lease was locked
	if r.closing() || r.closed() {
		return s.verifyClosingSource(*r)
	}
	if err := s.rejectRetainedKey(r.Source.Intent); err != nil {
		return err
	}
	release, source, err := s.runningRelease(r.Source.Intent)
	if err != nil {
		return err
	}
	disk, err := SumSKUResourceSnapshotDiskMB(release.Items, release.ResourceProfiles)
	if err != nil || disk != r.DiskMB {
		return ErrRunningSourceConflict
	}
	return s.callbacks.view(func(tx *bolt.Tx) error {
		current, err := observeRunningHead(tx, release, source)
		if err != nil {
			return err
		}
		if current != r.Source {
			return ErrRunningSourceConflict
		}
		return nil
	})
}
