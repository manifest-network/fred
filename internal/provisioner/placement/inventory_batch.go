package placement

import (
	"errors"
	"log/slog"
	"math"
	"slices"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Only this capture reads mutable ownership facts. The input and decision
// stay inside one locked projection. An older pending denial matters only
// for the exact revision it fenced.
func (s *Store) inventoryInputLocked(fence inventoryFence, projection inventoryProjection, lease string,
	maintenance, inFlight bool, now time.Time) inventoryInput {
	record, exists := s.cache[lease]
	c, present := s.lifecycleCache[lease]
	input := inventoryInput{
		owner: inventoryOwner{lease: lease, providerUUID: s.providerUUID, record: record, exists: exists,
			capability: c, hasCapability: present},
		report:   s.inspectInventoryLocked(projection, lease),
		complete: projection.complete, now: now,
	}
	switch {
	case s.mutationRevisionLocked(lease) > fence.revision:
		input.protection = inventorySuperseded
	case s.restoreSourceClaimedLocked(lease) || s.attemptClaimedLocked(lease):
		input.protection = inventoryClaimed
	case maintenance:
		input.protection = inventoryMaintenancePending
	case inFlight:
		input.protection = inventoryOperationActive
	default:
		input.protection = inventoryWritable
	}
	if s.inventoryDisputedLocked(lease) {
		input.prior = s.inventoryDisputes[lease]
	}
	observations := s.unprojectedPositives[lease][fence.sweepID]
	input.observed = len(observations) != 0
	if len(observations) == 1 {
		for positive := range observations {
			input.only = positive
		}
	}
	return input
}

type inventoryWrite struct {
	lease      string
	placement  Placement
	encoded    []byte
	capability lifecycleCapability
	lifecycle  []byte
}

// A batch is assembled in lease order. Attached lifecycle changes share
// a new placement revision; detached absent narrowing uses lifecycleOnly.
type inventoryBatch struct {
	revision         uint64
	result           projectionResult
	writes           []inventoryWrite
	disputes         map[string]inventoryDispute
	retained         map[string]string
	exactAttempts    []string
	scopedRetentions []string
	requiresRecovery bool
}

func (batch *inventoryBatch) withhold(lease string, barrier inventoryBarrier) {
	batch.result.markFenced(lease)
	batch.result.unresolvedPositives[lease] = struct{}{}
	switch barrier {
	case claimedAttempt:
		batch.exactAttempts = append(batch.exactAttempts, lease)
	case identifiedAttempt:
		// Keep the lease barrier and the durable restart marker.
	case identifiedRetention:
		batch.scopedRetentions = append(batch.scopedRetentions, lease)
	default:
		batch.requiresRecovery = true
	}
}

func (batch *inventoryBatch) stage(input inventoryInput) error {
	lease := input.owner.lease
	var dispute inventoryDispute
	switch d := input.decide().(type) {
	case inventoryPreserved:
		return nil
	case inventoryFenced:
		batch.result.markFenced(lease)
		dispute = d.dispute
		if d.retained && !d.dispute.active() {
			if batch.retained == nil {
				batch.retained = make(map[string]string)
			}
			batch.retained[lease] = input.owner.record.Backend
		}
	case inventoryUnresolved:
		barrier := d.barrier
		if barrier == identifiedRetention && d.dispute.active() {
			barrier = unaccountedPositive
		}
		batch.withhold(lease, barrier)
		dispute = d.dispute
	case *inventoryChange:
		if d == nil {
			return ErrInvalidInventoryEvidence
		}
		if d.keepPositive != noBarrier {
			batch.withhold(lease, d.keepPositive)
		}
		return batch.stageChange(input.owner, d)
	default:
		return ErrInvalidInventoryEvidence
	}
	if dispute.active() {
		if batch.disputes == nil {
			batch.disputes = make(map[string]inventoryDispute)
		}
		batch.disputes[lease] = dispute
	}
	return nil
}

func (batch *inventoryBatch) stageChange(owner inventoryOwner, change *inventoryChange) error {
	write := inventoryWrite{lease: owner.lease, placement: change.placement, capability: owner.capability}
	if change.retained {
		if batch.retained == nil {
			batch.retained = make(map[string]string)
		}
		batch.retained[owner.lease] = change.placement.Backend
	}
	current := owner.capability
	if !owner.hasCapability && change.lifecycle == nil &&
		change.placement.Conflict && !change.placement.isUnownedHold() {
		sentinel := quarantinedLifecycle()
		change.lifecycle = &sentinel
	}
	if change.lifecycle != nil {
		write.capability = *change.lifecycle
	}
	// Persist a quarantine discovered on open even if the decision
	// changes only placement. Never overwrite a corrupt lifecycle row.
	if !current.rawCorrupt && (change.lifecycle != nil || current.needsPersistence) &&
		(!owner.hasCapability || current != write.capability.asWritten()) {
		encoded, err := encodeLifecycleCapability(write.capability)
		if err != nil {
			return mutationFailure("encode inventory lifecycle projection", err)
		}
		write.lifecycle = encoded
	}
	recordHoldTenant := func(p Placement) {
		if change.dispute.RestrictTenant == "" || p.unownedHoldReporter() == "" {
			return
		}
		d := change.dispute
		d.Revision = p.revision
		d.Absent, d.Legacy = false, false
		if batch.disputes == nil {
			batch.disputes = make(map[string]inventoryDispute)
		}
		batch.disputes[owner.lease] = d
	}
	if change.lifecycleOnly {
		if owner.exists || write.lifecycle == nil {
			return nil
		}
		batch.writes = append(batch.writes, write)
		return nil
	}
	if owner.exists && owner.record.revision != 0 && write.lifecycle == nil &&
		equalPlacementIgnoringRevision(write.placement, owner.record) {
		recordHoldTenant(owner.record)
		return nil
	}
	if batch.revision == math.MaxUint64 {
		return errors.New("placement revision exhausted")
	}
	batch.revision++
	write.placement.revision = batch.revision
	encoded, err := encodePlacement(write.placement)
	if err != nil {
		return mutationFailure("encode inventory projection", err)
	}
	write.encoded = encoded
	batch.writes = append(batch.writes, write)
	recordHoldTenant(write.placement)
	return nil
}

func (batch *inventoryBatch) persist(tx *bolt.Tx, next topologyMetadata) error {
	placements, capabilities := tx.Bucket(bucketName), tx.Bucket(lifecycleCapabilityBucketName)
	if placements == nil || capabilities == nil {
		return errors.New("placement lifecycle buckets missing")
	}
	for _, write := range batch.writes {
		key := []byte(write.lease)
		if write.encoded != nil {
			if err := placements.Put(key, write.encoded); err != nil {
				return err
			}
		}
		if write.lifecycle != nil {
			if err := capabilities.Put(key, write.lifecycle); err != nil {
				return err
			}
		}
	}
	return putTopologyMetadata(tx, next)
}

// commitInventoryLocked commits the prepared rows and recovery metadata
// atomically, then publishes exactly those rows. Caller holds s.mu.
func (s *Store) commitInventoryLocked(fence inventoryFence, projection inventoryProjection, batch *inventoryBatch) error {
	unresolvedPositives := batch.result.unresolvedPositives
	unresolvedPositive := len(unresolvedPositives) != 0
	nextMetadata := s.topologyMetadataLocked()
	nextMetadata.InventoryDisputes = batch.disputes
	s.reconcileAttemptWaitsLocked(&nextMetadata, projection, batch)
	if projection.complete {
		if nextMetadata.KnownBackendStorageIDs == nil {
			nextMetadata.KnownBackendStorageIDs = make(map[string]string, len(projection.backendStorageIdentities))
		}
		for backendName, id := range projection.backendStorageIdentities {
			nextMetadata.KnownBackendStorageIDs[backendName] = id.String()
		}
		nextMetadata.BaselineFingerprint = s.topologyFingerprint
		nextMetadata.BaselineTopologyID = s.topologyID
		nextMetadata.InventoryTopologyID = s.topologyID
		nextMetadata.EmptyInventoryBackends = slices.Clone(projection.emptyBackends)
	}
	recoveryCovered := projection.complete
	var excusedReporters []string
	if !recoveryCovered && !unresolvedPositive {
		recoveryCovered, excusedReporters = s.inheritedFenceCoveredLocked(projection.AbsenceEvidence)
	}
	abandonedReporters := []string(nil)
	if (!fence.inheritedPending && !s.inventoryRecoveryRequired || recoveryCovered) && !unresolvedPositive {
		// Clear only this exact live sweep. When an earlier sweep was abandoned,
		// missing or mismatched endpoints cannot account for lost observations.
		// Paired topology coverage can recover the marker despite lease-local
		// ambiguity only after every current positive is durably represented.
		// This does not establish a baseline or grant drain/absence authority.
		nextMetadata.clearPendingInventorySweep()
		if s.inventoryRecoveryRequired {
			for _, backendName := range excusedReporters {
				if _, inherited := s.inheritedFencedReporters[backendName]; inherited {
					abandonedReporters = append(abandonedReporters, backendName)
				}
			}
		}
	}
	answeredReporters := s.reobservedUnprojectedFencedReportersLocked(projection.AbsenceEvidence)
	nextMetadata.UnprojectedFencedReporters = nextUnprojectedFencedReporters(
		nextMetadata.UnprojectedFencedReporters, abandonedReporters, answeredReporters,
	)
	if err := s.updateRuntimeAuthority(func(tx *bolt.Tx) error {
		return batch.persist(tx, nextMetadata)
	}); err != nil {
		return mutationFailure("project placement inventory", err)
	}

	for _, write := range batch.writes {
		if write.encoded != nil {
			s.cache[write.lease] = write.placement
			delete(s.inventoryRevisions, write.lease)
		}
		if write.lifecycle != nil {
			s.cacheWrittenLifecycleLocked(write.lease, write.capability)
		}
	}
	s.revision = batch.revision
	s.pendingInventorySweepID = nextMetadata.PendingInventorySweepID
	s.inventoryDisputes = nextMetadata.InventoryDisputes
	s.attemptAbsenceWaits = nextMetadata.AttemptAbsenceWaits
	if s.pendingInventorySweepID == 0 {
		s.inventoryReporters = sweepReporterJournal{}
	}
	s.unprojectedFencedReporters = make(map[string]struct{}, len(nextMetadata.UnprojectedFencedReporters))
	for _, backendName := range nextMetadata.UnprojectedFencedReporters {
		s.unprojectedFencedReporters[backendName] = struct{}{}
	}
	if s.pendingInventorySweepID == 0 {
		s.inheritedFencedReporters = nil
	}
	s.publishUnprojectedFencedReporters()
	if len(abandonedReporters) != 0 {
		slog.Warn("interrupted-sweep recovery cleared without fenced reporters; "+
			"their unprojected positives stay unaccounted until each answers both inventories or is retired",
			"fenced_reporters", abandonedReporters)
	}
	for _, backendName := range answeredReporters {
		slog.Info("fenced reporter answered both inventories; its unprojected positives are accounted for",
			"backend", backendName)
	}
	if projection.complete {
		for backendName, id := range projection.backendStorageIdentities {
			s.backendStorageIDs[backendName] = id
		}
		s.baselineFingerprint = nextMetadata.BaselineFingerprint
		s.baselineTopologyID = nextMetadata.BaselineTopologyID
		s.inventoryTopologyID = nextMetadata.InventoryTopologyID
		s.emptyInventoryBackends = make(map[string]struct{}, len(nextMetadata.EmptyInventoryBackends))
		for _, backendName := range nextMetadata.EmptyInventoryBackends {
			s.emptyInventoryBackends[backendName] = struct{}{}
		}
	}
	// A full projection can account for the interrupted sweep while a
	// known attempt remains pending. Keep its journal across restarts.
	s.setInventoryRecoveryRequiredLocked(s.pendingInventorySweepID != 0 &&
		((s.inventoryRecoveryRequired && !recoveryCovered) || batch.requiresRecovery))
	s.clearInventoryPositiveBarriersLocked(
		fence.sweepID, recoveryCovered, unresolvedPositives,
	)
	s.currentInventoryProjection = s.committedProjectionLocked(fence.sweepID, projection, batch.retained, batch.scopedRetentions)
	for _, lease := range batch.exactAttempts {
		claim := s.attemptClaims[lease].claim
		if earlier := s.earlierProvisionLocked(claim); earlier != nil && earlier.nonce == claim.nonce {
			earlier.projection = s.currentInventoryProjection
		}
	}
	return nil
}

// Clear a post-retirement attempt wait only when the attempt has settled or
// its backend proved the lease absent across both endpoints with its pinned
// storage identity without leaving an unresolved positive. Caller holds s.mu.
func (s *Store) reconcileAttemptWaitsLocked(
	next *topologyMetadata, projection inventoryProjection, batch *inventoryBatch,
) {
	waits := next.AttemptAbsenceWaits
	if len(waits) == 0 {
		return
	}
	// Projection may settle an existing attempt. It cannot create a new
	// one. Filter the private metadata copy without indexing every write.
	for _, write := range batch.writes {
		if write.encoded == nil {
			continue
		}
		if wait, ok := waits[write.lease]; ok && !wait.matches(write.placement) {
			delete(waits, write.lease)
		}
	}
	for lease, wait := range waits {
		_, unresolved := batch.result.unresolvedPositives[lease]
		if !wait.matches(s.cache[lease]) || (!unresolved && projection.AbsenceEvidence.OwnerAbsent(
			s.inventoryEvidence, wait.Backend, s.backendStorageIDs[wait.Backend], lease,
		)) {
			delete(waits, lease)
		}
	}
	if len(waits) == 0 {
		next.AttemptAbsenceWaits = nil
	}
}
