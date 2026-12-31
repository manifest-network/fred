package placement

import (
	"errors"
	"fmt"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

// restoreSourceReservationStage closes the source-reservation lifetime over
// two stages. A source authorization cannot settle a target, and only durable
// target admission may replace it with a full RestoreClaim.
type restoreSourceReservationStage interface {
	isRestoreSourceReservationStage()
}

// restoreSourceReservation is issued while holding the Store mutex and kept
// live in the same reservation table consumed by all source mutation fences.
// Pointer identity distinguishes successive authorizations of the same exact
// record, including when the first request exits before creating a target.
type restoreSourceReservation struct {
	issuer *Store
	owner  operation.LeasePairID
	restoreSourceIdentity
}

// This comparable snapshot describes which source a reservation protects.
// Only the pointer installed in restoreClaims owns the reservation. Retirement
// can change the lifecycle without advancing the placement revision.
type restoreSourceIdentity struct {
	revision    RecordRevision
	backendName string
	storageID   backendidentity.ID
	generation  lifecycleCapability
	// Only a local restore of quarantined, retained bytes depends on
	// a specific projection. A fresh sweep invalidates its reservation.
	retention *inventoryProjectionMarker
}

func (*restoreSourceReservation) isRestoreSourceReservationStage() {}
func (RestoreClaim) isRestoreSourceReservationStage()              {}

func (source *restoreSourceReservation) validFor(store *Store) bool {
	return source != nil && store != nil && source.issuer == store && source.revision.Valid() &&
		source.revision.issuer == store.recordIssuer && source.backendName != "" &&
		source.generation.principal.validOptional()
}

// reserveRestoreSource atomically selects and fences current source ownership.
// This grants no dispatch authority: baseline, inventory barriers, exact
// reservation, namespace and target admission are rechecked at consumption.
func (s *Store) reserveRestoreSource(leaseUUID string) (*restoreSourceReservation, error) {
	return s.reserveRestoreSourceFor(leaseUUID, operation.LeasePairID{})
}

// reserveRestoreSourceFor records ownership at issuance. An independent
// inspection can reserve the same record later without inheriting this pair.
func (s *Store) reserveRestoreSourceFor(leaseUUID string, owner operation.LeasePairID) (*restoreSourceReservation, error) {
	if leaseUUID == "" {
		return nil, fmt.Errorf("%w: source lease UUID is required", ErrInvalidPlacement)
	}
	if err := s.reattestRuntimeAuthority(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.restoreSourceClaimedLocked(leaseUUID) {
		return nil, fmt.Errorf("%w: lease %q", ErrRestoreSourceClaimed, leaseUUID)
	}
	if s.attemptClaimedLocked(leaseUUID) {
		return nil, fmt.Errorf("%w: lease %q", ErrRestoreSourceUnavailable, leaseUUID)
	}
	if _, lost := s.cache[leaseUUID].LostBackend(); lost {
		return nil, fmt.Errorf("%w: restore source %q", ErrPlacementLost, leaseUUID)
	}
	current, err := s.restoreSourceLocked(leaseUUID)
	if err != nil {
		return nil, err
	}
	source := &restoreSourceReservation{issuer: s, owner: owner, restoreSourceIdentity: current}
	s.restoreClaims[leaseUUID] = source
	return source, nil
}

// restoreSourceLocked interprets placement and lifecycle together for first
// admission, transfer of a reservation and retry. Caller holds at least
// s.mu.RLock. A placement alone is a routing hint, never a source grant.
func (s *Store) restoreSourceLocked(leaseUUID string) (restoreSourceIdentity, error) {
	var none restoreSourceIdentity
	record, exists := s.cache[leaseUUID]
	if !exists || record.State() == StateAbsent {
		return none, fmt.Errorf("%w: lease %q", ErrRestoreSourceNotFound, leaseUUID)
	}
	current := s.sourceIdentityLocked(leaseUUID, record)
	if record.State() != StateConfirmed || record.Attempt != "" || !current.revision.Valid() || s.inventoryDisputedLocked(leaseUUID) {
		return none, fmt.Errorf("%w: lease %q", ErrRestoreSourceUnavailable, leaseUUID)
	}
	if !current.generation.routesRestore(record) {
		proof := s.currentInventoryProjection
		if proof == nil || proof.epoch != s.authorityEpoch || proof.retained[leaseUUID] != current {
			return none, fmt.Errorf("%w: lease %q", ErrRestoreSourceUnavailable, leaseUUID)
		}
		current.retention = proof
	}
	return current, nil
}

func (s *Store) sourceIdentityLocked(lease string, record Placement) restoreSourceIdentity {
	return restoreSourceIdentity{
		revision: s.newRecordRevision(lease, record.revision), backendName: record.Backend,
		storageID: s.backendStorageIDs[record.Backend], generation: s.lifecycleCache[lease],
	}
}

// A live generation can be quarantined because it became retention, or
// because an inventory contradicted its identity. Preserve the difference
// across restarts. Retention alone cannot repair a previous quarantine.
// Called under s.mu for an accepted positive with no outstanding attempt.
func (s *Store) projectRetentionLineageLocked(
	projection inventoryProjection, lease, owner string, projected lifecycleCapability,
) lifecycleCapability {
	snapshot := projection.AbsenceEvidence
	record := s.cache[lease]
	prior := s.lifecycleCache[lease]
	switch {
	case prior.backend == owner && s.ownerEvidenceLocked(snapshot, lease, prior) == ownerContradiction:
		// Even a partial sweep can contradict the stored principal. It
		// cannot mint a new one. Keep the known owner for teardown.
		projected = prior.withoutRestoreLineage()
	case prior.backend == "" || prior.backend != owner || record.Backend != owner:
		projected.retainedOn = backendidentity.ID{}
	case snapshot.RetentionReporter(s.inventoryEvidence, owner, lease) && prior.usable() &&
		(record.State() == StateConfirmed || record.CanResolveUntrustedPositive(owner)) &&
		prior.boundRetentionOwner(record, s.providerUUID):
		// A first complete sweep may be establishing the storage pin in
		// the very same transaction. The topology was validated already.
		projected.retainedOn = projection.backendStorageIdentities[owner]
	}
	return projected
}

// Compare every durable identity available at the transition and at use.
// An older owner may have only the original request, or a tokenless
// backend binding. Never manufacture a principal or a callback generation.
func (c lifecycleCapability) boundRetentionOwner(record Placement, provider string) bool {
	if record.unusable || record.Attempt != "" || record.Backend == "" || c.retired || c.rawCorrupt ||
		!c.principal.validOptional() || lifecycleBindingProblem(record, c) != "" {
		return false
	}
	if record.attemptOperationID.Valid() {
		request := record.attemptRequestSnapshot
		if !request.Valid() || request.ProviderUUID() != provider {
			return false
		}
	}
	return !c.principal.valid() || c.principal.providerUUID == provider
}

func (source restoreSourceIdentity) pinnedRetention(record Placement, provider string) bool {
	c := source.generation
	return c.quarantined && c.retainedOn.Valid() && c.retainedOn == source.storageID &&
		c.boundRetentionOwner(record, provider)
}

// A terminal lease can retain data after its callback generation was
// quarantined. Only the sole, storage-pinned retention reporter may serve
// those bytes. Bind the post-commit owner here, while the projection still
// holds s.mu. Do not revive the generation or keep the fleet snapshot alive.
func (s *Store) committedProjectionLocked(projection inventoryProjection, result projectionResult) *inventoryProjectionMarker {
	marker := &inventoryProjectionMarker{epoch: s.authorityEpoch}
	if !projection.complete || s.inventoryRecoveryRequired {
		return marker
	}
	evidence := projection.AbsenceEvidence
	coverage := s.pairedTopologyObservationLocked(evidence)
	for lease, owner := range projection.Placements {
		if _, fenced := result.Fenced[lease]; fenced || !evidence.RetentionReporter(s.inventoryEvidence, owner, lease) {
			continue
		}
		record := s.cache[lease]
		current := s.sourceIdentityLocked(lease, record)
		if record.State() != StateConfirmed || record.Backend != owner ||
			!current.pinnedRetention(record, s.providerUUID) ||
			!coverage.SingleReporter(lease).Matches(s.inventoryEvidence, lease, owner) {
			continue
		}
		if marker.retained == nil {
			marker.retained = make(map[string]restoreSourceIdentity)
		}
		marker.retained[lease] = current
	}
	return marker
}

// Inventory can establish local routing without a lifecycle (for example
// from retention alone). The empty sentinel carries no callback or remote
// read rights. Never treat an inconsistent recorded generation as empty.
func (c lifecycleCapability) routesRestore(p Placement) bool {
	if c == quarantinedLifecycle() && !p.attemptOperationID.Valid() {
		return true
	}
	return c.usable() && c.principal.validOptional() && lifecycleBindingProblem(p, c) == ""
}

// releaseRestoreSource consumes only the still-pending authorization stage.
// Once target admission transfers ownership to RestoreClaim, synchronous
// settlement alone releases it; an old deferred release cannot revoke that
// dispatch or a later authorization of the same source.
func (s *Store) releaseRestoreSource(source *restoreSourceReservation) {
	if !source.validFor(s) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.restoreClaims[source.revision.leaseUUID] == source {
		delete(s.restoreClaims, source.revision.leaseUUID)
	}
}

// reservedSourceLocked rechecks a live reservation against the exact
// placement, principal and storage identity it fenced. Both ordinary
// restore and cross-node inspection need this comparison. Caller holds s.mu.
func (s *Store) reservedSourceLocked(reserved *restoreSourceReservation) (Placement, error) {
	if !reserved.validFor(s) || s.restoreClaims[reserved.revision.leaseUUID] != reserved {
		return Placement{}, ErrInvalidRestoreClaim
	}
	sourceLeaseUUID := reserved.revision.leaseUUID
	current, err := s.restoreSourceLocked(sourceLeaseUUID)
	if err != nil {
		return Placement{}, err
	}
	if reserved.restoreSourceIdentity != current {
		return Placement{}, fmt.Errorf("%w: lease %q changed after authorization", ErrRestoreSourceUnavailable, sourceLeaseUUID)
	}
	if err := s.validateConfiguredBackendLocked(current.backendName); err != nil {
		return Placement{}, err
	}
	return s.cache[sourceLeaseUUID], nil
}

// A known owner must agree with both the original request (if preserved)
// and the runtime principal (if recorded). Legacy retention may carry
// neither. This comparison never grants a callback or an export.
func (c lifecycleCapability) matchesRestorePrincipal(record Placement, principal runtimePrincipal) bool {
	if !principal.valid() || (c.principal != (runtimePrincipal{}) && c.principal != principal) {
		return false
	}
	if !record.attemptOperationID.Valid() {
		return true
	}
	request := record.attemptRequestSnapshot
	return request.Valid() && request.Tenant() == principal.tenant && request.ProviderUUID() == principal.providerUUID
}

func (source restoreSourceIdentity) allows(record Placement, request BackendRequestSnapshot) bool {
	return source.revision.Valid() && request.Valid() && source.generation.matchesRestorePrincipal(record, runtimePrincipal{
		tenant: request.Tenant(), providerUUID: request.ProviderUUID(),
	})
}

// Only the exact durable target attempt may retry after it consumed a
// source. Check both the live and the absent case again after the RPC.
func (s *Store) restoreRetrySource(claim AttemptClaim) (restoreSourceIdentity, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var none restoreSourceIdentity
	if !claim.Valid() || claim.issuer != s || claim.kind != attemptClaimUnresolved ||
		claim.operationKind != operation.KindRestore || !s.matchAttemptClaimLocked(claim) {
		return none, ErrInvalidAttemptToken
	}
	lease := claim.restoreSourceLeaseUUID
	if err := s.unprojectedPositiveErrorLocked(lease); err != nil {
		return none, err
	}
	switch s.cache[lease].State() {
	case StateAbsent:
		return none, nil
	case StateConfirmed:
		record := s.cache[lease]
		current := s.sourceIdentityLocked(lease, record)
		// This exact target may already have consumed the retained bytes.
		// A retry still needs the durable storage pin, not a new positive
		// report of bytes which no longer exist. No new source is reserved.
		if record.Attempt != "" || current.backendName != claim.backendName ||
			(!current.generation.routesRestore(record) && !current.pinnedRetention(record, s.providerUUID)) ||
			!current.allows(record, claim.requestSnapshot) {
			return none, errors.New("restore source placement no longer matches attempted backend")
		}
		return current, nil
	default:
		return none, errors.New("restore source placement is ambiguous")
	}
}
