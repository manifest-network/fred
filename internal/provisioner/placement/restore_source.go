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
	// a fresh complete projection proof.
	retention *inventoryProjectionMarker
}

func (source restoreSourceIdentity) sameSource(other restoreSourceIdentity) bool {
	return source.revision == other.revision &&
		source.backendName == other.backendName &&
		source.storageID == other.storageID &&
		source.generation == other.generation &&
		(source.retention == nil) == (other.retention == nil)
}

func (*restoreSourceReservation) isRestoreSourceReservationStage() {}
func (RestoreClaim) isRestoreSourceReservationStage()              {}

func (source *restoreSourceReservation) validFor(store *Store) bool {
	return source != nil && store != nil && source.issuer == store && source.revision.Valid() &&
		source.revision.issuer == store.recordIssuer && source.backendName != "" &&
		source.generation.principal.validOptional()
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
	return s.reserveRestoreSourceLocked(leaseUUID, owner)
}

// The caller holds s.mu from any additional selection checks through
// installation. Only this writer can issue a pending reservation.
func (s *Store) reserveRestoreSourceLocked(leaseUUID string, owner operation.LeasePairID) (*restoreSourceReservation, error) {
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

type restoreRouteKind uint8

const (
	routeUnavailable restoreRouteKind = iota
	routeAbsent
	routeAmbiguous
	routeLocal
	routePinnedRetention
)

// Classify the durable source once for both admission and recovery.
// Neither path may choose a different owner or ignore a disputed lease.
// The caller holds at least s.mu.RLock through the use of the decision.
func (s *Store) restoreRouteLocked(lease string) (restoreSourceIdentity, restoreRouteKind) {
	var none restoreSourceIdentity
	if s.inventoryDisputedLocked(lease) {
		return none, routeUnavailable
	}
	record := s.cache[lease]
	switch record.State() {
	case StateAbsent:
		return none, routeAbsent
	case StateConfirmed:
		current := s.sourceIdentityLocked(lease, record)
		if record.Attempt != "" || !current.revision.Valid() {
			return none, routeUnavailable
		}
		if current.generation.localRoute(record, s.providerUUID, current.storageID) {
			return current, routeLocal
		}
		if current.generation.pinnedRetention(record, s.providerUUID, current.storageID) {
			return current, routePinnedRetention
		}
		return none, routeUnavailable
	default:
		return none, routeAmbiguous
	}
}

// A new use of retained bytes also requires a fresh committed projection.
// Bind its exact marker to the reservation and to the first physical call.
func (s *Store) restoreSourceLocked(lease string) (restoreSourceIdentity, error) {
	current, route := s.restoreRouteLocked(lease)
	switch route {
	case routeAbsent:
		return restoreSourceIdentity{}, fmt.Errorf("%w: lease %q", ErrRestoreSourceNotFound, lease)
	case routeLocal:
		return current, nil
	case routePinnedRetention:
		proof := s.currentInventoryProjection
		if proof != nil && proof.epoch == s.authorityEpoch && proof.retained[lease] == current {
			current.retention = proof
			return current, nil
		}
	}
	return restoreSourceIdentity{}, fmt.Errorf("%w: lease %q", ErrRestoreSourceUnavailable, lease)
}

func (s *Store) sourceIdentityLocked(lease string, record Placement) restoreSourceIdentity {
	return restoreSourceIdentity{
		revision: s.newRecordRevision(lease, record.revision), backendName: record.Backend,
		storageID: s.backendStorageIDs[record.Backend], generation: s.lifecycleCache[lease],
	}
}

// Compare every durable identity available at the transition and at use.
// An older owner may have only the original request, or a tokenless
// backend binding. Never manufacture a principal or a callback generation.
func (c lifecycleCapability) matchesRetentionIdentity(record Placement, provider string) bool {
	if record.unusable || record.Backend == "" || c.retired || c.rawCorrupt ||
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

func (c lifecycleCapability) pinnedRetention(record Placement, provider string, storageID backendidentity.ID) bool {
	return record.Attempt == "" && c.backend != "" && c.quarantined && c.hasRestorePin() && c.localStorage == storageID &&
		c.matchesRetentionIdentity(record, provider)
}

// A terminal lease can retain data after its callback generation was
// quarantined. Only the sole, storage-pinned retention reporter may serve
// those bytes. Bind the post-commit owner here, while the projection still
// holds s.mu. Do not revive the generation or keep the fleet snapshot alive.
func (s *Store) committedProjectionLocked(
	sweepID uint64,
	projection inventoryProjection,
	retained map[string]string,
	scopedRetentions []string,
) *inventoryProjectionMarker {
	marker := &inventoryProjectionMarker{epoch: s.authorityEpoch, sweepID: sweepID}
	if !projection.complete || s.inventoryRecoveryRequired {
		return marker
	}
	for lease, owner := range retained {
		record := s.cache[lease]
		current := s.sourceIdentityLocked(lease, record)
		if record.State() != StateConfirmed || record.Backend != owner ||
			!current.generation.pinnedRetention(record, s.providerUUID, current.storageID) {
			continue
		}
		if marker.retained == nil {
			marker.retained = make(map[string]restoreSourceIdentity)
		}
		marker.retained[lease] = current
	}
	for _, lease := range scopedRetentions {
		var res *restoreSourceReservation
		switch active := s.restoreClaims[lease].(type) {
		case *restoreSourceReservation:
			res = active
		case RestoreClaim:
			res = active.reservation
		}
		if res == nil {
			continue
		}
		record := s.cache[lease]
		current := s.sourceIdentityLocked(lease, record)
		if record.State() != StateConfirmed || record.Attempt != "" ||
			!current.revision.Valid() || !current.storageID.Valid() {
			continue
		}
		if marker.deferredRetentions == nil {
			marker.deferredRetentions = make(map[string]deferredSourceRetention)
		}
		marker.deferredRetentions[lease] = deferredSourceRetention{reservation: res, source: current}
	}
	return marker
}

// A clean discovery without a generation grants storage-local affinity.
// Empty or damaged lifecycle rows by themselves confer no rights.
func (c lifecycleCapability) localRoute(record Placement, provider string, storageID backendidentity.ID) bool {
	if c.backend != "" {
		return c.routesRestore(record) && (!c.principal.valid() || c.principal.providerUUID == provider)
	}
	return c.hasRestorePin() && c.localStorage == storageID && c.quarantined &&
		!c.rawCorrupt && !c.needsPersistence && !c.id.Valid() && !c.retired && !c.principal.valid() &&
		c.attemptBackend == "" && !record.attemptOperationID.Valid()
}

func (c lifecycleCapability) routesRestore(p Placement) bool {
	return c.usable() && c.principal.validOptional() && lifecycleBindingProblem(p, c) == ""
}

// releaseRestoreSource consumes only the still-pending authorization stage.
// Once target admission transfers ownership to RestoreClaim, synchronous
// settlement alone releases it; an old deferred release cannot revoke that
// dispatch or a later authorization of the same source.
// It reports whether this call consumed that exact reservation.
func (s *Store) releaseRestoreSource(source *restoreSourceReservation) bool {
	if !source.validFor(s) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.restoreClaims[source.revision.leaseUUID] == source {
		delete(s.restoreClaims, source.revision.leaseUUID)
		return true
	}
	return false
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
	if !reserved.sameSource(current) {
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
	if !principal.valid() || (c.localTenant != "" && c.localTenant != principal.tenant) ||
		(c.principal != (runtimePrincipal{}) && c.principal != principal) {
		return false
	}
	if !record.attemptOperationID.Valid() {
		return true
	}
	request := record.attemptRequestSnapshot
	return request.Valid() && request.Tenant() == principal.tenant && request.ProviderUUID() == principal.providerUUID
}

func (source restoreSourceIdentity) allows(record Placement, request BackendRequestSnapshot, provider string) bool {
	return source.revision.Valid() && request.Valid() && request.ProviderUUID() == provider && source.generation.matchesRestorePrincipal(record, runtimePrincipal{
		tenant: request.Tenant(), providerUUID: request.ProviderUUID(),
	})
}

// Caller holds s.mu. An already-reserved live source may finish its
// in-flight dispatch when its only unresolved barrier is a projected,
// complete sole retention read on that exact backend and storage identity.
// The barrier stays armed until an unclaimed sweep commits the withdrawal.
func (s *Store) reservedSourceRetentionOnlyLocked(
	reservation *restoreSourceReservation,
	source restoreSourceIdentity,
) bool {
	lease := source.revision.leaseUUID
	proof := s.currentInventoryProjection
	if reservation == nil || !source.revision.Valid() || s.inventoryRecoveryRequired || proof == nil ||
		proof.epoch != s.authorityEpoch || proof.sweepID != s.pendingInventorySweepID ||
		proof.deferredRetentions[lease] != (deferredSourceRetention{reservation: reservation, source: source}) ||
		s.inventoryDisputedLocked(lease) || s.leaseAwaitsAttemptAbsenceLocked(lease) {
		return false
	}
	boundaries := s.unprojectedPositives[lease]
	reporters := boundaries[s.pendingInventorySweepID]
	if len(boundaries) != 1 || len(reporters) != 1 {
		return false
	}
	_, exact := reporters[inventoryPositiveObservation{
		backendName: source.backendName, class: inventoryPositiveRetention,
	}]
	return exact
}

// A journal entry is not permission to send. In particular, a source
// can retire or lose its retention proof without changing its revision.
func (s *Store) checkRestoreDispatchLocked(claim RestoreClaim) error {
	target := claim.target
	lease := target.restoreSourceLeaseUUID
	if !claim.Valid() || target.issuer != s || s.restoreClaims[lease] != claim {
		return ErrInvalidRestoreClaim
	}
	if _, current := s.matchAttemptTokenLocked(target); !current || s.attemptClaimedLocked(target.leaseUUID) {
		return ErrInvalidAttemptToken
	}
	if err := s.unprojectedPositiveErrorLocked(lease); err != nil &&
		!s.reservedSourceRetentionOnlyLocked(claim.reservation, claim.source) {
		return err
	}
	current, err := s.restoreSourceLocked(lease)
	if err != nil {
		return err
	}
	if !current.sameSource(claim.source) || !current.allows(s.cache[lease], target.requestSnapshot, s.providerUUID) {
		return ErrRestoreSourceUnavailable
	}
	return nil
}

// Only the exact durable target attempt may retry after it consumed a
// source. Check both the live and the absent case again after the RPC.
func (s *Store) restoreRetrySourceLocked(claim AttemptClaim) (restoreSourceIdentity, error) {
	var none restoreSourceIdentity
	if !claim.Valid() || claim.issuer != s || claim.kind != attemptClaimUnresolved ||
		claim.operationKind != operation.KindRestore || !s.matchAttemptClaimLocked(claim) || s.attemptClaims[claim.leaseUUID].restoreSent {
		return none, ErrInvalidAttemptToken
	}
	lease := claim.restoreSourceLeaseUUID
	if s.restoreSourceClaimedLocked(lease) || s.attemptClaimedLocked(lease) {
		return none, ErrRestoreSourceUnavailable
	}
	if err := s.unprojectedPositiveErrorLocked(lease); err != nil {
		return none, err
	}
	current, route := s.restoreRouteLocked(lease)
	switch route {
	case routeAbsent:
		return s.absentRestoreRetrySourceLocked(lease, claim)
	case routeAmbiguous:
		return none, errors.New("restore source placement is ambiguous")
	case routeLocal, routePinnedRetention:
		// This target may already have consumed the retained bytes. Its
		// exact retry needs the durable pin, without a new positive read.
		if current.backendName == claim.backendName && current.allows(s.cache[lease], claim.requestSnapshot, s.providerUUID) {
			return current, nil
		}
	}
	return none, errors.New("restore source placement no longer matches attempted backend")
}

// Detached lifecycle rows intentionally outlive placement deletion. Even after
// the source placement is pruned, a same-ID retry must respect detached
// contradiction withdrawals, corruption, cross-backend owners, and principal
// mismatches, and bind the detached evidence to admitRestoreCall's recheck.
func (s *Store) absentRestoreRetrySourceLocked(lease string, claim AttemptClaim) (restoreSourceIdentity, error) {
	var none restoreSourceIdentity
	request := claim.requestSnapshot
	if !request.Valid() || request.ProviderUUID() != s.providerUUID {
		return none, errors.New("restore source placement no longer matches attempted backend")
	}
	identity := s.sourceIdentityLocked(lease, Placement{Backend: claim.backendName})
	c, present := s.lifecycleCache[lease]
	if !present {
		return identity, nil
	}
	if c.rawCorrupt || c.needsPersistence || c.attemptBackend != "" ||
		(c.backend != "" && c.backend != claim.backendName) ||
		!c.principal.validOptional() || (c.principal.valid() && c.principal.providerUUID != s.providerUUID) {
		return none, errors.New("restore source placement no longer matches attempted backend")
	}
	usableOwner := c.usable() && c.backend == claim.backendName
	pinnedLocal := !c.retired && c.hasRestorePin() && c.localStorage == identity.storageID
	if (!usableOwner && !pinnedLocal) ||
		!c.matchesRestorePrincipal(Placement{}, runtimePrincipal{tenant: request.Tenant(), providerUUID: request.ProviderUUID()}) {
		return none, errors.New("restore source placement no longer matches attempted backend")
	}
	return identity, nil
}
