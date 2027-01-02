package operation

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/operation/tally"
)

// Kind distinguishes a fresh provision from a restore.
type Kind uint8

const (
	KindInvalid Kind = iota
	KindProvision
	KindRestore
)

// ErrInvalidKind reports an unknown or missing durable operation kind.
var ErrInvalidKind = errors.New("invalid operation kind")

// Valid reports whether kind authorizes one of the supported asynchronous
// operation protocols. The zero value is deliberately invalid.
func (kind Kind) Valid() bool { return kind.valid() }

// String returns the stable durable and diagnostic representation of kind.
// Invalid values never collapse to a supported kind.
func (kind Kind) String() string {
	switch kind {
	case KindProvision:
		return "provision"
	case KindRestore:
		return "restore"
	case KindInvalid:
		return "invalid"
	default:
		return "unknown"
	}
}

// ParseKind parses the exact stable representation written to durable stores.
// Empty, alternate-case, and unknown values fail closed.
func ParseKind(value string) (Kind, error) {
	switch value {
	case KindProvision.String():
		return KindProvision, nil
	case KindRestore.String():
		return KindRestore, nil
	default:
		return KindInvalid, ErrInvalidKind
	}
}

func (kind Kind) valid() bool {
	switch kind {
	case KindProvision, KindRestore:
		return true
	case KindInvalid:
		return false
	default:
		return false
	}
}

// Record is an immutable snapshot of one tracked operation. Mutating the Items
// slice returned by Registry methods cannot mutate registry state.
type Record struct {
	LeaseUUID  string
	Tenant     string
	Items      []backend.LeaseItem
	Backend    string
	ID         OperationID
	StartedAt  time.Time
	Kind       Kind
	Phase      Phase
	Settlement SettlementKind
}

// Valid reports whether record represents a tracked operation.
func (record Record) Valid() bool {
	return record.LeaseUUID != "" && record.ID.Valid() && record.Kind.valid() && record.Phase.valid()
}

// RoutingSKU returns the first SKU for backend routing decisions.
func (record Record) RoutingSKU() string {
	if len(record.Items) == 0 {
		return ""
	}
	return record.Items[0].SKU
}

func (record Record) clone() Record {
	record.Items = slices.Clone(record.Items)
	return record
}

// TrackOutcome is the exhaustive result of attempting to track an operation.
// The zero value is conservative and never authorizes a backend side effect.
type TrackOutcome uint8

const (
	TrackInvalid TrackOutcome = iota
	TrackStarted
	TrackBusy
)

// RecoveryResult is the exhaustive result of installing an exact durable
// operation under a lease claim. It returns no general-purpose operation
// capability: recovery creates an active operation whose only valid next
// transitions are the existing typed settlement APIs.
type RecoveryResult uint8

const (
	RecoveryInvalid RecoveryResult = iota
	RecoveryInstalled
	RecoveryBusy
)

// Recovered reports whether the exact durable operation was installed.
func (result RecoveryResult) Recovered() bool { return result == RecoveryInstalled }

// String returns a stable diagnostic name for the recovery outcome.
func (result RecoveryResult) String() string {
	switch result {
	case RecoveryInvalid:
		return "invalid"
	case RecoveryInstalled:
		return "installed"
	case RecoveryBusy:
		return "busy"
	default:
		return "unknown"
	}
}

// Phase describes where a typed operation is relative to its synchronous
// backend call. The zero value is invalid and therefore authorizes no actor.
type Phase uint8

const (
	PhaseInvalid Phase = iota
	PhasePreparing
	PhaseCalling
	PhaseActive
)

func (phase Phase) valid() bool {
	switch phase {
	case PhasePreparing, PhaseCalling, PhaseActive:
		return true
	case PhaseInvalid:
		return false
	default:
		return false
	}
}

// InitiationResult contains the outcome of registering a phase-aware backend
// operation and, only on success, its opaque initiation capability.
type InitiationResult struct {
	initiation Initiation
	outcome    TrackOutcome
}

// Outcome returns why initiation did or did not start.
func (result InitiationResult) Outcome() TrackOutcome { return result.outcome }

// Started reports whether a preparing operation was registered.
func (result InitiationResult) Started() bool {
	return result.outcome == TrackStarted && result.initiation.Valid()
}

// Capability returns the initiation capability on success and an invalid
// capability for every other outcome.
func (result InitiationResult) Capability() Initiation {
	if !result.Started() {
		return Initiation{}
	}
	return result.initiation
}

// InitiationCompletion is the exhaustive result of completing an initiation.
// The zero value is an invalid/stale capability and is never success.
type InitiationCompletion uint8

const (
	InitiationInvalid InitiationCompletion = iota
	InitiationActivated
	InitiationAborted
	// InitiationSettling leaves settlement with a live callback claim or with
	// authenticated success awaiting acknowledgment retry.
	InitiationSettling
	InitiationFinished
)

// LeaseClaimOutcome is the exhaustive result of attempting to claim a lease.
// The invalid zero value is conservative and does not authorize work.
type LeaseClaimOutcome uint8

const (
	LeaseClaimInvalid LeaseClaimOutcome = iota
	LeaseClaimAcquired
	LeaseClaimBusy
	LeaseClaimSnapshotStale
)

// LeaseClaimResult contains a lease-claim outcome and its capability.
type LeaseClaimResult struct {
	claim   LeaseClaim
	outcome LeaseClaimOutcome
}

// Outcome returns the reason the lease was or was not claimed.
func (result LeaseClaimResult) Outcome() LeaseClaimOutcome {
	return result.outcome
}

// Acquired reports whether the exclusive lease claim was acquired.
func (result LeaseClaimResult) Acquired() bool {
	return result.outcome == LeaseClaimAcquired && result.claim.Valid()
}

// Claim returns the capability on success and an invalid claim otherwise.
func (result LeaseClaimResult) Claim() LeaseClaim {
	if !result.Acquired() {
		return LeaseClaim{}
	}
	return result.claim
}

// SettlementOutcome is the exhaustive result of attempting to claim terminal
// work for an operation. Its zero value is conservative.
type SettlementOutcome uint8

const (
	SettlementInvalid SettlementOutcome = iota
	SettlementClaimed
	SettlementNotFound
	SettlementOperationMismatch
	SettlementBusy
)

// SettlementResult contains an immutable operation snapshot and the exclusive
// capability needed to release or finish its settlement.
type SettlementResult struct {
	record  Record
	claim   SettlementClaim
	outcome SettlementOutcome
}

// Outcome returns the reason settlement was or was not claimed.
func (result SettlementResult) Outcome() SettlementOutcome {
	return result.outcome
}

// Claimed reports whether the settlement claim was acquired.
func (result SettlementResult) Claimed() bool {
	return result.outcome == SettlementClaimed && result.record.Valid() && result.claim.Valid()
}

// Record returns the claimed operation snapshot on success and an invalid
// record otherwise.
func (result SettlementResult) Record() Record {
	if !result.Claimed() {
		return Record{}
	}
	return result.record.clone()
}

// Claim returns the settlement capability on success and an invalid claim
// otherwise.
func (result SettlementResult) Claim() SettlementClaim {
	if !result.Claimed() {
		return SettlementClaim{}
	}
	return result.claim
}

type trackedOperation struct {
	record           Record
	token            operationToken
	initiation       Initiation
	claim            SettlementClaim
	terminalFinished bool
	// Set only under the exact live callback claim; releasing the claim must
	// not give timeout authority back to an operation that reported success.
	successAuthenticated bool
}

// Registry is the sole owner of process-local lifecycle-operation state and
// claims. All exported methods are safe for concurrent use.
type Registry struct {
	// operations holds the operation of each lease and counts them per
	// backend, the empty name for those not bound to one yet. Placement reads
	// that count for every provision it routes, so it must not cost a scan of
	// the operations: as many are in flight as leases are being provisioned.
	operations           tally.Map[string, string, trackedOperation]
	leaseClaims          map[string]LeaseClaim
	lastMutation         map[string]uint64
	countObserver        func(int)
	operationIDSource    func() (OperationID, error)
	identity             registryIdentity
	nextClaimNonce       uint64
	mutationRevision     uint64
	lastSnapshotRevision uint64
	drained              chan struct{}
	draining             bool
	settlementAuthority  *settlementAuthorityMarker
	mu                   sync.RWMutex
}

// NewRegistryWithCountObserver constructs an empty operation registry with an
// unforgeable, process-local capability identity. It synchronously calls
// observer, when one is given, after each operation-count mutation. The observer
// must not call back into the registry. This hook keeps metrics outside the
// coordination package while ensuring every typed lifecycle path reports the
// same count.
func NewRegistryWithCountObserver(observer func(int)) *Registry {
	return newRandomRegistryWithObserver(observer)
}

func newRandomRegistryWithObserver(observer func(int)) *Registry {
	registry := newRegistryBase(0, observer)
	registry.operationIDSource = randomOperationID
	return registry
}

func newRegistryBase(
	claimSeed uint64,
	observer func(int),
) *Registry {
	drained := make(chan struct{})
	close(drained)
	return &Registry{
		operations: tally.New[string](func(tracked trackedOperation) string {
			return tracked.record.Backend
		}),
		leaseClaims:    make(map[string]LeaseClaim),
		lastMutation:   make(map[string]uint64),
		countObserver:  observer,
		identity:       newRegistryIdentity(),
		nextClaimNonce: claimSeed,
		drained:        drained,
	}
}

// recoverClaimed installs one exact durable operation identity as active under
// an already-held lease claim. It is intentionally distinct from ordinary
// initiation:
// callers cannot allocate a replacement ID, recover without the same
// process-local exclusion used by ordinary lifecycle work, or install an
// operation without its exact backend and tenant metadata.
//
// This is the only production path that accepts an externally persisted
// OperationID. The ID has already crossed a strict durable decoder; this method
// nevertheless revalidates it so the invalid zero value can never authorize
// callback settlement.
func (registry *Registry) recoverClaimed(
	claim LeaseClaim,
	id OperationID,
	recovered RecoveredOperation,
) RecoveryResult {
	if !recovered.valid() || !id.Valid() || !claim.Valid() ||
		claim.leaseUUID != recovered.spec.leaseUUID {
		return RecoveryInvalid
	}
	spec := recovered.spec

	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.draining {
		return RecoveryInvalid
	}
	if claim.registry != registry.identity || registry.leaseClaims[spec.leaseUUID] != claim {
		return RecoveryInvalid
	}
	if _, exists := registry.operations.Get(spec.leaseUUID); exists {
		return RecoveryBusy
	}
	token := newOperationToken(registry.identity, spec.leaseUUID, id)
	if !token.valid() {
		return RecoveryInvalid
	}
	registry.installRecordLocked(spec, token, PhaseActive, Initiation{})
	return RecoveryInstalled
}

// tryInitiateClaimed registers a provision under the exact
// lease-action capability held by its application coordinator.
func (registry *Registry) tryInitiateClaimed(
	claim LeaseClaim,
	spec operationSpec,
) InitiationResult {
	if !spec.valid() || spec.kind != KindProvision || !claim.Valid() || claim.leaseUUID != spec.leaseUUID {
		return InitiationResult{outcome: TrackInvalid}
	}

	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.draining {
		return InitiationResult{outcome: TrackInvalid}
	}
	if claim.registry != registry.identity || registry.leaseClaims[spec.leaseUUID] != claim {
		return InitiationResult{outcome: TrackInvalid}
	}
	if _, exists := registry.operations.Get(spec.leaseUUID); exists {
		return InitiationResult{outcome: TrackBusy}
	}
	return registry.initiateLocked(spec, nil)
}

func (registry *Registry) initiateLocked(spec operationSpec, restore *LeasePair) InitiationResult {
	// installLocked needs the capability stored with the record, while the
	// capability itself contains the token allocated there. Install explicitly
	// so both values are born under the same registry lock.
	id := registry.allocateOperationIDLocked()
	if !id.Valid() {
		return InitiationResult{outcome: TrackInvalid}
	}
	token := newOperationToken(registry.identity, spec.leaseUUID, id)
	initiation := newInitiation(token, restore)
	registry.installRecordLocked(spec, token, PhasePreparing, initiation)
	return InitiationResult{initiation: initiation, outcome: TrackStarted}
}

func (registry *Registry) installRecordLocked(
	spec operationSpec,
	token operationToken,
	phase Phase,
	initiation Initiation,
) {
	registry.armDrainSignalLocked()
	record := Record{
		LeaseUUID:  spec.leaseUUID,
		Tenant:     spec.tenant,
		Items:      slices.Clone(spec.items),
		Backend:    spec.backend,
		ID:         token.operationID(),
		StartedAt:  time.Now(),
		Kind:       spec.kind,
		Phase:      phase,
		Settlement: SettlementUnclaimed,
	}
	registry.operations.Put(spec.leaseUUID, trackedOperation{
		record:     record,
		token:      token,
		initiation: initiation,
	})
	registry.markMutationLocked(spec.leaseUUID)
	registry.notifyCountLocked()
}

// exactPreparationLocked checks cleanup ownership even when a lease
// claim has been lost. Forward progress also requires preparingLocked.
func (registry *Registry) exactPreparationLocked(initiation Initiation) (trackedOperation, bool) {
	tracked, ok := registry.operations.Get(initiation.token.leaseUUID)
	if !ok || tracked.initiation != initiation || tracked.token != initiation.token ||
		tracked.record.Phase != PhasePreparing || tracked.claim.Valid() || tracked.terminalFinished {
		return trackedOperation{}, false
	}
	return tracked, true
}

// preparingLocked is the common gate for joining a dispatch, binding its
// backend and crossing the call boundary. A restore must still hold the
// same two claims at every step. Cleanup and completion of a started call
// have their own rules and remain possible after a release.
func (registry *Registry) preparingLocked(initiation Initiation) (trackedOperation, bool) {
	tracked, ok := registry.exactPreparationLocked(initiation)
	if !ok {
		return trackedOperation{}, false
	}
	pair := initiation.restore
	switch tracked.record.Kind {
	case KindProvision:
		return tracked, pair == nil
	case KindRestore:
		return tracked, pair != nil && pair.target.leaseUUID == initiation.token.leaseUUID && registry.holdsPairLocked(*pair)
	default:
		return trackedOperation{}, false
	}
}

// bindBackend binds the exact preparing initiation to the authoritative
// backend discovered after the operation was registered. Restore uses this to
// avoid trusting caller-supplied routing: the operation begins with no backend,
// placement.BeginAuthorizedRestore atomically selects the exact pre-authorized
// source revision, and only this initiation capability can bind that owner
// before the call starts.
//
// Binding is one-shot. Invalid, foreign, stale, already-bound, claimed, or
// non-preparing operations return false without mutation.
func (registry *Registry) bindBackend(initiation Initiation, backendName string) bool {
	if !initiation.Valid() || initiation.token.registry != registry.identity || backendName == "" {
		return false
	}

	registry.mu.Lock()
	defer registry.mu.Unlock()
	tracked, ok := registry.preparingLocked(initiation)
	if !ok || tracked.record.Backend != "" {
		return false
	}
	tracked.record.Backend = backendName
	registry.operations.Put(initiation.token.leaseUUID, tracked)
	return true
}

// beginCall advances the exact preparing operation to calling immediately
// before invoking the synchronous backend method.
func (registry *Registry) beginCall(initiation Initiation) bool {
	if !initiation.Valid() || initiation.token.registry != registry.identity {
		return false
	}

	registry.mu.Lock()
	defer registry.mu.Unlock()
	tracked, ok := registry.preparingLocked(initiation)
	if !ok || tracked.record.Backend == "" {
		return false
	}
	tracked.record.Phase = PhaseCalling
	registry.operations.Put(initiation.token.leaseUUID, tracked)
	return true
}

// activate completes an accepted synchronous backend return. If an inline
// callback is settling, it retains ownership; if it already finished, this
// call only retires the call barrier left behind for the initiator.
func (registry *Registry) activate(initiation Initiation) InitiationCompletion {
	return registry.completeInitiation(initiation, true)
}

// abortInitiation completes a local preflight failure or a synchronous backend
// result that was not accepted. A live callback claim, finished callback, or
// authenticated success awaiting acknowledgment wins over the cleanup path.
func (registry *Registry) abortInitiation(initiation Initiation) InitiationCompletion {
	return registry.completeInitiation(initiation, false)
}

func (registry *Registry) completeInitiation(
	initiation Initiation,
	accepted bool,
) InitiationCompletion {
	if !initiation.Valid() || initiation.token.registry != registry.identity {
		return InitiationInvalid
	}

	registry.mu.Lock()
	defer registry.mu.Unlock()
	tracked, exists := registry.operations.Get(initiation.token.leaseUUID)
	if !exists {
		// Phase-aware settlement is the only production path that can finish the
		// exact operation before its caller returns. Missing is therefore an
		// idempotent finished result for a still-valid registry capability.
		return InitiationFinished
	}
	if tracked.initiation != initiation || tracked.token != initiation.token {
		return InitiationInvalid
	}
	if accepted {
		if tracked.record.Phase != PhaseCalling {
			return InitiationInvalid
		}
	} else if tracked.record.Phase != PhasePreparing && tracked.record.Phase != PhaseCalling {
		return InitiationInvalid
	}

	if tracked.terminalFinished {
		registry.removeOperationLocked(initiation.token.leaseUUID)
		return InitiationFinished
	}
	if tracked.claim.Valid() || tracked.successAuthenticated {
		// The synchronous call has returned, so the call barrier may become
		// active. A live callback claim or its recorded success still owns
		// settlement, even after a retryable acknowledgment released the claim.
		// Retaining the exact record also prevents recovery from reinstalling
		// this operation without its evidence.
		tracked.record.Phase = PhaseActive
		tracked.initiation = Initiation{}
		registry.operations.Put(initiation.token.leaseUUID, tracked)
		return InitiationSettling
	}
	if accepted {
		tracked.record.Phase = PhaseActive
		tracked.initiation = Initiation{}
		registry.operations.Put(initiation.token.leaseUUID, tracked)
		return InitiationActivated
	}

	registry.removeOperationLocked(initiation.token.leaseUUID)
	return InitiationAborted
}

// callbackOwnsDispatch derives ownership for the exact dispatch capability.
// A finished inline callback leaves either a terminal marker or no record;
// a retryable successful callback leaves positive evidence on the live record.
func (registry *Registry) callbackOwnsDispatch(initiation Initiation) bool {
	if !initiation.Valid() || initiation.token.registry != registry.identity {
		return false
	}
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	tracked, exists := registry.operations.Get(initiation.token.leaseUUID)
	return !exists || (tracked.token == initiation.token &&
		(tracked.record.Settlement == SettlementTerminal || tracked.successAuthenticated))
}

// callbackSuccessAuthenticated reports whether an exact still-settling
// operation recorded an authenticated success callback. Once terminal
// settlement finished, the durable Store holds the authoritative outcome.
func (registry *Registry) callbackSuccessAuthenticated(initiation Initiation) bool {
	if !initiation.Valid() || initiation.token.registry != registry.identity {
		return false
	}
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	tracked, exists := registry.operations.Get(initiation.token.leaseUUID)
	return exists && tracked.token == initiation.token &&
		!tracked.terminalFinished && tracked.successAuthenticated
}

// captureReconciliationBoundary snapshots the mutation clock and active lease
// set under one Registry lock. Taking the two separately would allow an
// operation to cross the gap and leave inventory projection with two facts
// from different causal instants. Even a new registry with revision zero
// returns an explicitly valid snapshot.
func (registry *Registry) captureReconciliationBoundary() ReconciliationBoundary {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	registry.pruneMutationsLocked()
	inFlight := make(map[string]struct{}, registry.operations.Len()+len(registry.leaseClaims))
	for leaseUUID := range registry.operations.All() {
		inFlight[leaseUUID] = struct{}{}
	}
	// Observed reconciliation actions hold a lease claim before they can
	// dispatch. Capturing claims as in-flight makes the action/sweep race safe in
	// both orders when joined to the Store inventory epoch: a claim acquired
	// first is causally excluded by the newer sweep; when the newer sweep starts
	// first, its Store epoch invalidates the older projected action.
	for leaseUUID := range registry.leaseClaims {
		inFlight[leaseUUID] = struct{}{}
	}
	return newReconciliationBoundary(
		registry.identity, registry.mutationRevision, inFlight,
	)
}

func (registry *Registry) pruneMutationsLocked() {
	for leaseUUID, revision := range registry.lastMutation {
		if revision <= registry.lastSnapshotRevision {
			delete(registry.lastMutation, leaseUUID)
		}
	}
	registry.lastSnapshotRevision = registry.mutationRevision
}

// tryClaimLease acquires an exclusive lease-action claim only when the lease
// has not mutated after snapshot.
func (registry *Registry) tryClaimLease(leaseUUID string, snapshot TrackerSnapshot) LeaseClaimResult {
	if leaseUUID == "" || !snapshot.Valid() || snapshot.registry != registry.identity {
		return LeaseClaimResult{outcome: LeaseClaimInvalid}
	}

	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.draining {
		return LeaseClaimResult{outcome: LeaseClaimInvalid}
	}
	// Snapshot tombstones older than the prior boundary may already have been
	// compacted. Consequently, a boundary remains consumable only while it is
	// the registry's latest causal boundary. A second Snapshot at the same
	// revision is equivalent; any later revision makes the old capability stale
	// globally before lease-local evidence is consulted.
	if snapshot.revision != registry.lastSnapshotRevision {
		return LeaseClaimResult{outcome: LeaseClaimSnapshotStale}
	}
	return registry.tryClaimLeaseLocked(leaseUUID, snapshot.revision, false)
}

// tryClaimLeaseNow is the event-path variant. Acquiring the claim itself marks
// a mutation so an older reconciliation snapshot remains fenced even if the
// claim is acquired and released between its inventory and action phases.
func (registry *Registry) tryClaimLeaseNow(leaseUUID string) LeaseClaimResult {
	if leaseUUID == "" {
		return LeaseClaimResult{outcome: LeaseClaimInvalid}
	}

	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.draining {
		return LeaseClaimResult{outcome: LeaseClaimInvalid}
	}
	return registry.tryClaimLeaseLocked(leaseUUID, 0, true)
}

// tryClaimCallbackRecoveryLease acquires the same exclusive lease-action
// capability as tryClaimLeaseNow, but remains available after beginDrain.
// Only authenticated durable callback recovery should depend on this method:
// shutdown closes every ordinary operation entry point while allowing backend
// outbox deliveries to finish authority already persisted before the drain.
func (registry *Registry) tryClaimCallbackRecoveryLease(leaseUUID string) LeaseClaimResult {
	if leaseUUID == "" {
		return LeaseClaimResult{outcome: LeaseClaimInvalid}
	}

	registry.mu.Lock()
	defer registry.mu.Unlock()
	return registry.tryClaimLeaseLocked(leaseUUID, 0, true)
}

func (registry *Registry) tryClaimLeaseLocked(
	leaseUUID string,
	maxRevision uint64,
	markAcquisition bool,
) LeaseClaimResult {
	if !markAcquisition && registry.lastMutation[leaseUUID] > maxRevision {
		return LeaseClaimResult{outcome: LeaseClaimSnapshotStale}
	}
	if registry.leaseBusyLocked(leaseUUID) {
		return LeaseClaimResult{outcome: LeaseClaimBusy}
	}
	claim := registry.installLeaseClaimLocked(leaseUUID)
	if markAcquisition {
		registry.markMutationLocked(leaseUUID)
	}
	return LeaseClaimResult{claim: claim, outcome: LeaseClaimAcquired}
}

func (registry *Registry) leaseBusyLocked(leaseUUID string) bool {
	_, active := registry.operations.Get(leaseUUID)
	_, claimed := registry.leaseClaims[leaseUUID]
	return active || claimed
}

func (registry *Registry) installLeaseClaimLocked(leaseUUID string) LeaseClaim {
	claim := newLeaseClaim(registry.identity, leaseUUID, registry.allocateClaimNonceLocked())
	registry.armDrainSignalLocked()
	registry.leaseClaims[leaseUUID] = claim
	return claim
}

func (registry *Registry) dropLeaseClaimLocked(claim LeaseClaim) {
	delete(registry.leaseClaims, claim.leaseUUID)
	registry.markMutationLocked(claim.leaseUUID)
}

// releaseLease releases only the exact lease claim supplied by its owner.
func (registry *Registry) releaseLease(claim LeaseClaim) bool {
	if !claim.Valid() || claim.registry != registry.identity {
		return false
	}

	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.leaseClaims[claim.leaseUUID] != claim {
		return false
	}
	registry.dropLeaseClaimLocked(claim)
	registry.closeDrainSignalIfIdleLocked()
	return true
}

// beginDrain irreversibly closes ordinary operation and lease-action
// admission. Existing operations and claims remain valid and may settle;
// authenticated durable callback recovery uses its dedicated claim method.
// Calling beginDrain more than once is harmless.
func (registry *Registry) beginDrain() {
	registry.mu.Lock()
	registry.draining = true
	registry.mu.Unlock()
}

type settlementActor uint8

const (
	settlementActorInvalid settlementActor = iota
	settlementCallback
	settlementTimeout
	settlementDeprovision
)

func (actor settlementActor) valid() bool {
	return actor == settlementCallback || actor == settlementTimeout || actor == settlementDeprovision
}

func (registry *Registry) tryClaimSettlement(
	leaseUUID string,
	id OperationID,
	kind SettlementKind,
	actor settlementActor,
) SettlementResult {
	if leaseUUID == "" || !id.Valid() || !kind.validClaimKind() || actor == settlementActorInvalid {
		return SettlementResult{outcome: SettlementInvalid}
	}

	registry.mu.Lock()
	defer registry.mu.Unlock()
	tracked, exists := registry.operations.Get(leaseUUID)
	if !exists {
		return SettlementResult{outcome: SettlementNotFound}
	}
	if tracked.record.ID != id {
		return SettlementResult{outcome: SettlementOperationMismatch}
	}
	if tracked.terminalFinished {
		if actor == settlementCallback {
			return SettlementResult{outcome: SettlementNotFound}
		}
		return SettlementResult{outcome: SettlementBusy}
	}
	switch actor {
	case settlementCallback:
		if tracked.record.Phase == PhasePreparing {
			return SettlementResult{outcome: SettlementBusy}
		}
	case settlementTimeout, settlementDeprovision:
		if tracked.record.Phase != PhaseActive {
			return SettlementResult{outcome: SettlementBusy}
		}
		// Check live evidence while claiming, not just while collecting timeout
		// candidates: a candidate may predate the successful callback.
		if actor == settlementTimeout && tracked.successAuthenticated {
			return SettlementResult{outcome: SettlementBusy}
		}
	default:
		return SettlementResult{outcome: SettlementInvalid}
	}
	if tracked.claim.Valid() {
		return SettlementResult{outcome: SettlementBusy}
	}

	claim := newSettlementClaim(tracked.token, registry.allocateClaimNonceLocked(), kind, actor)
	tracked.claim = claim
	tracked.record.Settlement = kind
	registry.operations.Put(leaseUUID, tracked)
	return SettlementResult{
		record:  tracked.record.clone(),
		claim:   claim,
		outcome: SettlementClaimed,
	}
}

// observeCallbackSuccess preserves positive evidence before acknowledgment can
// fail or panic. Only the current callback owner can record it; released,
// foreign and superseded claims cannot change this or a replacement operation.
func (registry *Registry) observeCallbackSuccess(claim SettlementClaim) bool {
	if !claim.Valid() || claim.actor != settlementCallback || claim.token.registry != registry.identity {
		return false
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	tracked, exists := registry.operations.Get(claim.token.leaseUUID)
	if !exists || tracked.claim != claim {
		return false
	}
	tracked.successAuthenticated = true
	registry.operations.Put(claim.token.leaseUUID, tracked)
	return true
}

// releaseSettlement releases only the exact settlement claim. A claim released
// and reacquired for the same operation has a new nonce, so a stale owner cannot
// release the replacement claim.
func (registry *Registry) releaseSettlement(claim SettlementClaim) bool {
	if !claim.Valid() || claim.token.registry != registry.identity {
		return false
	}

	registry.mu.Lock()
	defer registry.mu.Unlock()
	tracked, exists := registry.operations.Get(claim.token.leaseUUID)
	if !exists || tracked.claim != claim {
		return false
	}
	tracked.claim = SettlementClaim{}
	tracked.record.Settlement = SettlementUnclaimed
	registry.operations.Put(claim.token.leaseUUID, tracked)
	return true
}

// finishSettlement removes only the operation owned by the exact settlement
// claim.
func (registry *Registry) finishSettlement(claim SettlementClaim) bool {
	if !claim.Valid() || claim.token.registry != registry.identity {
		return false
	}

	registry.mu.Lock()
	defer registry.mu.Unlock()
	tracked, exists := registry.operations.Get(claim.token.leaseUUID)
	if !exists || tracked.claim != claim {
		return false
	}
	if tracked.record.Phase == PhaseCalling && claim.kind == SettlementTerminal {
		// An inline callback may finish while Provision/Restore is still on the
		// stack. Retain a claim-free terminal marker until Activate or
		// AbortInitiation observes the synchronous return; otherwise a racing close
		// could see no operation and deprovision before the call completes.
		tracked.claim = SettlementClaim{}
		tracked.terminalFinished = true
		tracked.record.Settlement = SettlementTerminal
		registry.operations.Put(claim.token.leaseUUID, tracked)
		registry.markMutationLocked(claim.token.leaseUUID)
		return true
	}
	registry.removeOperationLocked(claim.token.leaseUUID)
	return true
}

// lookup returns an immutable snapshot of the tracked operation.
func (registry *Registry) lookup(leaseUUID string) (Record, bool) {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	tracked, exists := registry.operations.Get(leaseUUID)
	if !exists {
		return Record{}, false
	}
	return tracked.record.clone(), true
}

// contains reports whether leaseUUID has a tracked operation.
func (registry *Registry) contains(leaseUUID string) bool {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	_, exists := registry.operations.Get(leaseUUID)
	return exists
}

// count returns the number of tracked operations.
func (registry *Registry) count() int {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return registry.operations.Len()
}

// waitForDrain waits until no operation or lease-action claim remains, ctx is
// canceled, or timeout elapses, and returns the exact remaining work count.
// Call RuntimeController.BeginDrain first when a stable terminal result is
// required; authenticated callback-recovery claims deliberately remain
// admissible while the callback HTTP endpoint is live and are included whenever
// they are already present.
func (registry *Registry) waitForDrain(ctx context.Context, timeout time.Duration) int {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		return registry.pendingWorkCount()
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		registry.mu.RLock()
		remaining := registry.pendingWorkCountLocked()
		drained := registry.drained
		registry.mu.RUnlock()
		if remaining == 0 {
			return 0
		}

		select {
		case <-ctx.Done():
			return registry.pendingWorkCount()
		case <-timer.C:
			return registry.pendingWorkCount()
		case <-drained:
			// Re-read under the lock: a new operation may have started after a
			// prior generation drained but before this waiter resumed.
		}
	}
}

// pendingWorkCount returns the number of operations plus exclusive lease
// actions that shutdown must allow to finish. It intentionally differs from
// RuntimeController.Count, whose public/metric contract remains operation-only.
func (registry *Registry) pendingWorkCount() int {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return registry.pendingWorkCountLocked()
}

// pendingLeaseUUIDs returns the detached union of operation and lease-claim
// identities for shutdown diagnostics.
func (registry *Registry) pendingLeaseUUIDs() []string {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	leases := make(map[string]struct{}, registry.operations.Len()+len(registry.leaseClaims))
	for leaseUUID := range registry.operations.All() {
		leases[leaseUUID] = struct{}{}
	}
	for leaseUUID := range registry.leaseClaims {
		leases[leaseUUID] = struct{}{}
	}
	return slices.Collect(maps.Keys(leases))
}

// countsByBackend returns a detached snapshot of operation counts per backend.
// Its cost is the number of backends, not of operations.
func (registry *Registry) countsByBackend() map[string]int {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return registry.operations.Counts()
}

// timedOut returns detached snapshots of operations older than timeout.
func (registry *Registry) timedOut(timeout time.Duration) []Record {
	now := time.Now()
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	var timedOut []Record
	for _, tracked := range registry.operations.All() {
		if tracked.record.Phase == PhaseActive && !tracked.successAuthenticated && now.Sub(tracked.record.StartedAt) > timeout {
			timedOut = append(timedOut, tracked.record.clone())
		}
	}
	return timedOut
}

func (registry *Registry) allocateOperationIDLocked() OperationID {
	if registry.operationIDSource == nil {
		return OperationID{}
	}
	// The production source delegates every allocation to crypto/rand-backed
	// uuid.NewRandom. UUIDv4 is intentionally probabilistic and needs no
	// process-lifetime issued-ID history. Any source error or invalid value fails
	// this operation immediately; a predictable fallback is never installed.
	candidate, err := registry.operationIDSource()
	if err != nil || !candidate.Valid() {
		return OperationID{}
	}
	return candidate
}

func (registry *Registry) allocateClaimNonceLocked() uint64 {
	registry.nextClaimNonce++
	if registry.nextClaimNonce == 0 {
		registry.nextClaimNonce++
	}
	return registry.nextClaimNonce
}

func (registry *Registry) markMutationLocked(leaseUUID string) {
	registry.mutationRevision++
	if registry.mutationRevision == 0 {
		registry.mutationRevision++
	}
	registry.lastMutation[leaseUUID] = registry.mutationRevision
}

func (registry *Registry) removeOperationLocked(leaseUUID string) {
	registry.operations.Delete(leaseUUID)
	registry.closeDrainSignalIfIdleLocked()
	registry.markMutationLocked(leaseUUID)
	registry.notifyCountLocked()
}

// Caller holds registry.mu.
func (registry *Registry) pendingWorkCountLocked() int {
	return registry.operations.Len() + len(registry.leaseClaims)
}

// Caller holds registry.mu. Call before inserting the first work item.
func (registry *Registry) armDrainSignalLocked() {
	if registry.pendingWorkCountLocked() == 0 {
		registry.drained = make(chan struct{})
	}
}

// Caller holds registry.mu. Call after removing one work item.
func (registry *Registry) closeDrainSignalIfIdleLocked() {
	if registry.pendingWorkCountLocked() == 0 {
		close(registry.drained)
	}
}

func (registry *Registry) notifyCountLocked() {
	if registry.countObserver != nil {
		registry.countObserver(registry.operations.Len())
	}
}
