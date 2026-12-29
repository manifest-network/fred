package operation

// LeasePair holds the two ordinary lifecycle claims together. Neither
// claim can be released individually or used to start a provision.
// This exclusion is process-local. Placement still needs its own
// durable reservation and inventory barrier.
type LeasePair struct {
	source, target LeaseClaim
}

// LeasePairID binds a pending source to the exact pair that reserved it.
// It carries no authority to start a restore or release either lease.
type LeasePairID struct{ issuingPair LeasePair }

func (pair LeasePair) ID() LeasePairID { return LeasePairID{issuingPair: pair} }

// LeasePairOutcome identifies the first refusal in UUID order.
type LeasePairOutcome uint8

const (
	LeasePairInvalid LeasePairOutcome = iota
	LeasePairSourceBusy
	LeasePairTargetBusy
	LeasePairAcquired
)

// TryClaimLeasePairNow acquires both leases under the same registry
// lock. A failed attempt invalidates neither inventory snapshot.
func (authority SettlementAuthority) TryClaimLeasePairNow(source, target string) (LeasePair, LeasePairOutcome) {
	if !authority.valid() || source == "" || target == "" || source == target {
		return LeasePair{}, LeasePairInvalid
	}
	r := authority.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.draining {
		return LeasePair{}, LeasePairInvalid
	}
	first, second := source, target
	firstBusy, secondBusy := LeasePairSourceBusy, LeasePairTargetBusy
	if target < source {
		first, second = target, source
		firstBusy, secondBusy = secondBusy, firstBusy
	}
	if r.leaseBusyLocked(first) {
		return LeasePair{}, firstBusy
	}
	if r.leaseBusyLocked(second) {
		return LeasePair{}, secondBusy
	}
	// Keep semantic roles independent of the ordering used for conflicts.
	pair := LeasePair{source: r.installLeaseClaimLocked(source), target: r.installLeaseClaimLocked(target)}
	r.markMutationLocked(source)
	r.markMutationLocked(target)
	return pair, LeasePairAcquired
}

func (r *Registry) holdsPairLocked(p LeasePair) bool {
	return p.source.Valid() && p.target.Valid() && p.source.leaseUUID != p.target.leaseUUID &&
		p.source.registry == r.identity && p.target.registry == r.identity &&
		r.leaseClaims[p.source.leaseUUID] == p.source && r.leaseClaims[p.target.leaseUUID] == p.target
}

// ReleaseLeasePair consumes only the same two current claims. A stale
// release must never release one half of a later operation.
func (authority SettlementAuthority) ReleaseLeasePair(pair LeasePair) bool {
	if !authority.valid() {
		return false
	}
	r := authority.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.holdsPairLocked(pair) {
		return false
	}
	r.dropLeaseClaimLocked(pair.target)
	r.dropLeaseClaimLocked(pair.source)
	r.closeDrainSignalIfIdleLocked()
	return true
}

// RestoreAdmission owns the unbound operation while placement checks the
// source and records the target. Its holder can join or refuse, never call.
type RestoreAdmission struct {
	initiation Initiation
}

func (admission RestoreAdmission) ID() OperationID { return admission.initiation.ID() }

// OwnsSourceReservation compares issuance even after pair loss. This only
// identifies whose reservation to release. Dispatch also requires both leases.
func (admission RestoreAdmission) OwnsSourceReservation(owner LeasePairID) bool {
	pair := admission.initiation.restore
	return pair != nil && pair.ID() == owner
}

// moveRestoreLocked exchanges one preparing ticket for its successor.
// The pointer to the immutable pair identifies the issuance, independently
// of the two lease nonces. Copies of the previous ticket lose all rights
// to join or cancel. The operation, claims and inventory are unchanged.
func (r *Registry) moveRestoreLocked(tracked trackedOperation) Initiation {
	pair := *tracked.initiation.restore
	next := newInitiation(tracked.token, &pair)
	tracked.initiation = next
	r.operations.Put(tracked.token.leaseUUID, tracked)
	return next
}

// TakeRestoreAdmission consumes the original ticket before placement
// touches either record. Ownership of cleanup survives losing the pair.
// HoldsRestorePair must still succeed before admission and again at join.
func (authority SettlementAuthority) TakeRestoreAdmission(i Initiation) (RestoreAdmission, bool) {
	next, ok := authority.takeRestorePreparation(i)
	return RestoreAdmission{initiation: next}, ok
}

func (authority SettlementAuthority) takeRestorePreparation(i Initiation) (Initiation, bool) {
	if !authority.valid() || !i.Valid() || i.restore == nil || i.token.registry != authority.registry.identity {
		return Initiation{}, false
	}
	r := authority.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	tracked, ok := r.exactPreparationLocked(i)
	if !ok || tracked.record.Kind != KindRestore || tracked.record.Backend != "" {
		return Initiation{}, false
	}
	return r.moveRestoreLocked(tracked), true
}

// RefuseRestoreAdmission consumes the same ticket as JoinRestoreAdmission.
// The exclusive successor never leaves this method. Keep the target visible
// to drain and reconciliation until placement returns, without holding the
// registry lock during rollback. Report any rollback error to the caller.
func (authority SettlementAuthority) RefuseRestoreAdmission(
	admission RestoreAdmission, rollback func() error,
) (bool, error) {
	if rollback == nil {
		return false, nil
	}
	owned, ok := authority.takeRestorePreparation(admission.initiation)
	if !ok {
		return false, nil
	}
	err := rollback()
	return authority.registry.abortInitiation(owned) == InitiationAborted, err
}

func (admission RestoreAdmission) matches(a SettlementAuthority, source, target string) bool {
	i := admission.initiation
	return a.valid() && i.Valid() && i.token.registry == a.registry.identity &&
		i.restore != nil && i.restore.source.leaseUUID == source && i.token.leaseUUID == target
}

// HoldsRestorePair checks the exact pending admission and both leases.
func (authority SettlementAuthority) HoldsRestorePair(admission RestoreAdmission, source, target string) bool {
	if !admission.matches(authority, source, target) {
		return false
	}
	r := authority.registry
	r.mu.RLock()
	defer r.mu.RUnlock()
	tracked, ok := r.preparingLocked(admission.initiation)
	return ok && tracked.record.Backend == ""
}

// JoinRestoreAdmission consumes the placement ticket only after checking
// both ownership roles against the durable claim. A failed join leaves
// cleanup with the current admission holder.
func (authority SettlementAuthority) JoinRestoreAdmission(
	admission RestoreAdmission, source, target string,
) (DispatchOperation, bool) {
	if !admission.matches(authority, source, target) {
		return DispatchOperation{}, false
	}
	r := authority.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	tracked, ok := r.preparingLocked(admission.initiation)
	if !ok || tracked.record.Backend != "" {
		return DispatchOperation{}, false
	}
	metadata := newSettlementMetadata(tracked.record)
	if !metadata.Valid() {
		return DispatchOperation{}, false
	}
	return DispatchOperation{issuer: authority.marker, registry: r,
		initiation: r.moveRestoreLocked(tracked), metadata: metadata}, true
}

func (r *Registry) tryInitiateRestoreClaimed(pair LeasePair, spec operationSpec) InitiationResult {
	if !spec.valid() || spec.kind != KindRestore || spec.backend != "" || spec.leaseUUID != pair.target.leaseUUID {
		return InitiationResult{outcome: TrackInvalid}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.draining || !r.holdsPairLocked(pair) {
		return InitiationResult{outcome: TrackInvalid}
	}
	if _, exists := r.operations.Get(spec.leaseUUID); exists {
		return InitiationResult{outcome: TrackBusy}
	}
	return r.initiateLocked(spec, &pair)
}
