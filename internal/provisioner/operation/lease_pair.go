package operation

// LeasePair holds the two ordinary lifecycle claims together. Neither
// claim can be released individually or used to start a provision.
// This exclusion is process-local. Placement still needs its own
// durable reservation and inventory barrier.
type LeasePair struct {
	source, target LeaseClaim
}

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

// HoldsRestorePair checks that a preparing restore still belongs to
// this exact source and target before placement joins its own records.
func (authority SettlementAuthority) HoldsRestorePair(initiation Initiation, source, target string) bool {
	if !authority.valid() || !initiation.Valid() || initiation.token.registry != authority.registry.identity ||
		initiation.restore == nil || initiation.restore.source.leaseUUID != source || initiation.token.leaseUUID != target {
		return false
	}
	r := authority.registry
	r.mu.RLock()
	defer r.mu.RUnlock()
	tracked, ok := r.preparingLocked(initiation)
	return ok && tracked.record.Backend == ""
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
