package placement

import (
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/manifest-network/fred/internal/backendidentity"
)

// Inventory has three ways to fall short of reaffirming an existing owner.
// Silence can preserve an existing route. A truncated read withholds it
// until exact evidence returns. An affirmative contradiction cannot be
// resolved by a later report from the same endpoint.
type ownerEvidence uint8

const (
	ownerRejected ownerEvidence = iota
	ownerUnbound
	ownerNeutral
	ownerMatching
	ownerContradiction
	ownerPending // exact request, quarantined lifecycle, no inventory promotion
	ownerEarlier // a previously unknown owner alongside a distinct, intact attempt
)

// A report is built once per lease from the sealed inventory under the Store
// lock. With multiple reporters only the current owner's evidence may
// narrow existing rights. It cannot select or promote any generation.
type inventoryReportKind uint8

const (
	noReport inventoryReportKind = iota
	rejectedReport
	multipleReporters
	overlapReport
	unpairedProvisionReport
	unpairedRetentionReport
	retentionReport
	provisionReport
)

type inventoryReport struct {
	kind          inventoryReportKind
	reporters     []string
	name          string
	generation    LifecycleObservation
	principal     runtimePrincipal
	retention     runtimePrincipal
	storageID     backendidentity.ID
	sole          bool
	untrusted     bool
	hasRetention  bool
	attemptReport *inventoryReport
}

// An assessedReport carries both the authority verdict and the one
// restriction attributable to the incumbent. The latter may survive a
// failed attempt even when the observation grants no new authority.
type assessedReport struct {
	inventoryReport
	identity         ownerEvidence
	incumbentTenant  string
	priorTenant      string
	foreignBackend   bool
	requireConflict  bool
	ambiguousUnknown bool
	survivor         survivorEvidence
}

// A peer may later be retired. Its presence cannot erase independent
// evidence against the incumbent or grant a new lifecycle.
type survivorEvidence uint8

const (
	survivorUnchanged survivorEvidence = iota
	survivorHeld
	survivorRetained
	survivorRefuted
)

func (report inventoryReport) overlaps() bool {
	return report.kind == overlapReport || (report.kind == unpairedProvisionReport && report.hasRetention)
}

// An inventoryOwner contains one pre-transaction view. Comparisons never
// consult another lease, the live Store or a newer collector epoch.
type inventoryOwner struct {
	lease, providerUUID   string
	record                Placement
	capability            lifecycleCapability
	exists, hasCapability bool
}

// storageIncumbent reports whether record/c identify a storage-only owner
// (c.backend == "" && c.localStorage.Valid()) on report's endpoint, whether
// attached (record.Backend == report.name) or detached (record.Backend == ""
// and report.namesOwner(c)).
func (owner inventoryOwner) storageIncumbent(report inventoryReport) bool {
	p, c := owner.record, owner.capability
	return c.backend == "" && c.localStorage.Valid() &&
		(p.Backend == report.name || (p.Backend == "" && report.namesOwner(c)))
}

func (owner inventoryOwner) assess(report inventoryReport, priorTenant string) assessedReport {
	if report.kind == noReport {
		return assessedReport{inventoryReport: report}
	}
	inheritedTenant := ""
	if owner.capability.localTenant == "" && !owner.capability.principal.valid() && priorTenant != "" {
		owner.capability.localTenant = priorTenant
		inheritedTenant = priorTenant
	}
	result := assessedReport{inventoryReport: report, priorTenant: inheritedTenant}
	p, c := owner.record, owner.capability
	if report.name != "" {
		switch {
		case p.Backend != "" || p.Attempt != "":
			result.foreignBackend = report.name != p.Backend && report.name != p.Attempt
		case c.backend != "":
			result.foreignBackend = c.backend != report.name
		case c.localStorage.Valid():
			result.foreignBackend = report.storageID.Valid() && c.localStorage != report.storageID
		case p.Conflict && len(p.ConflictBackends) > 0:
			result.foreignBackend = !slices.Contains(p.ConflictBackends, report.name)
		}
	}
	// Compare independent facts before choosing the strength of a denial.
	// Either half can contradict the provider. An unsettled generation
	// needs comparison with both the attempt and its incumbent below.
	foreignProvider := false
	for _, principal := range [...]runtimePrincipal{report.principal, report.retention} {
		if strings.TrimSpace(principal.providerUUID) != "" && principal.providerUUID != owner.providerUUID {
			foreignProvider = true
		}
	}
	provision := report.kind == provisionReport || report.kind == unpairedProvisionReport || report.kind == overlapReport
	detachedIncumbent := p.Backend == "" && p.Attempt != "" && report.name != p.Attempt && report.namesOwner(c)
	wrongGeneration := provision && p.Attempt == "" && c.backend != "" &&
		(c.backend != report.name || !lifecycleObservationConsistent(report.generation, true, c))
	wrongStorage := c.localStorage.Valid() && report.storageID.Valid() &&
		c.localStorage != report.storageID &&
		(p.Backend == report.name || c.backend == report.name)
	if detachedIncumbent {
		// A detached owner conflicts with an attempt on another backend,
		// yet its own report still validates, narrows, or refutes c.
		detachedOwner := owner
		detachedOwner.record = Placement{}
		detachedOwner.capability.attemptBackend = ""
		detachedOwner.capability.attemptID = lifecycleCapability{}.attemptID
		detachedIdentity := ownerContradiction
		if !foreignProvider && !wrongStorage && (!provision || c.backend == "" || lifecycleObservationConsistent(report.generation, owner.hasCapability, c)) {
			detachedIdentity, result.incumbentTenant = detachedOwner.compare(report)
		}
		result.identity = ownerContradiction
		result.requireConflict = (report.overlaps() || wrongStorage) && detachedIdentity == ownerContradiction
		detachedResult := result
		detachedResult.identity = detachedIdentity
		switch {
		case detachedIdentity == ownerContradiction:
			result.survivor = survivorRefuted
		case detachedIdentity == ownerRejected || report.kind == unpairedProvisionReport ||
			((report.kind == overlapReport || report.kind == unpairedRetentionReport) && !detachedResult.repeatsOwner(p)):
			result.survivor = survivorHeld
		case report.kind == retentionReport:
			result.survivor = survivorRetained
		}
	} else {
		if result.foreignBackend || foreignProvider || wrongGeneration || wrongStorage {
			result.identity = ownerContradiction
		} else {
			result.identity, result.incumbentTenant = owner.compare(report)
			if c.backend == "" && c.localStorage.Valid() && !report.storageID.Valid() &&
				(p.Backend == report.name || (p.Backend == "" && p.Attempt == report.name)) &&
				(p.Attempt == "" || report.kind == retentionReport || report.kind == unpairedRetentionReport) &&
				(result.identity == ownerNeutral || result.identity == ownerMatching) {
				result.identity = ownerRejected
				result.incumbentTenant = ""
			}
		}
		// An overlap at a competing backend says nothing about the incumbent's
		// own generation. Keep the ordinary peer dispute until that peer retires.
		peer := result.foreignBackend
		result.requireConflict = (report.overlaps() || wrongStorage) && result.identity == ownerContradiction && !peer
		if report.name != "" && !result.foreignBackend && (p.Backend == report.name || p.Attempt == report.name || report.namesOwner(c) || p.unownedHoldReporter() == report.name) {
			ambiguousUnknown := report.kind == provisionReport && p.Attempt != "" && p.Attempt == report.name &&
				report.generation.Kind == LifecycleObservationUnknown && result.identity == ownerNeutral &&
				result.incumbentTenant == "" && !c.principal.valid() && c.localTenant == "" &&
				(c.usable() || c.hasRestorePin()) &&
				(c.backend == report.name || (owner.storageIncumbent(report) && c.hasRestorePin()))
			result.ambiguousUnknown = ambiguousUnknown
			switch {
			case result.identity == ownerContradiction ||
				(result.identity == ownerEarlier && result.incumbentTenant == ""):
				result.survivor = survivorRefuted
			case result.identity == ownerRejected || result.identity == ownerEarlier || result.identity == ownerUnbound ||
				ambiguousUnknown || report.kind == unpairedProvisionReport ||
				((report.kind == overlapReport || report.kind == unpairedRetentionReport) && !result.repeatsOwner(p)):
				result.survivor = survivorHeld
			case report.kind == retentionReport:
				result.survivor = survivorRetained
			}
		}
	}
	if report.attemptReport != nil {
		attempt := owner.assess(*report.attemptReport, priorTenant)
		if attempt.requireConflict {
			result.requireConflict = true
		}
		switch attempt.survivor {
		case survivorRefuted:
			result.survivor = survivorRefuted
		case survivorHeld, survivorRetained:
			if result.survivor != survivorRefuted {
				result.survivor = survivorHeld
			}
		}
	}
	if len(report.reporters) > 1 {
		// Once compared, the incumbent's report is denial evidence only.
		result.kind = multipleReporters
	}
	return result
}

// A mixed or incomplete observation can repeat facts without establishing
// authority. Compare only the incumbent here. Competing reporters still
// require a dispute, even if this particular owner is unchanged.
func (report assessedReport) repeatsOwner(p Placement) bool {
	switch report.kind {
	case overlapReport:
		return report.reaffirmsOwner()
	case unpairedRetentionReport:
		return !report.untrusted && report.identity == ownerNeutral && p.representsRetentionFrom(report.name)
	default:
		return false
	}
}

// Attribute each half before deciding whether the pair can reaffirm
// ownership. A weak peer cannot erase an independently established
// restriction. A contradiction always overrides both halves.
func (owner inventoryOwner) compare(report inventoryReport) (ownerEvidence, string) {
	record, c, name := owner.record, owner.capability, report.name
	switch report.kind {
	case retentionReport, unpairedRetentionReport:
		return owner.compareRetention(report, report.principal)
	case provisionReport, unpairedProvisionReport, overlapReport:
	default:
		return ownerRejected, ""
	}
	identity := owner.compareProvision(report)
	if identity == ownerContradiction {
		return identity, ""
	}
	if !report.principal.validOptional() {
		identity = ownerRejected
	}
	var tenant string
	if report.principal.valid() {
		switch identity {
		case ownerEarlier, ownerNeutral, ownerMatching:
			// An explicit older generation identifies its owner even
			// when both tenants match. Without it, exclude the attempt.
			known := report.generation.Kind != LifecycleObservationUnknown && identity != ownerMatching
			if known || !record.mayNameAttempt(name, report.principal.tenant) {
				tenant = report.principal.tenant
			}
		}
	}
	if !report.overlaps() {
		return identity, tenant
	}
	other, retained := owner.compareRetention(report, report.retention)
	if other == ownerContradiction || incompatibleTenants(report.principal, report.retention) {
		return ownerContradiction, ""
	}
	if tenant == "" {
		tenant = retained
	}
	if other == ownerRejected || (report.kind == overlapReport &&
		(record.Attempt != "" || record.State() != StateConfirmed || !c.principal.valid() || !c.routesRestore(record))) {
		return ownerRejected, tenant
	}
	return identity, tenant
}

func (p Placement) mayNameAttempt(backend, tenant string) bool {
	return p.Attempt != "" && p.Attempt == backend &&
		(!p.attemptRequestSnapshot.Valid() || p.attemptRequestSnapshot.Tenant() == tenant)
}

// A tenant learned without a runtime principal is still binding for
// the incumbent. An independent new attempt has its own request.
func (c lifecycleCapability) acceptsTenant(tenant string) bool {
	return (c.localTenant == "" || c.localTenant == tenant) &&
		(!c.principal.valid() || c.principal.tenant == tenant)
}

// Both fields on old retention responses are independently optional.
// A named tenant restricts future requests even without a provider field.
func (owner inventoryOwner) compareRetention(report inventoryReport, observed runtimePrincipal) (ownerEvidence, string) {
	record, c, name := owner.record, owner.capability, report.name
	// Old retention endpoints can omit the provider entirely. An explicit
	// blank is a different provider. A truncated live pair is retryable.
	if observed.providerUUID != "" && strings.TrimSpace(observed.providerUUID) == "" {
		return ownerContradiction, ""
	}
	tenant := observed.tenant
	if tenant == "" {
		return ownerNeutral, ""
	}
	if strings.TrimSpace(tenant) == "" || !utf8.ValidString(tenant) {
		return ownerRejected, ""
	}
	if record.Attempt != "" {
		storageOwner := owner.storageIncumbent(report)
		if (c.hasRestorePin() || c.retired) && (record.Backend == name || c.backend == name || storageOwner) && !c.acceptsTenant(tenant) {
			return ownerContradiction, ""
		}
		if record.mayNameAttempt(name, tenant) {
			if !record.attemptRequestSnapshot.Valid() {
				return ownerRejected, ""
			}
			return ownerNeutral, ""
		}
		if (c.backend == name || storageOwner) && c.acceptsTenant(tenant) {
			return ownerNeutral, tenant
		}
		return ownerContradiction, ""
	}
	if !c.matchesRestorePrincipal(record, runtimePrincipal{tenant: tenant, providerUUID: owner.providerUUID}) {
		return ownerContradiction, ""
	}
	return ownerNeutral, tenant
}

func incompatibleTenants(a, b runtimePrincipal) bool {
	return strings.TrimSpace(a.tenant) != "" && strings.TrimSpace(b.tenant) != "" && a.tenant != b.tenant
}

// Missing legacy fields are distinct from an affirmative contradiction.
// Even the first report must agree with this Store's provider. Retention
// carries only identity evidence and can never supply a runtime principal.
func (owner inventoryOwner) comparePrincipal(observed runtimePrincipal) ownerEvidence {
	record, c := owner.record, owner.capability
	if observed == (runtimePrincipal{}) {
		return ownerNeutral
	}
	if observed.tenant != "" && !utf8.ValidString(observed.tenant) {
		return ownerRejected
	}
	if strings.TrimSpace(observed.tenant) != "" && (!c.acceptsTenant(observed.tenant) ||
		(record.attemptOperationID.Valid() && record.attemptRequestSnapshot.Tenant() != observed.tenant)) {
		return ownerContradiction
	}
	if !observed.valid() {
		return ownerRejected
	}
	if !c.matchesRestorePrincipal(record, observed) {
		return ownerContradiction
	}
	return ownerMatching
}

func (observation LifecycleObservation) validKind() bool {
	switch observation.Kind {
	case LifecycleObservationUnknown, LifecycleObservationLegacy, LifecycleObservationTyped:
		return true
	default:
		return false
	}
}

func (owner inventoryOwner) compareProvision(report inventoryReport) ownerEvidence {
	record, c := owner.record, owner.capability
	if record.Attempt != "" {
		return owner.compareAttemptOwner(report)
	}
	evidence := owner.comparePrincipal(report.principal)
	if evidence == ownerContradiction {
		return ownerContradiction
	}
	if !report.generation.validKind() {
		return ownerRejected
	}
	if evidence == ownerMatching && (c.backend == "" || report.generation.Kind == LifecycleObservationUnknown) {
		return ownerNeutral
	}
	return evidence
}

// A retained incumbent loses lifecycle authority without changing the
// identity of the request beside it. Only a usable marker can authorize
// promotion or attribution of a previously unknown incumbent.
type attemptMarker uint8

const (
	markerInvalid attemptMarker = iota
	markerQuarantined
	markerUsable
)

func (owner inventoryOwner) attemptMarker(name string) attemptMarker {
	record, c := owner.record, owner.capability
	if record.Attempt == "" || record.Attempt != name || !record.attemptRequestSnapshot.Valid() ||
		!owner.hasCapability || c.rawCorrupt || lifecycleBindingProblem(record, c) != "" {
		return markerInvalid
	}
	if c.usable() {
		return markerUsable
	}
	if c.quarantined && (c.backend == "" || c.backend == name) {
		return markerQuarantined
	}
	return markerInvalid
}

// Decide which generation the observation describes before interpreting its
// tenant. An omitted legacy principal can settle the exact pending generation
// but cannot release a prior hold.
func (owner inventoryOwner) compareAttemptOwner(report inventoryReport) ownerEvidence {
	name, generation, observed := report.name, report.generation, report.principal
	record, c := owner.record, owner.capability
	request := record.attemptRequestSnapshot
	marker := owner.attemptMarker(name)
	unknown := generation.Kind == LifecycleObservationUnknown
	storageOwner := owner.storageIncumbent(report)
	current := c.backend == name && lifecycleObservationConsistent(generation, true, c)
	if unknown && storageOwner && (!report.storageID.Valid() || c.localStorage == report.storageID) {
		current = true
	}
	attempt := marker != markerInvalid && (unknown || (generation.Kind == LifecycleObservationTyped && generation.ID == c.attemptID))
	if observed.tenant != "" && !utf8.ValidString(observed.tenant) {
		return ownerRejected
	}
	if strings.TrimSpace(observed.tenant) != "" {
		current = current && c.acceptsTenant(observed.tenant)
		if !current && request.Valid() && request.Tenant() != observed.tenant {
			return ownerContradiction
		}
		attempt = attempt && request.Tenant() == observed.tenant
	}
	if unknown && (c.backend == name || storageOwner) {
		if c.backend == "" && report.storageID.Valid() && c.localStorage != report.storageID {
			return ownerContradiction
		}
		if c.backend == "" && !report.storageID.Valid() {
			return ownerRejected
		}
		// For a tenant-bound incumbent, place a durable hold on cross-tenant or
		// omitted-tenant Unknown reads (while letting exact Typed(attemptID) settle).
		// Unbound incumbents stay ownerNeutral so legacy Unknown-only backends can
		// redeliver ambiguous attempts while adopt withdraws their restore lineage.
		if !current || (strings.TrimSpace(observed.tenant) == "" && !c.acceptsTenant(request.Tenant())) {
			return ownerRejected
		}
	}
	switch {
	case attempt && !unknown:
		if request.ProviderUUID() != owner.providerUUID ||
			(strings.TrimSpace(observed.providerUUID) != "" && request.ProviderUUID() != observed.providerUUID) {
			return ownerContradiction
		}
		if marker == markerQuarantined {
			return ownerPending
		}
		return ownerMatching
	case current || attempt:
		return ownerNeutral
	case c.backend != "":
		return ownerContradiction
	case !generation.validKind():
		return ownerRejected
	case c.localStorage.Valid():
		return ownerContradiction
	case marker == markerQuarantined || (record.Conflict && generation.Kind == LifecycleObservationLegacy):
		return ownerContradiction
	case marker != markerUsable:
		// Preserve the original request, never reconstruct its marker.
		return ownerUnbound
	// A held attempt can only be reaffirmed by its own exact generation;
	// observing a different/legacy generation under a hold contradicts the attempt.
	case !record.Conflict && (record.Backend == "" || record.Backend == name) &&
		(generation.Kind == LifecycleObservationTyped || generation.Kind == LifecycleObservationLegacy):
		return ownerEarlier
	default:
		return ownerContradiction
	}
}
