package placement

import (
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
	ownerEarlier // a previously unknown owner alongside a distinct, intact attempt
)

// A report is built once per lease from the sealed inventory under the Store
// lock. Multiple reporters have no selectable payload. An overlap can refute
// an owner, but its two observations can never promote a generation.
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
	kind         inventoryReportKind
	reporters    []string
	name         string
	generation   LifecycleObservation
	principal    runtimePrincipal
	retention    runtimePrincipal
	storageID    backendidentity.ID
	identity     ownerEvidence
	sole         bool
	untrusted    bool
	hasRetention bool
}

// An inventoryOwner contains one pre-transaction view. Comparisons never
// consult another lease, the live Store or a newer collector epoch.
type inventoryOwner struct {
	lease, providerUUID   string
	record                Placement
	capability            lifecycleCapability
	exists, hasCapability bool
}

func (owner inventoryOwner) compare(report inventoryReport, priorTenant string) ownerEvidence {
	if owner.capability.localTenant == "" && priorTenant != "" {
		owner.capability.localTenant = priorTenant
	}
	record, c, name := owner.record, owner.capability, report.name
	switch report.kind {
	case provisionReport, retentionReport, overlapReport, unpairedProvisionReport, unpairedRetentionReport, rejectedReport:
	default:
		return ownerRejected
	}
	if record.Backend == "" && record.Attempt == "" && c.backend != "" && c.backend != name {
		return ownerContradiction
	}
	if (record.Backend != "" || record.Attempt != "") && name != record.Backend && name != record.Attempt {
		return ownerContradiction
	}
	if report.kind == rejectedReport {
		return ownerRejected
	}
	// A malformed or omitted peer field cannot hide an independently
	// contradictory provider. This check covers both halves of an overlap.
	for _, principal := range [...]runtimePrincipal{report.principal, report.retention} {
		if strings.TrimSpace(principal.providerUUID) != "" && principal.providerUUID != owner.providerUUID {
			return ownerContradiction
		}
	}
	if report.kind == retentionReport || report.kind == unpairedRetentionReport {
		return owner.compareRetention(report.principal)
	}
	identity := owner.compareProvision(report)
	// Omitted legacy fields are valid. A partial principal can refute an
	// owner, but cannot establish one, even with a damaged attempt marker.
	if identity != ownerContradiction && !report.principal.validOptional() {
		identity = ownerRejected
	}
	if report.kind == unpairedProvisionReport && report.hasRetention && identity != ownerContradiction {
		other := owner.compareRetention(report.retention)
		if other == ownerContradiction || incompatibleTenants(report.principal, report.retention) {
			return ownerContradiction
		}
		if other == ownerRejected {
			return ownerRejected
		}
	}
	if report.kind != overlapReport || identity == ownerContradiction {
		return identity
	}
	other := owner.compareRetention(report.retention)
	if other == ownerContradiction || incompatibleTenants(report.principal, report.retention) {
		return ownerContradiction
	}
	if other == ownerRejected || record.Attempt != "" || record.State() != StateConfirmed ||
		!c.principal.valid() || !c.routesRestore(record) {
		return ownerRejected
	}
	return identity
}

// A tenant learned without a runtime principal is still binding for
// the incumbent. An independent new attempt has its own request.
func (c lifecycleCapability) acceptsTenant(tenant string) bool {
	return (c.localTenant == "" || c.localTenant == tenant) &&
		(!c.principal.valid() || c.principal.tenant == tenant)
}

// Both fields on old retention responses are independently optional.
// A named tenant restricts future requests even without a provider field.
func (owner inventoryOwner) compareRetention(observed runtimePrincipal) ownerEvidence {
	record, c := owner.record, owner.capability
	if observed.tenant != "" && (strings.TrimSpace(observed.tenant) == "" || !utf8.ValidString(observed.tenant)) {
		return ownerRejected
	}
	if observed.providerUUID != "" && strings.TrimSpace(observed.providerUUID) == "" {
		return ownerContradiction
	}
	if observed.tenant == "" {
		return ownerNeutral
	}
	if record.Attempt != "" {
		// Retention may describe the independent older owner or the
		// unresolved operation. A name matching neither refutes both.
		if observed.tenant == record.attemptRequestSnapshot.Tenant() ||
			((c.backend != "" || c.localStorage.Valid()) && c.acceptsTenant(observed.tenant)) {
			return ownerNeutral
		}
		return ownerContradiction
	}
	if !c.matchesRestorePrincipal(record, runtimePrincipal{tenant: observed.tenant, providerUUID: owner.providerUUID}) {
		return ownerContradiction
	}
	return ownerNeutral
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
		return owner.compareAttemptOwner(report.name, report.generation, report.principal)
	}
	if c.backend != "" && (c.backend != report.name || !lifecycleObservationConsistent(report.generation, true, c)) {
		return ownerContradiction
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

// A quarantined marker cannot establish a generation from inventory.
// Its journaled request remains available to exact callback recovery.
func (owner inventoryOwner) hasAttemptMarker(name string) bool {
	record, c := owner.record, owner.capability
	id, err := lifecycleIDForOperation(record.attemptOperationID)
	return err == nil && record.Attempt == name && record.attemptRequestSnapshot.Valid() &&
		owner.hasCapability && c.usable() && c.attemptBackend == name && c.attemptID == id
}

// Decide which generation the observation describes before interpreting its
// tenant. An omitted legacy principal can settle the exact pending generation
// but cannot release a prior hold.
func (owner inventoryOwner) compareAttemptOwner(
	name string, generation LifecycleObservation, observed runtimePrincipal,
) ownerEvidence {
	record, c := owner.record, owner.capability
	request := record.attemptRequestSnapshot
	marked := owner.hasAttemptMarker(name)
	unknown := generation.Kind == LifecycleObservationUnknown
	current := c.backend == name && lifecycleObservationConsistent(generation, true, c)
	attempt := marked && (unknown || (generation.Kind == LifecycleObservationTyped && generation.ID == c.attemptID))
	if strings.TrimSpace(observed.tenant) != "" {
		current = current && c.acceptsTenant(observed.tenant)
		if !current && request.Valid() && request.Tenant() != observed.tenant {
			return ownerContradiction
		}
		attempt = attempt && request.Tenant() == observed.tenant
	}
	switch {
	case attempt && !unknown:
		if observed.valid() && request.ProviderUUID() != observed.providerUUID {
			return ownerContradiction
		}
		return ownerMatching
	case current || attempt:
		return ownerNeutral
	case c.backend != "":
		return ownerContradiction
	case !marked:
		// Preserve the original request, never reconstruct its marker.
		if !generation.validKind() {
			return ownerRejected
		}
		return ownerUnbound
	case !record.Conflict && (record.Backend == "" || record.Backend == name) &&
		(generation.Kind == LifecycleObservationTyped || generation.Kind == LifecycleObservationLegacy):
		return ownerEarlier
	default:
		return ownerContradiction
	}
}
