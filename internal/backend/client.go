package backend

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sony/gobreaker/v2"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/callbackurl"
	"github.com/manifest-network/fred/internal/healthprobe"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/maintenanceid"
	"github.com/manifest-network/fred/internal/strictjson"
	"github.com/manifest-network/fred/internal/util"
	"github.com/manifest-network/fred/internal/uuidv4"
)

// Backend defines the interface for interacting with a provisioning backend.
// Any backend (containers, GPU, VM, etc.) must implement these operations.
type Backend interface {
	// Provision starts async provisioning of a resource.
	// The backend will call the callback URL when provisioning completes.
	Provision(ctx context.Context, req ProvisionRequest) error

	// GetInfo returns lease information including connection details.
	// Returns ErrNotProvisioned if the lease is not yet provisioned.
	GetInfo(ctx context.Context, leaseUUID string) (*LeaseInfo, error)

	// Deprovision releases resources for a lease. Must be idempotent.
	Deprovision(ctx context.Context, leaseUUID string) error

	// ListProvisions returns all currently provisioned resources.
	// Used by the reconciler for orphan detection.
	ListProvisions(ctx context.Context) ([]ProvisionInfo, error)

	// LookupProvisions returns provision info for the requested lease UUIDs.
	// Missing leases are simply absent from the returned slice (not an error).
	// Used by the /workloads endpoint to fetch metadata for a known set of leases
	// without scanning the full provisions corpus. Caller is responsible for
	// enforcing MaxLookupUUIDs; implementations may also enforce it defensively.
	//
	// Named LookupProvisions (not GetProvisions) to avoid visual ambiguity with
	// the existing singular GetProvision.
	LookupProvisions(ctx context.Context, leaseUUIDs []string) ([]ProvisionInfo, error)

	// Health checks if the backend is reachable and healthy.
	// Returns nil if healthy, error otherwise.
	Health(ctx context.Context) error

	// RefreshState synchronizes in-memory provision state with the
	// underlying infrastructure. Backends should query the real
	// container/VM state and update their internal tracking.
	// Called by the reconciler before ListProvisions to avoid stale reads.
	RefreshState(ctx context.Context) error

	// GetProvision returns status information for a single provision.
	// Returns ErrNotProvisioned if the lease is not found.
	GetProvision(ctx context.Context, leaseUUID string) (*ProvisionInfo, error)

	// GetLogs returns container logs for a provisioned lease.
	// The tail parameter limits the number of log lines per container.
	// Returns ErrNotProvisioned if the lease is not found.
	GetLogs(ctx context.Context, leaseUUID string, tail int) (map[string]string, error)

	// Restart restarts containers for a lease without changing the manifest.
	// Returns ErrNotProvisioned if lease not found, ErrInvalidState if not restartable.
	Restart(ctx context.Context, req RestartRequest) error

	// Update deploys a new manifest for a lease, replacing containers.
	// Returns ErrNotProvisioned if lease not found, ErrInvalidState if not updatable.
	Update(ctx context.Context, req UpdateRequest) error

	// Restore re-provisions a new lease from the retained volumes of a prior
	// soft-deleted lease (ENG-325). Returns ErrNotRetained if no retained data
	// exists for FromLeaseUUID, ErrInvalidState if the target lease is not in
	// a valid state for restore, ErrValidation for bad inputs.
	Restore(ctx context.Context, req RestoreRequest) error

	// ReconcileCustomDomain reapplies the per-LeaseItem custom_domain values
	// from chain onto the running provision. When any item's CustomDomain
	// differs from the in-memory provision state, the backend snapshots the
	// current values, updates them, and triggers a Restart() to re-emit
	// Traefik labels. On Restart failure the in-memory state is rolled back
	// so the next reconciler tick can retry.
	//
	// No-op when:
	//   - the lease is not provisioned by this backend (silent),
	//   - the provision is not currently active,
	//   - all items already match the incoming values.
	//
	// Idempotent: repeated calls with the same items list produce no
	// container churn beyond the first reconciling call.
	ReconcileCustomDomain(ctx context.Context, leaseUUID string, items []LeaseItem) error

	// GetReleases returns the release history for a lease.
	// Returns ErrNotProvisioned if lease not found.
	GetReleases(ctx context.Context, leaseUUID string) ([]ReleaseInfo, error)

	// GetLoadStats returns the backend's current resource-load snapshot,
	// used for least-loaded provision routing. Implementations that do not
	// track load may return a snapshot whose CPUAllocatedRatio is not ok.
	GetLoadStats(ctx context.Context) (*LoadStats, error)

	// ListRetentions returns the leases whose data this backend currently
	// retains (soft-deleted, awaiting restore or grace-reap). Used by the
	// reconciler to keep placement affinity for retained leases (ENG-333).
	// Backends without retention return an empty slice.
	ListRetentions(ctx context.Context) ([]RetainedLease, error)

	// Name returns the backend's configured name.
	Name() string
}

// IdentityInventoryBackend exposes the physical storage identity observed on
// each complete inventory endpoint. Reconciliation requires this stronger
// interface before it can establish or reuse a placement admission baseline.
type IdentityInventoryBackend interface {
	ListProvisionsWithIdentity(context.Context) ([]ProvisionInfo, backendidentity.ID, error)
	ListRetentionsWithIdentity(context.Context) ([]RetainedLease, backendidentity.ID, error)
}

// LeaseItem represents a single SKU with its quantity in a lease.
type LeaseItem struct {
	SKU         string `json:"sku"`
	Quantity    int    `json:"quantity"`
	ServiceName string `json:"service_name,omitempty"`
	// CustomDomain is the optional FQDN the tenant has assigned to this item.
	// When non-empty (and the service has a routable HTTP port), the backend
	// emits a secondary Traefik router on the item's container(s) routing
	// Host(<CustomDomain>) to the same loadbalancer service. Validated on-chain
	// in MsgSetItemCustomDomain; Fred re-runs cheap defense-in-depth checks
	// before applying labels.
	CustomDomain string `json:"custom_domain,omitempty"`
}

// defaultServiceName is the synthetic service name applied when fred
// normalizes a legacy single-item-without-service_name request into the
// stack-shaped contract. Must stay in lock-step with
// manifest.DefaultServiceName; duplicated here only because the manifest
// package imports backend (cycle prevents the inverse import). If this
// ever drifts, the wire-level auto-wrap and the item auto-tag would
// disagree and lease items would no longer match the wrapped manifest's
// service map — caught by TestNormalizeProvisionRequest_* +
// TestParsePayload_WrapsFlat in tandem.
const defaultServiceName = "app"

// NormalizeProvisionRequest applies boundary normalization to a provision
// request: any single-item request that lacks ServiceName is auto-tagged
// with defaultServiceName, transitioning legacy wire-format leases into
// the stack-shaped contract every downstream component now expects. Named
// items are passed through. Mixed-presence and multi-unnamed combinations
// are rejected — both were structurally invalid under the legacy
// contract too, so this only formalizes the rejection.
//
// The normalization is in-place; callers should invoke this at the very
// entry of Provision/Update, before any docker work or pool allocation,
// so the rest of the path operates on uniformly stack-shaped state.
func NormalizeProvisionRequest(req *ProvisionRequest) error {
	if req == nil {
		return NormalizeServiceNames(nil)
	}
	return NormalizeServiceNames(req.Items)
}

// NormalizeServiceNames applies the same service naming rules in place
// to a lease item list. Only a single unnamed service receives a name.
// Pass a detached copy when the original wire values must be preserved.
func NormalizeServiceNames(items []LeaseItem) error {
	switch len(items) {
	case 0:
		return fmt.Errorf("%w: provision request has no items", ErrValidation)
	case 1:
		if items[0].ServiceName == "" {
			items[0].ServiceName = defaultServiceName
		}
		return nil
	}
	unnamed := 0
	for _, item := range items {
		if item.ServiceName == "" {
			unnamed++
		}
	}
	if unnamed == 0 {
		return nil
	}
	if unnamed == len(items) {
		return fmt.Errorf("%w: legacy single-service form requires exactly 1 item; got %d",
			ErrInvalidManifest, unnamed)
	}
	return fmt.Errorf("%w: mixed service_name presence across items (got %d named, %d unnamed)",
		ErrInvalidManifest, len(items)-unnamed, unnamed)
}

// ProvisionRequest contains the data needed to provision a resource.
type ProvisionRequest struct {
	LeaseUUID            string      `json:"lease_uuid"`
	Tenant               string      `json:"tenant"`
	ProviderUUID         string      `json:"provider_uuid"`
	Items                []LeaseItem `json:"items"`
	CallbackURL          string      `json:"callback_url"`
	LifecycleCallbackURL string      `json:"lifecycle_callback_url,omitempty"`
	Payload              []byte      `json:"payload,omitempty"`
	PayloadHash          string      `json:"payload_hash,omitempty"`
}

// RoutingSKU returns the SKU of the first item for backend routing decisions.
//
// Why this exists: A lease may contain multiple items with different SKUs
// (e.g., [{sku: "docker-micro", qty: 2}, {sku: "docker-large", qty: 1}]).
// However, all items in a single lease are guaranteed to belong to the same
// provider - this is enforced by the chain. Therefore, any SKU from the lease
// can be used to determine which backend should handle the request.
//
// This method returns the first SKU purely for routing. It should NOT be used
// to determine resource allocation - use Items directly for that.
func (r ProvisionRequest) RoutingSKU() string {
	if len(r.Items) == 0 {
		return ""
	}
	return r.Items[0].SKU
}

// TotalQuantity returns the sum of quantities across all items.
func (r ProvisionRequest) TotalQuantity() int {
	total := 0
	for _, item := range r.Items {
		total += item.Quantity
	}
	return total
}

// ProvisionResponse is returned by the backend after accepting a provision request.
type ProvisionResponse struct {
	ProvisionID string `json:"provision_id"`
}

// LeaseInfo contains backend-specific information about a provisioned lease.
type LeaseInfo struct {
	Host      string                  `json:"host,omitempty"`
	FQDN      string                  `json:"fqdn,omitempty"`
	Protocol  string                  `json:"protocol,omitempty"`
	Ports     map[string]PortBinding  `json:"ports,omitempty"`
	Instances []LeaseInstance         `json:"instances,omitempty"`
	Services  map[string]LeaseService `json:"services,omitempty"`
	Metadata  map[string]string       `json:"metadata,omitempty"`
}

// PortBinding represents a port mapping from container to host as reported by a backend.
type PortBinding struct {
	HostIP   string `json:"host_ip"`
	HostPort string `json:"host_port"`
}

// LeaseInstance represents a single provisioned instance (container/pod).
type LeaseInstance struct {
	InstanceIndex int                    `json:"instance_index"`
	ContainerID   string                 `json:"container_id,omitempty"`
	Image         string                 `json:"image,omitempty"`
	Status        string                 `json:"status,omitempty"`
	FQDN          string                 `json:"fqdn,omitempty"`
	Ports         map[string]PortBinding `json:"ports,omitempty"`
}

// LeaseService groups instances belonging to a single service in a stack lease.
type LeaseService struct {
	FQDN      string          `json:"fqdn,omitempty"`
	Instances []LeaseInstance `json:"instances,omitempty"`
}

// LifecycleGenerationKind classifies the callback authority a backend has
// durably paired with one live provision. The observation carries no URL or
// other bearer material; a typed observation exposes only the UUID that Fred
// originally supplied as both operation_id and lifecycle_id.
type LifecycleGenerationKind string

const (
	LifecycleGenerationUnknown  LifecycleGenerationKind = "unknown"
	LifecycleGenerationLegacy   LifecycleGenerationKind = "legacy"
	LifecycleGenerationTyped    LifecycleGenerationKind = "typed"
	LifecycleGenerationUnusable LifecycleGenerationKind = "unusable"
)

// LifecycleGenerationObservation is an internal backend observation. A nil
// *LifecycleGenerationObservation on ProvisionInfo is equivalent to Unknown
// and preserves compatibility with older and third-party backends. Its
// authority depends on the provenance documented on ProvisionInfo's field.
type LifecycleGenerationObservation struct {
	Kind LifecycleGenerationKind `json:"kind"`
	ID   string                  `json:"id,omitempty"`
}

// TerminalVerdict is a backend's decision about a lease's consecutive-failure
// budget (ENG-799). It is a closed set: a consumer MUST treat any other value,
// including "", as no verdict, and no verdict never closes a lease.
type TerminalVerdict string

const (
	// TerminalVerdictRetry means the lease may be re-provisioned.
	TerminalVerdictRetry TerminalVerdict = "retry"
	// TerminalVerdictExhausted means the lease is Failed and its tenant
	// workload has failed consecutively often enough, over a long enough
	// streak, that providerd closes the lease on-chain instead of
	// re-provisioning it. The backend records it at the counted failure;
	// time alone never produces it.
	TerminalVerdictExhausted TerminalVerdict = "exhausted"
)

// TerminalBudgetObservation is the backend-authored state of one lease's
// consecutive-failure budget. The backend authors it where each failure
// happens and counts only failures its tenant's own workload caused; it is
// never derived from FailCount. ConsecutiveFailures is the recorded count: time
// alone never decays it, although the backend resets it at the next transition
// once the lease has stayed Ready long enough (BACKEND_GUIDE.md).
type TerminalBudgetObservation struct {
	Verdict             TerminalVerdict `json:"verdict"`
	ConsecutiveFailures int             `json:"consecutive_failures"`
}

// ProvisionInfo describes a single provisioned resource.
type ProvisionInfo struct {
	LeaseUUID    string          `json:"lease_uuid"`
	ProviderUUID string          `json:"provider_uuid"`
	Status       ProvisionStatus `json:"status"` // see ProvisionStatus* constants
	CreatedAt    time.Time       `json:"created_at"`
	// FailCount is a lifetime diagnostic: how many failures this lease has
	// recorded, whoever caused them. It never decides whether a lease closes;
	// TerminalBudget does (ENG-799).
	FailCount int `json:"fail_count"`
	// LastError (the verbose operator failure detail) is intentionally NOT on
	// this wire type: it crosses to tenant-facing API responses, and verbose
	// exec output / host paths must never leak there (ENG-508). The curated,
	// tenant-safe (Reason, Message) pair replaces it. The operator-only verbose
	// detail lives on leasesm.ProvisionState.LastError and the diagnostics store
	// (DiagnosticEntry.Error), neither of which is tenant-serialized.
	Reason      Reason `json:"reason,omitempty"`
	Message     string `json:"message,omitempty"`
	BackendName string `json:"-"` // Set by the backend or reconciler; excluded from JSON serialization

	// RetainedUntil is the grace-window deadline (CreatedAt + RetentionMaxAge)
	// for a soft-deleted (Status=retained) lease. Zero, and omitted on the wire,
	// for live provisions or when age-based retention expiry is disabled.
	RetainedUntil time.Time `json:"retained_until,omitzero"`
	// Tenant is the owning tenant. It crosses the backend→providerd hop (an
	// HMAC-signed, trusted internal hop, like RestoreRequest.Tenant) so a complete
	// identity-bearing inventory can bind a live placement's runtime maintenance
	// principal, and so the closed-lease authz fallback (when the chain has no
	// record of the lease) can bind a retained record to its owner. It MUST NOT be
	// copied into tenant-facing API responses (LeaseStatusResponse/
	// LeaseProvisionResponse), which would leak one tenant's address to another.
	Tenant string `json:"tenant,omitempty"`

	// LifecycleGeneration reports only the class and, for current typed
	// callbacks, canonical UUID of the callback pair persisted by the backend.
	// Only an observation from complete identity-bearing ListProvisions inventory
	// is settlement evidence. A point lookup may repeat a historical diagnostics
	// observation for read-model continuity, but it is never settlement authority.
	// The field MUST NOT be copied into a tenant-facing response. Nil means that
	// the backend did not report this upgraded internal observation.
	LifecycleGeneration *LifecycleGenerationObservation `json:"lifecycle_generation,omitempty"`

	// TerminalBudget is the backend's consecutive-failure budget for this lease
	// (ENG-799). providerd closes an ACTIVE lease for repeated failure only when
	// Status is failed, Verdict is exactly exhausted and ConsecutiveFailures is
	// at least 1, read from complete ListProvisions inventory. Nil means the
	// backend does not report a budget (an older or third-party backend), and
	// providerd then never closes the lease for repeated failure. A point read
	// served from diagnostics omits it.
	TerminalBudget *TerminalBudgetObservation `json:"terminal_budget,omitempty"`

	// Partition is the retained record's optional sub-tenant grouping key
	// (retention partitioning). Unlike Tenant above, it MAY be copied into
	// tenant-facing retained responses: retained info is only ever surfaced to
	// its owning tenant (authorizeRetained / verifyLeaseAccess), and the value
	// is that tenant's own declaration — it discloses nothing cross-tenant.
	// It MUST NOT be added to the unauthenticated /workloads, /stats, or
	// /metrics surfaces (see WorkloadEntry).
	Partition string `json:"partition,omitempty"`

	// Workload metadata — populated by ListProvisions/GetProvision to describe what is running.
	Image         string            `json:"image,omitempty"`          // Docker image (non-stack leases)
	SKU           string            `json:"sku,omitempty"`            // SKU identifier (non-stack leases)
	Quantity      int               `json:"quantity"`                 // Total expected container count
	Items         []LeaseItem       `json:"items,omitempty"`          // Per-service items (stack leases)
	ServiceImages map[string]string `json:"service_images,omitempty"` // service name → image (stack leases)
}

// ListProvisionsResponse is the response from the /provisions endpoint.
type ListProvisionsResponse struct {
	Provisions []ProvisionInfo `json:"provisions"`
	// Continue is the keyset cursor for the next page: the LeaseUUID of the last
	// item in this page when more remain, or "" when the set is exhausted.
	// Absent (omitempty) on the unpaginated path and from pre-pagination servers.
	Continue string `json:"continue,omitempty"`
}

// RetainedLease identifies a lease whose data this backend currently retains
// (soft-deleted, awaiting restore or grace-reap). The reconciler consumes this
// to keep placement affinity for retained leases so a restore routes to the
// backend holding the source data (ENG-333). ProviderUUID and Tenant are
// optional for wire compatibility with older/third-party backends; when
// present they are trusted-internal inventory evidence, never tenant-facing
// response fields. Offline repair treats missing identity as routing-only and
// rejects contradictory nonempty identity.
type RetainedLease struct {
	LeaseUUID    string `json:"lease_uuid"`
	ProviderUUID string `json:"provider_uuid,omitempty"`
	Tenant       string `json:"tenant,omitempty"`
}

// ListRetentionsResponse is the response from the GET /retentions endpoint.
type ListRetentionsResponse struct {
	Retentions []RetainedLease `json:"retentions"`
	// Continue is the keyset cursor for the next page: the LeaseUUID of the last
	// item in this page when more remain, or "" when the set is exhausted.
	// Absent (omitempty) on the unpaginated path and from pre-pagination servers.
	Continue string `json:"continue,omitempty"`
}

const (
	// DefaultCallbackApplicationTimeout bounds Fred's synchronous processing of
	// one authenticated callback. The provider must return a terminal HTTP
	// response within this budget so the backend can safely advance its durable
	// per-lease callback queue.
	DefaultCallbackApplicationTimeout = 2 * time.Minute

	// DefaultCallbackDeliveryTimeout is the bundled backend sender's total
	// HTTP delivery retry budget. It remains strictly greater than
	// DefaultCallbackApplicationTimeout so a fresh first attempt normally gives
	// Fred time to serialize a retryable response after its application timeout.
	// Quick retries share whatever remains of this budget, so a later attempt may
	// reach the sender's deadline first.
	DefaultCallbackDeliveryTimeout = DefaultCallbackApplicationTimeout + 15*time.Second
)

// CallbackPayload is sent by backends to fred's callback endpoint.
type CallbackPayload struct {
	// MaintenanceID identifies an exact restart/update completion. It is
	// authenticated in the body and matched to the provider's pending command;
	// ordinary lifecycle observations omit it.
	MaintenanceID string `json:"maintenance_id,omitempty"`
	// MaintenanceAdmittedAt echoes the provider's admission stamp of that
	// command (RFC 3339, UTC), so a stale completion of a reused key cannot
	// settle the provider's newer command. Omitted when the command was
	// unstamped.
	MaintenanceAdmittedAt string         `json:"maintenance_admitted_at,omitempty"`
	LeaseUUID             string         `json:"lease_uuid"`
	Status                CallbackStatus `json:"status"` // "success", "failed", or "deprovisioned"
	Error                 string         `json:"error,omitempty"`
	// BackendStorageID binds the observation to the backend storage lineage
	// that produced it. Upgraded senders persist this value with new outbox
	// entries and include it in the HMAC-covered body on every delivery.
	BackendStorageID string `json:"backend_storage_id,omitempty"`
	// Backend is optional sender metadata retained for bounded metrics on
	// callbacks that have no current operation. It is not lifecycle authority:
	// the exact HMAC-authenticated operation URL or durable lifecycle capability
	// selects the store-authoritative backend.
	Backend string `json:"backend,omitempty"`
	// OperationID is injected by fred's callback HTTP endpoint from the
	// HMAC-authenticated callback URL. Backends need only POST to the URL they
	// received; they do not interpret or echo the token in their JSON body.
	OperationID string `json:"operation_id,omitempty"`
	// LifecycleID is likewise injected from an authenticated lifecycle callback
	// URL. A provider overwrites either body field before application so backend
	// JSON can never mint callback authority.
	LifecycleID string `json:"lifecycle_id,omitempty"`
	// Retained is set true on a deprovisioned callback when the backend actually
	// soft-deleted (retained) the lease's volumes. Best-effort ground truth for
	// the optimistic push; the queryable retention status is the durable backstop.
	Retained bool `json:"retained,omitempty"`
}

// CallbackOperationIDQueryParameter is the capability carried only by an
// asynchronous provision or restore completion URL. A backend must not reuse
// that operation-scoped URL for later autonomous lifecycle observations.
const CallbackOperationIDQueryParameter = "operation_id"

// CallbackLifecycleIDQueryParameter is the capability carried by an
// observation-only lifecycle callback URL. It is deliberately distinct from
// operation_id even though a paired URL derives both typed identities from the
// same canonical UUIDv4 value.
const CallbackLifecycleIDQueryParameter = "lifecycle_id"

var (
	// ErrInvalidOperationCallbackURL reports that an exact-completion URL mixes,
	// duplicates, or malforms callback authority.
	ErrInvalidOperationCallbackURL = errors.New("invalid operation callback URL")

	// ErrInvalidLifecycleCallbackURL reports that a separately supplied lifecycle
	// callback URL is not the exact lifecycle route derived from its completion
	// URL. Keeping this relationship strict prevents a backend request from
	// silently splitting settlement and observation traffic across unrelated
	// endpoints or carrying both kinds of authority at once.
	ErrInvalidLifecycleCallbackURL = errors.New("invalid lifecycle callback URL")
)

// ResolveLifecycleCallbackURL validates or derives the observation-only URL
// paired with a completion URL. A current completion URL must contain exactly
// one canonical UUIDv4 operation_id and no lifecycle_id; derivation replaces
// that one field with lifecycle_id while retaining all unrelated raw query
// fields byte for byte and in their original order. A legacy operationless URL
// remains tokenless. Duplicate identities, preexisting lifecycle authority,
// and non-canonical operation IDs are rejected.
//
// The optional explicit form lets current Fred versions make the distinction
// visible on the wire. It must equal the derived URL exactly. Operationless
// derivation preserves callbacks already embedded in adopted v0.13 workloads;
// it does not authorize new tokenless provision or restore admission. A current
// request may omit lifecycle_callback_url when callback_url carries its typed
// operation identity.
func ResolveLifecycleCallbackURL(callbackURL, lifecycleCallbackURL string) (string, error) {
	endpoint, err := callbackurl.ParseEndpoint(callbackURL)
	if err != nil {
		return "", fmt.Errorf("%w: validate callback endpoint: %w", ErrInvalidLifecycleCallbackURL, err)
	}

	rawQuery, err := deriveLifecycleCallbackQuery(endpoint.RawQuery())
	if err != nil {
		return "", err
	}
	derived, err := endpoint.WithRawQuery(rawQuery)
	if err != nil {
		return "", fmt.Errorf("%w: derive lifecycle callback endpoint: %w", ErrInvalidLifecycleCallbackURL, err)
	}
	if lifecycleCallbackURL == "" {
		return derived, nil
	}
	if lifecycleCallbackURL != derived {
		return "", fmt.Errorf("%w: lifecycle URL must exactly match the route derived from callback_url",
			ErrInvalidLifecycleCallbackURL)
	}
	return lifecycleCallbackURL, nil
}

// ObserveLifecycleGeneration classifies an exact callback pair already stored
// by a backend without returning either URL. Missing halves are Unknown so
// upgraded Fred remains compatible with records written by older backends.
// Present but malformed, mixed-authority, or non-matching pairs are Unusable
// and must quarantine lifecycle callbacks for that lease.
func ObserveLifecycleGeneration(
	callbackURL, lifecycleCallbackURL string,
) LifecycleGenerationObservation {
	if callbackURL == "" || lifecycleCallbackURL == "" {
		return LifecycleGenerationObservation{Kind: LifecycleGenerationUnknown}
	}
	resolved, err := ResolveLifecycleCallbackURL(callbackURL, lifecycleCallbackURL)
	if err != nil || resolved != lifecycleCallbackURL {
		return LifecycleGenerationObservation{Kind: LifecycleGenerationUnusable}
	}
	id, typed, err := lifecycleCallbackIdentity(lifecycleCallbackURL)
	if err != nil {
		return LifecycleGenerationObservation{Kind: LifecycleGenerationUnusable}
	}
	if !typed {
		return LifecycleGenerationObservation{Kind: LifecycleGenerationLegacy}
	}
	return LifecycleGenerationObservation{Kind: LifecycleGenerationTyped, ID: id}
}

// ResolveMaintenanceCallbackURLs validates a trusted maintenance request
// against the callback authority already persisted by a backend. Restart,
// update, and autonomous reconciler replacement may move the callback route to
// a new base, but they must retain the same authority class and exact lifecycle
// UUID. A typed route can never be downgraded to tokenless (or vice versa), and
// a different typed ID is stale or misrouted authority.
//
// requestedLifecycleURL may be empty for an autonomous backend operation; in
// that case the persisted route is retained. The returned operation/lifecycle
// pair uses the requested base and one shared identity, so it remains suitable
// for durable labels and later exact pair validation. Legacy tokenless pairs
// remain tokenless. When no route was persisted, the trusted requested route is
// adopted after full lifecycle validation.
func ResolveMaintenanceCallbackURLs(
	callbackURL, lifecycleCallbackURL, requestedLifecycleURL string,
) (string, string, error) {
	currentLifecycleURL := lifecycleCallbackURL
	switch {
	case callbackURL != "":
		resolved, err := ResolveLifecycleCallbackURL(callbackURL, lifecycleCallbackURL)
		if err != nil {
			return "", "", fmt.Errorf("validate persisted callback pair: %w", err)
		}
		currentLifecycleURL = resolved
	case lifecycleCallbackURL != "":
		if err := ValidateLifecycleCallbackURL(lifecycleCallbackURL); err != nil {
			return "", "", fmt.Errorf("validate persisted lifecycle callback: %w", err)
		}
	}

	if requestedLifecycleURL == "" {
		requestedLifecycleURL = currentLifecycleURL
	}
	if requestedLifecycleURL == "" {
		return "", "", nil
	}
	if err := ValidateLifecycleCallbackURL(requestedLifecycleURL); err != nil {
		return "", "", fmt.Errorf("validate requested lifecycle callback: %w", err)
	}

	if currentLifecycleURL != "" {
		currentID, currentTyped, err := lifecycleCallbackIdentity(currentLifecycleURL)
		if err != nil {
			return "", "", err
		}
		requestedID, requestedTyped, err := lifecycleCallbackIdentity(requestedLifecycleURL)
		if err != nil {
			return "", "", err
		}
		if currentTyped != requestedTyped {
			return "", "", fmt.Errorf(
				"%w: maintenance callback cannot change authority class",
				ErrInvalidLifecycleCallbackURL,
			)
		}
		if currentTyped && currentID != requestedID {
			return "", "", fmt.Errorf(
				"%w: maintenance lifecycle ID does not match persisted authority",
				ErrInvalidLifecycleCallbackURL,
			)
		}
	}

	nextOperationURL, err := resolveOperationCallbackURL(requestedLifecycleURL)
	if err != nil {
		return "", "", err
	}
	nextLifecycleURL, err := ResolveLifecycleCallbackURL(nextOperationURL, "")
	if err != nil {
		return "", "", fmt.Errorf("derive canonical maintenance lifecycle callback: %w", err)
	}
	return nextOperationURL, nextLifecycleURL, nil
}

func lifecycleCallbackIdentity(callbackURL string) (string, bool, error) {
	endpoint, err := callbackurl.ParseEndpoint(callbackURL)
	if err != nil {
		return "", false, fmt.Errorf("%w: validate lifecycle callback endpoint: %w", ErrInvalidLifecycleCallbackURL, err)
	}
	for _, part := range strings.Split(endpoint.RawQuery(), "&") {
		rawKey, rawValue, _ := strings.Cut(part, "=")
		key, decodeErr := url.QueryUnescape(rawKey)
		if decodeErr != nil {
			return "", false, fmt.Errorf("%w: decode lifecycle callback query key: %w", ErrInvalidLifecycleCallbackURL, decodeErr)
		}
		if key != CallbackLifecycleIDQueryParameter {
			continue
		}
		id, parseErr := parseCanonicalCallbackQueryID(
			rawValue, CallbackLifecycleIDQueryParameter, ErrInvalidLifecycleCallbackURL,
		)
		return id, true, parseErr
	}
	return "", false, nil
}

func resolveOperationCallbackURL(lifecycleCallbackURL string) (string, error) {
	endpoint, err := callbackurl.ParseEndpoint(lifecycleCallbackURL)
	if err != nil {
		return "", fmt.Errorf("%w: validate lifecycle callback endpoint: %w", ErrInvalidLifecycleCallbackURL, err)
	}
	rawQuery, err := deriveOperationCallbackQuery(endpoint.RawQuery())
	if err != nil {
		return "", err
	}
	result, err := endpoint.WithRawQuery(rawQuery)
	if err != nil {
		return "", fmt.Errorf("%w: derive operation callback endpoint: %w", ErrInvalidLifecycleCallbackURL, err)
	}
	return result, nil
}

// ValidateOperationCallbackURL validates an exact requested-operation route.
// Current routes carry exactly one canonical UUIDv4 operation_id and no
// lifecycle_id. A legacy route with neither identity remains valid for stored
// evidence and exact replay lookup; new operation admission separately requires
// typed runtime authority. Duplicate, mixed, or malformed authority is rejected.
func ValidateOperationCallbackURL(callbackURL string) error {
	endpoint, err := callbackurl.ParseEndpoint(callbackURL)
	if err != nil {
		return fmt.Errorf("%w: validate operation callback endpoint: %w", ErrInvalidOperationCallbackURL, err)
	}

	operationSeen := false
	for _, part := range strings.Split(endpoint.RawQuery(), "&") {
		rawKey, rawValue, _ := strings.Cut(part, "=")
		key, decodeErr := url.QueryUnescape(rawKey)
		if decodeErr != nil {
			return fmt.Errorf("%w: decode operation callback query key: %w", ErrInvalidOperationCallbackURL, decodeErr)
		}

		switch key {
		case CallbackLifecycleIDQueryParameter:
			return fmt.Errorf("%w: operation URL must not contain %s",
				ErrInvalidOperationCallbackURL, CallbackLifecycleIDQueryParameter)
		case CallbackOperationIDQueryParameter:
			if operationSeen {
				return fmt.Errorf("%w: %s must occur exactly once",
					ErrInvalidOperationCallbackURL, CallbackOperationIDQueryParameter)
			}
			if _, parseErr := parseCanonicalCallbackQueryID(
				rawValue, CallbackOperationIDQueryParameter, ErrInvalidOperationCallbackURL,
			); parseErr != nil {
				return parseErr
			}
			operationSeen = true
		}
	}
	return nil
}

// ValidateLifecycleCallbackURL validates an observation-only callback route.
// Current routes carry exactly one canonical UUIDv4 lifecycle_id and no
// operation_id. A legacy route with neither identity remains valid for the
// lifecycle of an adopted workload. Duplicate, mixed, or malformed authority
// is always rejected.
func ValidateLifecycleCallbackURL(callbackURL string) error {
	endpoint, err := callbackurl.ParseEndpoint(callbackURL)
	if err != nil {
		return fmt.Errorf("%w: validate lifecycle callback endpoint: %w", ErrInvalidLifecycleCallbackURL, err)
	}

	lifecycleSeen := false
	for _, part := range strings.Split(endpoint.RawQuery(), "&") {
		rawKey, rawValue, _ := strings.Cut(part, "=")
		key, decodeErr := url.QueryUnescape(rawKey)
		if decodeErr != nil {
			return fmt.Errorf("%w: decode lifecycle callback query key: %w", ErrInvalidLifecycleCallbackURL, decodeErr)
		}

		switch key {
		case CallbackOperationIDQueryParameter:
			return fmt.Errorf("%w: lifecycle URL must not contain %s",
				ErrInvalidLifecycleCallbackURL, CallbackOperationIDQueryParameter)
		case CallbackLifecycleIDQueryParameter:
			if lifecycleSeen {
				return fmt.Errorf("%w: %s must occur exactly once",
					ErrInvalidLifecycleCallbackURL, CallbackLifecycleIDQueryParameter)
			}
			if _, parseErr := parseCanonicalCallbackQueryID(
				rawValue, CallbackLifecycleIDQueryParameter, ErrInvalidLifecycleCallbackURL,
			); parseErr != nil {
				return parseErr
			}
			lifecycleSeen = true
		}
	}
	return nil
}

func deriveLifecycleCallbackQuery(rawQuery string) (string, error) {
	return rewriteCallbackIdentityQuery(
		rawQuery,
		CallbackOperationIDQueryParameter,
		CallbackLifecycleIDQueryParameter,
		"callback_url",
		"callback query key",
	)
}

func deriveOperationCallbackQuery(rawQuery string) (string, error) {
	return rewriteCallbackIdentityQuery(
		rawQuery,
		CallbackLifecycleIDQueryParameter,
		CallbackOperationIDQueryParameter,
		"lifecycle URL",
		"lifecycle callback query key",
	)
}

// rewriteCallbackIdentityQuery swaps one typed callback identity for another
// without parsing and re-encoding unrelated query fields. Callback request
// signatures cover the exact RequestURI, so preserving every other byte is a
// protocol requirement rather than an optimization.
func rewriteCallbackIdentityQuery(
	rawQuery, sourceParameter, targetParameter, sourceDescription, keyDescription string,
) (string, error) {
	if rawQuery == "" {
		return "", nil
	}

	parts := strings.Split(rawQuery, "&")
	rewritten := append([]string(nil), parts...)
	sourceIndex := -1
	sourceID := ""
	for index, part := range parts {
		rawKey, rawValue, _ := strings.Cut(part, "=")
		key, err := url.QueryUnescape(rawKey)
		if err != nil {
			return "", fmt.Errorf("%w: decode %s: %w", ErrInvalidLifecycleCallbackURL, keyDescription, err)
		}

		switch key {
		case targetParameter:
			return "", fmt.Errorf("%w: %s must not contain %s",
				ErrInvalidLifecycleCallbackURL, sourceDescription, targetParameter)
		case sourceParameter:
			if sourceIndex >= 0 {
				return "", fmt.Errorf("%w: %s must occur exactly once",
					ErrInvalidLifecycleCallbackURL, sourceParameter)
			}
			parsedID, parseErr := parseCanonicalCallbackQueryID(
				rawValue, sourceParameter, ErrInvalidLifecycleCallbackURL,
			)
			if parseErr != nil {
				return "", parseErr
			}
			sourceIndex = index
			sourceID = parsedID
		}
	}

	if sourceIndex < 0 {
		return rawQuery, nil
	}
	rewritten[sourceIndex] = targetParameter + "=" + sourceID
	return strings.Join(rewritten, "&"), nil
}

func parseCanonicalCallbackQueryID(rawValue, parameter string, invalidURL error) (string, error) {
	decodedValue, err := url.QueryUnescape(rawValue)
	if err != nil {
		return "", fmt.Errorf("%w: decode %s: %w", invalidURL, parameter, err)
	}
	parsedID, err := uuidv4.Parse(decodedValue, invalidURL)
	if err != nil {
		return "", fmt.Errorf("%w: %s must be a canonical UUIDv4", invalidURL, parameter)
	}
	return parsedID.String(), nil
}

// RestartRequest contains the data needed to restart a lease's containers.
type RestartRequest struct {
	LeaseUUID     string           `json:"lease_uuid"`
	MaintenanceID maintenanceid.ID `json:"maintenance_id"`
	CallbackURL   string           `json:"callback_url"`
	// AdmittedAt is the provider's per-lease admission stamp (RFC 3339, UTC).
	// Every replay of the command sends the same value. Omitted by older
	// providers.
	AdmittedAt time.Time `json:"admitted_at,omitzero"`
}

// UpdateRequest contains the data needed to update a lease to a new manifest.
type UpdateRequest struct {
	LeaseUUID     string           `json:"lease_uuid"`
	MaintenanceID maintenanceid.ID `json:"maintenance_id"`
	CallbackURL   string           `json:"callback_url"`
	Payload       []byte           `json:"payload"`
	// AdmittedAt is the provider's per-lease admission stamp; see RestartRequest.
	AdmittedAt time.Time `json:"admitted_at,omitzero"`
}

// RestoreRequest contains the data needed to restore a soft-deleted lease's
// retained volumes into a NEW lease (ENG-325). FromLeaseUUID identifies the
// original (retained) lease whose data is adopted; LeaseUUID is the new lease
// the data is restored into. Items must match the retained set's shape
// (service-name → summed-quantity).
type RestoreRequest struct {
	LeaseUUID            string      `json:"lease_uuid"`      // NEW lease
	FromLeaseUUID        string      `json:"from_lease_uuid"` // original (retained) lease
	Tenant               string      `json:"tenant"`
	ProviderUUID         string      `json:"provider_uuid"` // when non-empty, cross-checked against the retained record
	Items                []LeaseItem `json:"items"`         // must match the retained set
	CallbackURL          string      `json:"callback_url"`
	LifecycleCallbackURL string      `json:"lifecycle_callback_url,omitempty"`
}

// ErrNotRetained is returned when no retained data exists for the original
// lease (absent, expired, or owned by a different tenant). Distinct from
// ErrNotProvisioned (which concerns live provisions).
var ErrNotRetained = errors.New("no retained data for lease")

// ReleaseStatusActive is the status of the release whose manifest a lease
// currently runs (BACKEND_GUIDE.md, GET /releases/{lease_uuid}).
const ReleaseStatusActive = "active"

// ReleaseInfo describes a single release in the history.
type ReleaseInfo struct {
	Version   int       `json:"version"`
	Image     string    `json:"image"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	// Error (verbose release-failure detail) is intentionally NOT on this
	// tenant-serialized wire type (ENG-508); the curated (Reason, Message) pair
	// replaces it. Operator-only verbose detail stays in the diagnostics store
	// and structured logs (the release store keeps only the curated pair).
	Reason   Reason `json:"reason,omitempty"`
	Message  string `json:"message,omitempty"`
	Manifest []byte `json:"manifest"`
}

// LoadStats is the backend load snapshot fred consumes for least-loaded
// provision routing. It is decoded from the backend's GET /stats response.
// Only the CPU-related fields and DiskWithheld are needed for routing — CPU is
// the binding resource on current configurations, so memory and disk sizes are
// intentionally ignored. Unknown JSON fields in the response are discarded by
// the decoder.
type LoadStats struct {
	TotalCPUCores     float64 `json:"total_cpu_cores"`
	AllocatedCPUCores float64 `json:"allocated_cpu_cores"`
	ActiveContainers  int     `json:"active_containers"`
	// DiskWithheld: the backend currently admits no disk-bearing allocation,
	// because a footprint of unknown size remains on its disk. Routing prefers
	// any candidate that does not withhold disk. Absent (false) from a backend
	// that never withholds disk.
	DiskWithheld bool `json:"disk_withheld,omitempty"`
}

// CPUAllocatedRatio returns the fraction of CPU allocated (allocated/total) and
// ok=true when that ratio is meaningful. ok is false when total capacity is
// unknown or non-positive (e.g., a backend that does not report CPU capacity, or
// a nil snapshot), signaling the caller to treat this backend as having no
// usable load signal.
func (s *LoadStats) CPUAllocatedRatio() (ratio float64, ok bool) {
	if s == nil || s.TotalCPUCores <= 0 {
		return 0, false
	}
	return s.AllocatedCPUCores / s.TotalCPUCores, true
}

// ErrNotProvisioned is returned when a lease is not yet provisioned.
var ErrNotProvisioned = errors.New("lease not provisioned")

// ErrAlreadyProvisioned is returned when attempting to provision an already provisioned lease.
var ErrAlreadyProvisioned = errors.New("lease already provisioned")

// ProvisionStatus represents the status of a provisioned resource.
type ProvisionStatus string

// Provision status constants.
//
// ProvisionStatusFailing marks the window between a container's death being
// detected and the terminal Failed callback being emitted. A Deprovision
// request arriving in this window transitions the lease straight to
// Deprovisioning without ever reaching Failed — preventing a stale Failed
// callback under concurrent ownership transfer.
const (
	ProvisionStatusProvisioning   ProvisionStatus = "provisioning"
	ProvisionStatusReady          ProvisionStatus = "ready"
	ProvisionStatusFailing        ProvisionStatus = "failing"
	ProvisionStatusFailed         ProvisionStatus = "failed"
	ProvisionStatusUnknown        ProvisionStatus = "unknown"
	ProvisionStatusRestarting     ProvisionStatus = "restarting"
	ProvisionStatusUpdating       ProvisionStatus = "updating"
	ProvisionStatusDeprovisioning ProvisionStatus = "deprovisioning"
	// ProvisionStatusRetained is published to the tenant when a closed, expired,
	// or rejected lease is deprovisioned to signal that managed volumes may have
	// been kept under a fred-retained- namespace if retain_on_close is enabled.
	// This is a best-effort hint; the backend may not have retention configured.
	ProvisionStatusRetained ProvisionStatus = "retained"
)

// CallbackStatus represents the status sent in a callback payload.
type CallbackStatus string

// Callback status constants.
const (
	CallbackStatusSuccess       CallbackStatus = "success"
	CallbackStatusFailed        CallbackStatus = "failed"
	CallbackStatusDeprovisioned CallbackStatus = "deprovisioned"
)

// ErrValidation is returned when a provision request fails pre-flight validation
// (e.g., unknown SKU, invalid manifest, disallowed image registry).
var ErrValidation = errors.New("validation error")

// ErrMalformedErrorBody is returned when a backend answers with a client-error
// status whose body is NOT the declared JSON error envelope. fred cannot know
// why the request failed — or even whether the backend, rather than something
// between them, produced the response — so it authors its own message and
// forwards none of the body.
//
// A well-formed envelope carrying an EMPTY "error" is a different case and is
// not this error: it came from the backend and its verdict stands, so the
// status-code sentinel is returned with no detail.
//
// Deliberately NOT wrapping ErrValidation. ErrValidation is the reconciler's
// PERMANENT branch — it rejects a PENDING lease and CLOSES an ACTIVE one
// on-chain (handleProvisionResult) — and a body fred could not parse is no
// evidence that the tenant is at fault.
//
// Scope, stated precisely (ENG-739): this is an operator-introduced
// intermediary being misread as a permanent tenant-side validation failure,
// NOT something a tenant can trigger. No tenant-reachable input produces a
// non-envelope 400 — docker-backend routes every 4xx through its ErrorResponse
// writer. The generic "a proxy 400s the whole hop" scenario is already
// contained by the ENG-356 snapshot gate, which defers every lease of a
// backend whose GET /provisions did not answer; the reachable variant needs a
// SELECTIVE failure (400 on POST /provision while GET /provisions still
// returns valid JSON — a body-inspecting WAF rule).
//
// The Kubernetes apiserver makes the same call for the same shape: an
// admission-webhook response it cannot decode becomes a fixed
// ServiceUnavailable it authored, with the real error kept on the operator
// channel (ErrCallingWebhook.Reason), never returned to the caller.
var ErrMalformedErrorBody = errors.New("backend returned an unrecognized error response")

// ErrDemoteDataExceedsTier is returned when a restore requests a smaller
// disk tier (demote) than the retained volume's measured data footprint, so
// the data would not fit the new cap. A dedicated sentinel (NOT wrapping
// ErrValidation) so the API can map it to 422 distinctly. (ENG-438)
var ErrDemoteDataExceedsTier = errors.New("retained data exceeds the requested smaller tier")

// ErrRestoreRefused is returned when a /restore 4xx body IS the declared
// envelope but carries a "code" discriminator fred does not recognize for that
// status. fred relays the backend's authored message at the status the backend
// chose and states no lease-state fact of its own — an unrecognized code is
// evidence AGAINST "no retained data", not for it.
//
// Deliberately NOT ErrMalformedErrorBody. The envelope was well-formed, so this
// is a business verdict fred could not classify, not an off-contract backend.
// "code" is an OPEN, add-only set (the same policy backend.Reason states), so a
// backend shipping a new discriminator before providerd learns it must not trip
// the circuit breaker for every other tenant on that backend, and must not land
// in fred_backend_malformed_error_body_total — whose runbook remedy ("fix the
// envelope, suspect an intermediary") would send the operator somewhere wrong.
var ErrRestoreRefused = errors.New("backend refused the restore")

// CodeDemoteExceedsTier is the machine-readable error code the docker-backend
// emits (HTTP 422) and the HTTPClient parses to reconstruct
// ErrDemoteDataExceedsTier across the HTTP boundary. 422 is overloaded (a bare
// 422 with no code means ErrNotRetained), so producer and consumer must agree
// on this exact string; defining it once here makes drift a compile error
// rather than a silent misclassification. (ENG-438)
const CodeDemoteExceedsTier = "demote_exceeds_tier"

// CodeAlreadyProvisioned is the machine-readable code the docker-backend emits
// on /restore's 409 to distinguish "already provisioned" from the bare 409
// meaning "invalid state". Defined here for the same reason as
// CodeDemoteExceedsTier: producer and consumer must agree on the exact string,
// and a shared constant makes drift a compile error rather than a silent
// misclassification.
const CodeAlreadyProvisioned = "already_provisioned"

// CodeMaintenanceExpired is the code a backend sends with a 409 when a
// restart or update is older than the lease's retained maintenance history.
// The command was not executed and never will be.
const CodeMaintenanceExpired = "maintenance_expired"

// ErrMaintenanceExpired is the backend refusal CodeMaintenanceExpired names.
var ErrMaintenanceExpired = errors.New("maintenance command is older than the lease's retained history")

// CodeOperationCompletionPending reports a valid earlier callback completion
// occupying the lease FIFO. It is an availability-success diagnostic only:
// callers must preserve the exact unresolved attempt, never settle a refusal.
const CodeOperationCompletionPending = "operation_completion_pending"

// operationCompletionPendingResponse is minted only by the exact transport
// response branch. It deliberately unwraps to no lifecycle/refusal sentinel.
type operationCompletionPendingResponse struct{}

func (*operationCompletionPendingResponse) Error() string {
	return "an earlier operation completion is pending"
}

func isOperationCompletionPendingResponse(err error) bool {
	var pending *operationCompletionPendingResponse
	return errors.As(err, &pending)
}

// CodeInsufficientResources is the contract discriminator for a capacity
// refusal before asynchronous work starts. It establishes response-envelope
// conformance, not cryptographic authorship: backend responses are not HMAC
// authenticated, so deployments still trust the configured transport. A bare
// 503 is deliberately not equivalent because ordinary intermediaries may emit
// one after the backend accepted the request.
const CodeInsufficientResources = "insufficient_resources"

// defaultRequestTimeout bounds a backend request when none is configured.
const defaultRequestTimeout = 30 * time.Second

// minDeprovisionRequestTimeout is the least time a /deprovision request gets,
// whatever timeout the connection was configured with: the backend's response
// budget, plus deprovisionResponseAllowance to write and deliver the answer.
// A shorter timeout would cut off the answer of a close that is still running.
const (
	deprovisionResponseAllowance = 10 * time.Second
	minDeprovisionRequestTimeout = DeprovisionResponseBudget + deprovisionResponseAllowance
)

// CodeCloseDeferred is a 409 answer to /deprovision: the close must wait for
// the lease's other lifecycle work, such as a restore that has not committed.
// Cleanup has not completed, and Fred sends the close again.
const CodeCloseDeferred = "close_deferred"

// CodeInvalidState is a 409 refusal by the lease's state. On /provision it
// disambiguates a provision-state refusal from existing ownership. On
// /deprovision it is a close the lease's state refuses with no wait to report:
// a failed close.
const CodeInvalidState = "invalid_state"

// Validation sub-category sentinels. These wrap ErrValidation so errors.Is(err, ErrValidation)
// still works, while allowing callers to classify the failure without string matching.
var (
	ErrUnknownSKU      = fmt.Errorf("%w: unknown SKU", ErrValidation)
	ErrInvalidManifest = fmt.Errorf("%w: invalid manifest", ErrValidation)
	ErrImageNotAllowed = fmt.Errorf("%w: image not allowed", ErrValidation)
)

// ValidationCode identifies the sub-category of a validation error in HTTP
// responses. Backends include this in 400 JSON bodies so the client can
// reconstruct the correct sentinel error across the HTTP boundary.
type ValidationCode string

// Validation code constants used in HTTP error responses.
const (
	ValidationCodeUnknownSKU      ValidationCode = "unknown_sku"
	ValidationCodeInvalidManifest ValidationCode = "invalid_manifest"
	ValidationCodeImageNotAllowed ValidationCode = "image_not_allowed"
)

// validationCodeErrors is the single source of truth mapping validation codes
// to their sentinel errors. Used by both ClassifyValidationError (server-side,
// error → code) and parseValidationError (client-side, code → error).
var validationCodeErrors = map[ValidationCode]error{
	ValidationCodeUnknownSKU:      ErrUnknownSKU,
	ValidationCodeInvalidManifest: ErrInvalidManifest,
	ValidationCodeImageNotAllowed: ErrImageNotAllowed,
}

// ClassifyValidationError returns the ValidationCode for a validation error.
// Returns "" if the error does not match any known sub-category.
func ClassifyValidationError(err error) ValidationCode {
	for code, sentinel := range validationCodeErrors {
		if errors.Is(err, sentinel) {
			return code
		}
	}
	return ""
}

// ErrInsufficientResources is returned when there are not enough resources
// to fulfill a provision or restore request. On its own this sentinel does not
// prove whether the backend started work because legacy and intermediary 503
// responses also map to it.
var ErrInsufficientResources = errors.New("insufficient resources")

// ErrCapacityRefused is returned only for a contract-conforming error envelope
// whose code is CodeInsufficientResources. It wraps ErrInsufficientResources
// so callers that only map the tenant-facing capacity result remain compatible,
// while lifecycle coordinators can clear an exact durable attempt under the
// configured backend transport's trust boundary.
var ErrCapacityRefused = fmt.Errorf("%w: backend refused the request", ErrInsufficientResources)

// readCapacityError is a transport observation about a read response. It does
// not unwrap to a mutation refusal and cannot settle a durable operation.
type readCapacityError struct {
	detail string
}

func (e *readCapacityError) Error() string {
	return "backend read response capacity exhausted: " + e.detail
}

// IsReadCapacity reports a complete, bounded backend read-capacity response.
// This observation only supports retry guidance; it grants no mutation authority.
func IsReadCapacity(err error) bool {
	var capacity *readCapacityError
	return errors.As(err, &capacity)
}

// ErrInvalidState is returned when an operation is not valid for the current lease state.
var ErrInvalidState = errors.New("invalid state for operation")

// ErrResponseTooLarge is returned when a backend response body exceeds the configured size limit.
var ErrResponseTooLarge = errors.New("response body too large")

// ErrCircuitOpen is returned when the circuit breaker is open.
var ErrCircuitOpen = errors.New("circuit breaker is open")

// ErrBackendFenced means the operator fenced this backend: its client cannot
// reach the network, so the request was neither built nor sent.
var ErrBackendFenced = errors.New("backend is fenced")

// fencedError is a fenced client's refusal. It is returned before any request
// exists, so it always means nothing was sent.
type fencedError struct{ backend string }

func (err *fencedError) Error() string {
	return fmt.Sprintf("backend %q is fenced", err.backend)
}
func (*fencedError) Unwrap() error { return ErrBackendFenced }

// IsFenced reports whether b is a fenced backend's client. It reads the
// client's own construction, the one place the fence lives, so routing,
// reconciliation, and metrics cannot disagree about it.
func IsFenced(b Backend) bool {
	client, ok := b.(*HTTPClient)
	return ok && client != nil && client.wire == nil
}

var (
	// ErrBackendStorageIdentityUnbound means the production client has no
	// durable expected identity and therefore refuses non-bootstrap requests.
	ErrBackendStorageIdentityUnbound = errors.New("backend storage identity is not bound")
	// ErrBackendStorageIdentityMissing means an upgraded backend response did
	// not carry the required identity header.
	ErrBackendStorageIdentityMissing = errors.New("backend response omitted storage identity")
	// ErrBackendStorageIdentityMismatch means a response or request path names
	// storage other than the identity pinned for the configured backend name.
	ErrBackendStorageIdentityMismatch = errors.New("backend storage identity mismatch")
	// ErrBackendUpgradeRequired proves an upgraded-only side-effect path was not
	// dispatched: an older backend returned its route-level 404 without an
	// identity header. Callers may refuse the exact write-ahead attempt.
	ErrBackendUpgradeRequired = errors.New("backend must be upgraded before side effects are enabled")
)

// backendUpgradeRequiredError is private proof that the identity-bound client
// itself observed the upgraded-only route missing before any legacy handler
// could decode or execute the request. The public sentinel remains available
// for compatibility, but an arbitrary transport error that merely wraps that
// sentinel cannot manufacture no-dispatch evidence.
type backendUpgradeRequiredError struct{ backend string }

func (err *backendUpgradeRequiredError) Error() string {
	return fmt.Sprintf("%s: %q", ErrBackendUpgradeRequired, err.backend)
}

func (*backendUpgradeRequiredError) Unwrap() error { return ErrBackendUpgradeRequired }

func isBackendUpgradeRequiredProof(err error) bool {
	var proof *backendUpgradeRequiredError
	return errors.As(err, &proof)
}

// backendStorageIdentityMissingResponseError retains the response class that
// accompanied a missing identity header. ErrBackendStorageIdentityMissing
// remains the public fail-closed sentinel; callers may use the narrow helper
// below to distinguish an unhealthy endpoint from a successful response that
// failed to attest its identity.
type backendStorageIdentityMissingResponseError struct {
	backend    string
	statusCode int
	mode       requestIdentityMode
}

func (err *backendStorageIdentityMissingResponseError) Error() string {
	return fmt.Sprintf(
		"%s: backend %q returned status %d",
		ErrBackendStorageIdentityMissing,
		err.backend,
		err.statusCode,
	)
}

func (*backendStorageIdentityMissingResponseError) Unwrap() error {
	return ErrBackendStorageIdentityMissing
}

// IsBackendStorageIdentityMissingServerError reports whether an
// identity-bound observation received an HTTP 5xx response with no
// storage-identity header at all. Observation-only health probes may treat that
// as transient endpoint unavailability: explicitly empty, duplicate, or
// malformed headers remain contradictions, and side-effect responses always
// return false because this classification cannot prove refusal.
func IsBackendStorageIdentityMissingServerError(err error) bool {
	var responseErr *backendStorageIdentityMissingResponseError
	return errors.As(err, &responseErr) &&
		responseErr.mode == requestIdentityRead &&
		responseErr.statusCode >= http.StatusInternalServerError &&
		responseErr.statusCode <= 599
}

// BackendStorageIdentityResolver supplies the durable identity pinned by the
// placement store. Implementations must be safe for concurrent calls.
type BackendStorageIdentityResolver interface {
	ExpectedBackendStorageIdentity(string) (backendidentity.ID, bool)
}

// isCircuitBreakerError checks if the error is a circuit breaker error
// (either open state or too many requests in half-open state).
func isCircuitBreakerError(err error) bool {
	return errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests)
}

// HTTPClient implements Backend using HTTP calls to a backend service.
type HTTPClient struct {
	name string
	// wire is everything needed to reach the backend. A fenced backend's
	// client has none, and every operation obtains the wire before building a
	// request, so a fenced client cannot construct, sign, or send one.
	wire     *httpWire
	cb       *gobreaker.CircuitBreaker[any]
	identity BackendStorageIdentityResolver

	// One complete inventory walk may run independently of the tenant breaker.
	// The constructor owns the slot; callers cannot select a bypass mode.
	inventorySlot chan struct{}

	// Response body size limits
	maxInfoBytes             int64
	maxProvisionBytes        int64
	maxProvisionsBytes       int64 // bounds a single /provisions PAGE body (not the whole list) since pagination
	maxLookupProvisionsBytes int64
	maxLogsBytes             int64
	maxReleasesBytes         int64
	maxStatsBytes            int64
	maxRetentionsBytes       int64 // bounds a single /retentions PAGE body (not the whole list) since pagination
	provisionsPageLimit      int
	retentionsPageLimit      int

	// Optional Prometheus metrics (nil = skip recording)
	requestDuration *prometheus.HistogramVec
	// requests holds every operation's counters, bound at construction;
	// nil records nothing.
	requests map[requestOperation]RequestCounters
}

// httpWire holds a live backend's address, request key, and HTTP client.
type httpWire struct {
	baseURL    string
	secret     string
	httpClient *http.Client
}

// deprovisionClient is httpClient with a timeout of at least
// minDeprovisionRequestTimeout. It shares httpClient's transport.
func (wire *httpWire) deprovisionClient() *http.Client {
	client := *wire.httpClient
	client.Timeout = max(client.Timeout, minDeprovisionRequestTimeout)
	return &client
}

// connection returns the wire, or the fenced refusal before any request
// exists.
func (c *HTTPClient) connection() (*httpWire, error) {
	if c.wire == nil {
		return nil, &fencedError{backend: c.name}
	}
	return c.wire, nil
}

type requestIdentityMode uint8

const (
	requestIdentityRead requestIdentityMode = iota + 1
	requestIdentityBootstrap
	requestIdentitySideEffect
)

type requestIdentityContext struct {
	expected backendidentity.ID
	mode     requestIdentityMode
}

type requestIdentityContextKey struct{}

// MaxLookupUUIDs caps the number of lease UUIDs accepted by a single
// LookupProvisions call (and the matching server-side filter on
// GET /provisions?lease_uuid=...). Shared across the HTTP client, the
// docker-backend handler, and the Fred-level GetWorkloads handler so a
// future change to the cap stays consistent end-to-end.
const MaxLookupUUIDs = 100

// Default response body size limits (defense-in-depth against buggy/misrouted backends).
const (
	DefaultMaxInfoBytes             int64 = 1 << 20 // 1 MiB — single lease info
	DefaultMaxProvisionBytes        int64 = 1 << 20 // 1 MiB — single provision record
	DefaultMaxProvisionsBytes       int64 = 8 << 20 // 8 MiB — list of all provisions
	DefaultMaxLookupProvisionsBytes int64 = 8 << 20 // 8 MiB — filtered provisions lookup; matches MaxProvisionsBytes because stack leases carry unbounded ServiceImages
	DefaultMaxLogsBytes             int64 = int64(MaxProjectedLogsResponseBytes)
	// MaxStoredReleaseHistoryBytes is the encoded per-lease history contract
	// enforced by the authoritative release journal. Keep this in the parent
	// backend package so both the HTTP boundary and the shared store use one
	// compile-time value without an import cycle.
	MaxStoredReleaseHistoryBytes = 32 << 20
	// MaxProjectedReleasesResponseBytes includes bounded projection headroom.
	// A legacy failed row may omit Reason on disk but gain ReasonUnknown at the
	// backend read boundary, so a valid response is not necessarily byte-smaller
	// than its stored history. Forty-eight MiB safely covers the worst valid
	// status-only history while retaining a finite response-body guard.
	MaxProjectedReleasesResponseBytes       = 48 << 20
	DefaultMaxReleasesBytes           int64 = MaxProjectedReleasesResponseBytes
	DefaultMaxStatsBytes              int64 = 1 << 20 // 1 MiB — load stats snapshot (small JSON)
	DefaultMaxRetentionsBytes         int64 = 1 << 20 // 1 MiB — bounds a single /retentions PAGE (not the whole list) since pagination

	// DefaultProvisionsPageLimit is the page size the client requests on
	// GET /provisions. The server coerces a larger value down to MaxPageLimit.
	DefaultProvisionsPageLimit = 1000

	// DefaultRetentionsPageLimit is the page size the client requests on
	// GET /retentions. The server coerces a larger value down to MaxPageLimit.
	DefaultRetentionsPageLimit = 1000
)

// maxListPages caps a client keyset-pagination loop (ListProvisions,
// ListRetentions) as a fail-closed backstop against a backend that returns an
// unbounded sequence of advancing continue tokens. The strict-increase guard
// catches a stuck token immediately; this only bounds a pathological
// always-advancing server. At the default page sizes this is far beyond any
// real fleet.
const maxListPages = 100_000

// Inventory safety budgets apply to each complete endpoint walk, independently
// of backend page size. Exceeding either fails the whole observation; callers
// must never interpret a truncated inventory as evidence of absence.
const (
	MaxInventoryItems       = 100_000
	MaxInventoryBytes int64 = 128 << 20
)

// HTTPClientOptions tunes resource limits, circuit breaking, and telemetry.
// Connection authority is supplied separately as an opaque ConnectionPolicy.
type HTTPClientOptions struct {
	MaxIdleConns        int // Max idle connections across all hosts (default: 100)
	MaxIdleConnsPerHost int // Max idle connections per host (default: 10)

	// Circuit breaker settings
	CBMaxRequests   uint32        // Max requests in half-open state (default: 1)
	CBInterval      time.Duration // Interval to clear counts in closed state (default: 0, never clear)
	CBTimeout       time.Duration // Time to wait before transitioning from open to half-open (default: 60s)
	CBFailureThresh uint32        // Number of failures to trip the breaker (default: 5)

	// Response body size limits (0 = use default). Defense-in-depth caps to prevent
	// a buggy or misrouted backend from pressuring memory with unbounded responses.
	MaxInfoBytes             int64 // GetInfo response limit (default: 1 MiB)
	MaxProvisionBytes        int64 // GetProvision response limit (default: 1 MiB)
	MaxProvisionsBytes       int64 // ListProvisions response limit (default: 8 MiB)
	MaxLookupProvisionsBytes int64 // LookupProvisions response limit (default: 8 MiB)
	MaxLogsBytes             int64 // GetLogs encoded response limit (default: MaxProjectedLogsResponseBytes)
	MaxReleasesBytes         int64 // GetReleases response limit (default: 48 MiB projected response)
	MaxStatsBytes            int64 // GetLoadStats response limit (default: 1 MiB)
	MaxRetentionsBytes       int64 // /retentions per-page response limit (default: 1 MiB)
	ProvisionsPageLimit      int   // /provisions page size requested by the client (default: 1000)
	RetentionsPageLimit      int   // /retentions page size requested by the client (default: 1000)

	// Optional Prometheus metrics. When nil, metric recording is skipped.
	// This prevents binaries that don't use these metrics (e.g., docker-backend)
	// from registering phantom fred-level metrics via transitive imports.
	RequestDuration *prometheus.HistogramVec // labels: backend, operation, status
	// RequestCounters binds fred_backend_requests_total (by status) and
	// fred_backend_malformed_error_body_total for one operation. The client
	// binds every operation it sends when it is built, so each series exists
	// at 0 before the first request; a backend contributing to the malformed
	// counter is off-contract (BACKEND_GUIDE.md) and its tenants are getting a
	// generic message in place of a real diagnostic.
	RequestCounters     RequestCounterBinder
	CircuitBreakerState *prometheus.GaugeVec // labels: backend
	// Fenced is set once at construction: 1 for a fenced backend's client,
	// 0 otherwise. It is the operator's signal to silence that backend's
	// availability alerts, and it cannot disagree with the client itself.
	Fenced *prometheus.GaugeVec // labels: backend
}

// positiveOr returns v if v > 0, otherwise returns fallback.
// Used to normalize response size limits so that zero and negative
// config values are treated as "use default".
func positiveOr(v, fallback int64) int64 {
	if v > 0 {
		return v
	}
	return fallback
}

// newHTTPClient constructs the transport implementation without attaching a
// durable storage-identity resolver. Keep it private: the resulting method set
// includes every backend side effect, so returning it to bootstrap inventory
// code would make mutation authority available by accident.
func newHTTPClient(policy ConnectionPolicy, cfg HTTPClientOptions) *HTTPClient {
	connection := policy.state

	// Circuit breaker defaults
	cbMaxRequests := cmp.Or(cfg.CBMaxRequests, uint32(1))
	cbTimeout := cmp.Or(cfg.CBTimeout, 60*time.Second)
	cbFailureThresh := cmp.Or(cfg.CBFailureThresh, uint32(5))

	// Create circuit breaker
	cb := gobreaker.NewCircuitBreaker[any](gobreaker.Settings{
		Name:        connection.name,
		MaxRequests: cbMaxRequests,
		Interval:    cfg.CBInterval, // 0 = don't clear counts
		Timeout:     cbTimeout,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			return counts.ConsecutiveFailures >= cbFailureThresh
		},
		IsExcluded: func(err error) bool {
			_, abandoned := err.(*callerAbandonedError) //nolint:errorlint // Only this invocation's direct marker grants exclusion.
			return abandoned
		},
		IsSuccessful: func(err error) bool {
			// These errors represent client-side or capacity conditions, not backend
			// health failures. They should NOT count toward the circuit breaker
			// failure threshold:
			//   - ErrNotProvisioned: 404 from GetInfo/GetProvision/GetLogs (valid "not found")
			//   - ErrValidation: 400 from Provision/Update (permanent client error)
			//   - ErrInsufficientResources: 503 from Provision (backend at capacity, not unhealthy)
			//   - readCapacityError: exact read-capacity envelope; retry pressure does
			//     not make the backend unhealthy or grant mutation refusal authority.
			//   - ErrAlreadyProvisioned: 409 from Provision (breaker-exempt conflict;
			//     not ownership proof until authoritative inventory validates it)
			//   - ErrInvalidState: 409 from Restart/Update, coded 409 from Deprovision
			//     (wrong lease state for operation)
			//   - ErrMaintenanceExpired: coded 409 from Restart/Update (the command is
			//     older than the lease's retained history; a business refusal, so a
			//     burst of replays after a provider restore cannot open the breaker)
			//   - ErrNotRetained: 422 from Restore (no retained data — benign client condition)
			//   - ErrDemoteDataExceedsTier: 422 (code=demote_exceeds_tier) from Restore — data exceeds the tier cap, a permanent client error, not a backend failure
			//   - ErrRestoreRefused: a well-formed Restore refusal whose code fred does not know.
			//     Belongs here with the other contract-conforming refusals: the envelope was
			//     valid, so this is a business outcome, and "code" is an open add-only set — a
			//     backend that ships a new discriminator before providerd learns it must not
			//     open the breaker.
			// ErrMalformedErrorBody is deliberately ABSENT from this list, unlike every
			// other 4xx above: a body fred cannot parse is not an expected business
			// outcome, it is a backend that is off-contract. Counting it makes the
			// failure self-limiting — five consecutive ones trip the breaker and the
			// backend degrades into the ErrCircuitOpen arm, which is already transient
			// everywhere — instead of retrying an unparseable answer forever. No tenant
			// input can reach this against a compliant backend (docker-backend routes
			// every 4xx through its ErrorResponse writer), so it is not a lever a tenant
			// can pull to open the breaker on other tenants. (ENG-739)
			return err == nil ||
				errors.Is(err, ErrNotProvisioned) ||
				errors.Is(err, ErrValidation) ||
				errors.Is(err, ErrInsufficientResources) ||
				IsReadCapacity(err) ||
				isOperationCompletionPendingResponse(err) ||
				isLifecyclePendingResponse(err) ||
				errors.Is(err, ErrAlreadyProvisioned) ||
				errors.Is(err, ErrInvalidState) ||
				errors.Is(err, ErrMaintenanceExpired) ||
				errors.Is(err, ErrNotRetained) ||
				errors.Is(err, ErrDemoteDataExceedsTier) ||
				errors.Is(err, ErrRestoreRefused) ||
				errors.Is(err, ErrBackendStorageIdentityUnbound) ||
				errors.Is(err, ErrBackendUpgradeRequired)
		},
		OnStateChange: func(name string, from gobreaker.State, to gobreaker.State) {
			slog.Warn("circuit breaker state change",
				"backend", name,
				"from", from.String(),
				"to", to.String(),
			)
			if cfg.CircuitBreakerState != nil {
				cfg.CircuitBreakerState.WithLabelValues(name).Set(float64(to))
			}
		},
	})

	if cfg.Fenced != nil {
		fenced := 0.0
		if connection.live == nil {
			fenced = 1
		}
		cfg.Fenced.WithLabelValues(connection.name).Set(fenced)
	}

	// Guard the page size: a zero OR negative page limit falls back to the
	// default. cmp.Or (used above for the other defaults) only replaces zero, so a
	// negative would be sent as limit=-N and rejected by the server each tick.
	pageLimit := cfg.ProvisionsPageLimit
	if pageLimit <= 0 {
		pageLimit = DefaultProvisionsPageLimit
	}
	retentionsPageLimit := cfg.RetentionsPageLimit
	if retentionsPageLimit <= 0 {
		retentionsPageLimit = DefaultRetentionsPageLimit
	}

	return &HTTPClient{
		name:                     connection.name,
		wire:                     newHTTPWire(connection.live, cfg),
		cb:                       cb,
		inventorySlot:            make(chan struct{}, 1),
		maxInfoBytes:             positiveOr(cfg.MaxInfoBytes, DefaultMaxInfoBytes),
		maxProvisionBytes:        positiveOr(cfg.MaxProvisionBytes, DefaultMaxProvisionBytes),
		maxProvisionsBytes:       positiveOr(cfg.MaxProvisionsBytes, DefaultMaxProvisionsBytes),
		maxLookupProvisionsBytes: positiveOr(cfg.MaxLookupProvisionsBytes, DefaultMaxLookupProvisionsBytes),
		maxLogsBytes:             min(positiveOr(cfg.MaxLogsBytes, DefaultMaxLogsBytes), DefaultMaxLogsBytes),
		maxReleasesBytes:         positiveOr(cfg.MaxReleasesBytes, DefaultMaxReleasesBytes),
		maxStatsBytes:            positiveOr(cfg.MaxStatsBytes, DefaultMaxStatsBytes),
		maxRetentionsBytes:       positiveOr(cfg.MaxRetentionsBytes, DefaultMaxRetentionsBytes),
		provisionsPageLimit:      pageLimit,
		retentionsPageLimit:      retentionsPageLimit,
		requestDuration:          cfg.RequestDuration,
		requests:                 bindRequestCounters(cfg.RequestCounters, connection.name),
	}
}

// newHTTPWire builds a live backend's HTTP client. A fenced policy has no live
// connection, so its client gets no wire at all.
func newHTTPWire(live *liveConnection, cfg HTTPClientOptions) *httpWire {
	if live == nil {
		return nil
	}
	transport := &http.Transport{
		MaxIdleConns:        cmp.Or(cfg.MaxIdleConns, 100),
		MaxIdleConnsPerHost: cmp.Or(cfg.MaxIdleConnsPerHost, 10), // Higher than default (2)
		IdleConnTimeout:     90 * time.Second,
	}
	// Each client owns its transport configuration; immutable trust material
	// remains private to the policy. No nil/default TLS path is exposed.
	// The backend hop keeps its existing HTTP/1.1 transport behavior.
	transport.TLSClientConfig = live.tlsConfig.Clone()
	return &httpWire{
		baseURL: live.baseURL,
		secret:  live.secret,
		httpClient: &http.Client{
			Timeout:   cmp.Or(live.timeout, defaultRequestTimeout),
			Transport: transport,
			// HMAC and storage authority are bound to the original RequestURI.
			// Following a redirect could replay a POST body onto an unsigned legacy
			// path or another host, so every backend redirect is returned untouched.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// BootstrapInventoryClient is the complete read-only inventory capability
// required while a stopped/prepared placement database has not yet supplied a
// backend storage identity. Its method set deliberately excludes every backend
// mutation.
type BootstrapInventoryClient interface {
	Name() string
	ListProvisionsWithIdentity(context.Context) ([]ProvisionInfo, backendidentity.ID, error)
	ListRetentionsWithIdentity(context.Context) ([]RetainedLease, backendidentity.ID, error)
}

// bootstrapInventoryClient uses composition rather than embedding so neither
// the concrete HTTPClient nor its side-effect methods leak through the narrow
// bootstrap capability.
type bootstrapInventoryClient struct {
	client *HTTPClient
}

var _ BootstrapInventoryClient = bootstrapInventoryClient{}

// NewBootstrapInventoryClient constructs the only unbound production client.
// It can collect identity-bearing inventory but cannot express a mutation.
func NewBootstrapInventoryClient(policy ConnectionPolicy, cfg HTTPClientOptions) (BootstrapInventoryClient, error) {
	if !policy.valid() {
		return nil, errors.New("backend connection policy is required")
	}
	return bootstrapInventoryClient{client: newHTTPClient(policy, cfg)}, nil
}

func (c bootstrapInventoryClient) Name() string {
	return c.client.Name()
}

func (c bootstrapInventoryClient) ListProvisionsWithIdentity(
	ctx context.Context,
) ([]ProvisionInfo, backendidentity.ID, error) {
	return c.client.ListProvisionsWithIdentity(ctx)
}

func (c bootstrapInventoryClient) ListRetentionsWithIdentity(
	ctx context.Context,
) ([]RetainedLease, backendidentity.ID, error) {
	return c.client.ListRetentionsWithIdentity(ctx)
}

// ProbeStorageIdentity asks one backend which storage it serves, with a single
// one-row inventory request. It reads only the identity response header, which
// a backend sets on every response once its storage identity verifies, so a
// backend whose inventory is failing still answers. The answer grants no
// authority: the offline retirement tool uses it only to refuse retiring a
// backend that still serves its pinned storage.
func ProbeStorageIdentity(ctx context.Context, policy ConnectionPolicy) (backendidentity.ID, error) {
	if !policy.valid() {
		return backendidentity.ID{}, errors.New("backend connection policy is required")
	}
	c := newHTTPClient(policy, HTTPClientOptions{})
	wire, err := c.connection()
	if err != nil {
		return backendidentity.ID{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, wire.httpClient.Timeout)
	defer cancel()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, wire.baseURL+"/provisions?limit=1", nil)
	if err != nil {
		return backendidentity.ID{}, fmt.Errorf("create request: %w", err)
	}
	if err := c.prepareRequest(wire, httpReq, nil, requestIdentityBootstrap); err != nil {
		return backendidentity.ID{}, err
	}
	resp, err := c.do(wire, httpReq)
	if err != nil {
		return backendidentity.ID{}, fmt.Errorf("probe storage identity: %w", err)
	}
	defer discardAndCloseResponse(resp)
	return responseStorageIdentity(resp)
}

// NewIdentityBoundHTTPClient creates the production client. It refuses every
// non-inventory request until the placement store has pinned this configured
// name to an immutable backend storage identity. Side effects use upgraded-only
// identity paths, so an old/reverted backend returns 404 before decoding or
// executing the request rather than merely ignoring a new query parameter. A
// strong HMAC secret and the shared TLS policy are required at construction.
func NewIdentityBoundHTTPClient(
	policy ConnectionPolicy,
	cfg HTTPClientOptions,
	resolver BackendStorageIdentityResolver,
) (*HTTPClient, error) {
	if !policy.valid() {
		return nil, errors.New("backend connection policy is required")
	}
	if util.IsNilInterface(resolver) {
		return nil, errors.New("backend storage identity resolver is required")
	}
	client := newHTTPClient(policy, cfg)
	client.identity = resolver
	return client, nil
}

func (c *HTTPClient) prepareRequest(
	wire *httpWire,
	req *http.Request,
	body []byte,
	mode requestIdentityMode,
) error {
	if c.identity == nil {
		signRequest(wire, req, body)
		return nil
	}
	expected, bound := c.identity.ExpectedBackendStorageIdentity(c.name)
	if !bound || !expected.Valid() {
		if mode != requestIdentityBootstrap {
			return fmt.Errorf("%w: %q", ErrBackendStorageIdentityUnbound, c.name)
		}
		expected = backendidentity.ID{}
	}
	if mode == requestIdentitySideEffect {
		path, err := backendidentity.BoundPath(expected, req.URL.Path)
		if err != nil {
			return fmt.Errorf("bind backend side-effect path: %w", err)
		}
		req.URL.Path = path
		req.URL.RawPath = ""
	}
	if expected.Valid() {
		query := req.URL.Query()
		query.Set(backendidentity.QueryParameter, expected.String())
		req.URL.RawQuery = query.Encode()
	}
	ctx := context.WithValue(req.Context(), requestIdentityContextKey{}, requestIdentityContext{
		expected: expected,
		mode:     mode,
	})
	*req = *req.WithContext(ctx)
	signRequest(wire, req, body)
	return nil
}

func (c *HTTPClient) do(wire *httpWire, req *http.Request) (*http.Response, error) {
	return c.send(wire.httpClient, req)
}

// doDeprovision is do for /deprovision, whose timeout is never shorter than
// the backend's answer budget plus delivery.
func (c *HTTPClient) doDeprovision(wire *httpWire, req *http.Request) (*http.Response, error) {
	return c.send(wire.deprovisionClient(), req)
}

func (c *HTTPClient) send(client *http.Client, req *http.Request) (*http.Response, error) {
	resp, err := client.Do(req)
	if err != nil || c.identity == nil {
		return resp, err
	}
	identityContext, ok := req.Context().Value(requestIdentityContextKey{}).(requestIdentityContext)
	if !ok {
		if resp != nil {
			discardAndCloseResponse(resp)
		}
		return nil, errors.New("identity-bound backend request was not prepared")
	}
	values := resp.Header.Values(backendidentity.ResponseHeader)
	if len(values) == 0 {
		if identityContext.mode == requestIdentitySideEffect &&
			resp.StatusCode == http.StatusNotFound {
			discardAndCloseResponse(resp)
			return nil, &backendUpgradeRequiredError{backend: c.name}
		}
		missingErr := &backendStorageIdentityMissingResponseError{
			backend:    c.name,
			statusCode: resp.StatusCode,
			mode:       identityContext.mode,
		}
		discardAndCloseResponse(resp)
		return nil, missingErr
	}
	if len(values) != 1 || values[0] == "" {
		discardAndCloseResponse(resp)
		return nil, fmt.Errorf(
			"%w: backend %q returned an empty or duplicate identity header",
			ErrBackendStorageIdentityMissing,
			c.name,
		)
	}
	observed, parseErr := backendidentity.Parse(values[0])
	if parseErr != nil {
		discardAndCloseResponse(resp)
		return nil, fmt.Errorf("%w: backend %q returned %q: %w",
			ErrBackendStorageIdentityMismatch, c.name, values[0], parseErr)
	}
	if identityContext.expected.Valid() && observed != identityContext.expected {
		discardAndCloseResponse(resp)
		return nil, fmt.Errorf("%w: backend %q returned %s, expected %s",
			ErrBackendStorageIdentityMismatch, c.name, observed, identityContext.expected)
	}
	return resp, nil
}

func discardAndCloseResponse(resp *http.Response) {
	if resp == nil || resp.Body == nil {
		return
	}
	drainResponseBody(resp.Body)
	_ = resp.Body.Close()
}

// maxResponseDrainBytes bounds the best-effort work spent making a backend
// connection reusable after the caller has all protocol-relevant bytes. A
// backend response is an untrusted stream: draining it to EOF would otherwise
// let a peer keep one worker reading arbitrary data until the request deadline.
const maxResponseDrainBytes int64 = 64 << 10

func drainResponseBody(body io.Reader) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxResponseDrainBytes))
}

func responseStorageIdentity(resp *http.Response) (backendidentity.ID, error) {
	if resp == nil {
		return backendidentity.ID{}, ErrBackendStorageIdentityMissing
	}
	values := resp.Header.Values(backendidentity.ResponseHeader)
	if len(values) != 1 {
		return backendidentity.ID{}, ErrBackendStorageIdentityMissing
	}
	return backendidentity.Parse(values[0])
}

// Name returns the backend's configured name.
func (c *HTTPClient) Name() string {
	return c.name
}

// recordMetrics records request duration and count for a backend operation.
// No-op when metrics are not configured.
func (c *HTTPClient) recordMetrics(operation requestOperation, start time.Time, err error) {
	if c.requestDuration == nil && c.requests == nil {
		return
	}
	status := "success"
	switch {
	case errors.Is(err, ErrBackendFenced):
		status = "fenced"
	case isLifecyclePendingResponse(err):
		status = "pending"
	case err != nil:
		status = "error"
	}
	if c.requestDuration != nil {
		c.requestDuration.WithLabelValues(c.name, operation.name, status).Observe(time.Since(start).Seconds())
	}
	if counters, ok := c.requests[operation]; ok {
		counters.statusCounter(status).Inc()
	}
}

const maxBackendErrorBytes = 4 << 10

// readErrorBodyBytes preserves one overflow byte so an oversized stream cannot
// become a valid refusal after truncation. The common envelope decoder rejects
// overflow before interpreting any field. A bounded remainder is drained for
// connection reuse; a read failure remains an unparseable diagnostic.
func readErrorBodyBytes(resp *http.Response) []byte {
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBackendErrorBytes+1))
	drainResponseBody(resp.Body)
	if err != nil {
		return []byte(fmt.Sprintf("<body read error: %v>", err))
	}
	return body
}

// readErrorBody reads the response body as a string (convenience wrapper).
func readErrorBody(resp *http.Response) string {
	return string(readErrorBodyBytes(resp))
}

// decodeJSONLimited reads at most limit bytes from r, then JSON-unmarshals into dst.
// Returns ErrResponseTooLarge if the body exceeds limit. A bounded remainder
// is drained for connection reuse without trusting the backend to reach EOF.
func decodeJSONLimited(r io.ReadCloser, limit int64, dst any) error {
	_, err := decodeJSONMeasured(r, limit, dst)
	return err
}

// decodeJSONMeasured retains the complete wire size, including JSON whitespace,
// so pagination cannot discard each page's contribution to the total budget.
func decodeJSONMeasured(r io.ReadCloser, limit int64, dst any) (int64, error) {
	lr := io.LimitReader(r, limit+1)
	body, err := io.ReadAll(lr)
	drainResponseBody(r)
	if err != nil {
		return 0, fmt.Errorf("read response body: %w", err)
	}
	if int64(len(body)) > limit {
		return 0, fmt.Errorf("%w: %d bytes exceeds %d byte limit", ErrResponseTooLarge, len(body), limit)
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return 0, fmt.Errorf("decode response: %w", err)
	}
	return int64(len(body)), nil
}

// parseValidationError parses a 400 response body and returns an error
// wrapping the appropriate validation sentinel. If the body contains a
// validation_code field, the corresponding sub-category sentinel is used
// (ErrUnknownSKU, ErrInvalidManifest, ErrImageNotAllowed). Otherwise
// falls back to the generic ErrValidation.
//
// A body that is not the declared envelope yields ErrMalformedErrorBody —
// never the raw bytes. fred is the trust boundary in front of untrusted
// tenants, so it authors what crosses; text a backend put in a declared field
// crosses only because BACKEND_GUIDE.md places a curation duty on whoever
// wrote it, and bytes fred could not parse carry no such duty. The unparsed
// body is recorded on the operator channel by noteMalformedErrorBody.
func (c *HTTPClient) parseValidationError(body []byte, operation requestOperation) error {
	resp, err := c.decodeErrorEnvelope(body, operation)
	if err != nil {
		return err
	}
	if resp.Error == "" {
		// Parsing is NOT the test — carrying the required field is.
		// `null`, `{}` and a foreign shape like {"message":"proxy error"} all
		// unmarshal cleanly into this struct and leave Error empty, and a proxy
		// emitting JSON under a different key is an ordinary thing to meet. Any
		// of them would otherwise land on ErrValidation, which is permanent and
		// terminates the lease on-chain — precisely the hole this change exists
		// to close. BACKEND_GUIDE.md declares "error" REQUIRED on every non-2xx,
		// so its absence is a contract violation, not a terse backend.
		return c.noteMalformedErrorBody(body, operation, `envelope is missing the required "error" field`)
	}

	if sentinel, ok := validationCodeErrors[resp.ValidationCode]; ok {
		return detailOr(sentinel, resp.Error)
	}
	return detailOr(ErrValidation, resp.Error)
}

// parseErrorCode extracts the omitempty "code" discriminator from an error
// response body. Used to disambiguate overloaded status codes — e.g. Restore's
// 409, shared by ErrInvalidState (no code) and ErrAlreadyProvisioned
// (code="already_provisioned").
//
// Three outcomes, and the distinction between the last two matters:
//
// Exactly one body is exempt from the envelope, and it is the EMPTY one.
// BACKEND_GUIDE.md specifies a bare 422 as "no retained data" precisely so a
// backend WITHOUT retention support can answer with nothing at all, so the
// status code alone carries that verdict. Everything else must be the
// envelope, held to the SAME standard as parseValidationError — syntax and
// the required "error" field:
//
//   - unparseable (HTML, truncated JSON) → ErrMalformedErrorBody
//   - parses but omits "error" (`null`, `{}`, a proxy's `{"message": ...}`,
//     even `{"code": "..."}`) → ErrMalformedErrorBody
//
// Both used to collapse into "no code", which is how an intermediary's 422
// became ErrNotRetained and told the tenant "no retained data found for that
// lease" — fred stating a lease-state fact it had no basis for, while
// bypassing the metric, the breaker and the 502. A JSON error page is at least
// as common as an HTML one, so checking syntax alone left the larger half of
// that hole open. "Bare" means no body, not "any body fred could not read".
//
// A valid envelope with no "code" is a different thing and stays legal: code
// is omitempty by contract, so its absence selects the bare-status sentinel.
// The trade is deliberate — a body carrying a good discriminator but no
// "error" is refused rather than salvaged, because one rule for the whole
// envelope is worth more than rescuing that field, and two nearly-identical
// parsers holding it to different standards is what produced this bug class.
//
// msg is returned only when it came out of the envelope's declared "error"
// field; the raw bytes never leave this function.
func (c *HTTPClient) parseErrorCode(body []byte, operation requestOperation) (code, msg string, err error) {
	resp, err := c.decodeErrorEnvelope(body, operation)
	if err != nil {
		return "", "", err
	}
	return resp.Code, resp.Error, nil
}

// backendErrorEnvelope is decoded once at the transport boundary. Only an
// exact, bounded envelope may select a refusal classification; an actually
// empty body retains the documented bare-status compatibility.
type backendErrorEnvelope struct {
	Error          string         `json:"error"`
	Code           string         `json:"code,omitempty"`
	ValidationCode ValidationCode `json:"validation_code,omitempty"`
}

// maintenanceExpiredEnvelope recognizes only one exact, bounded expiry
// envelope. It records nothing about other bodies: a 409 that is not exactly
// this refusal keeps its invalid-state meaning.
func maintenanceExpiredEnvelope(body []byte) (string, bool) {
	var envelope backendErrorEnvelope
	if err := strictjson.DecodeObject(body, maxBackendErrorBytes, &envelope); err != nil {
		return "", false
	}
	return envelope.Error, envelope.Error != "" && envelope.Code == CodeMaintenanceExpired &&
		envelope.ValidationCode == ""
}

func (c *HTTPClient) decodeErrorEnvelope(body []byte, operation requestOperation) (backendErrorEnvelope, error) {
	if len(body) == 0 {
		return backendErrorEnvelope{}, nil
	}
	var envelope backendErrorEnvelope
	if err := strictjson.DecodeObject(body, maxBackendErrorBytes, &envelope); err != nil {
		return backendErrorEnvelope{}, c.noteMalformedErrorBody(body, operation, "body is not one bounded, exact JSON error envelope")
	}
	if envelope.Error == "" {
		return backendErrorEnvelope{}, c.noteMalformedErrorBody(body, operation, `envelope is missing the required "error" field`)
	}
	return envelope, nil
}

// parseCapacityError distinguishes a contract-conforming refusal from an
// unvalidated 503. The declared envelope plus shared code is sufficient under
// the configured transport's trust boundary; it is not response authentication.
// Empty, malformed, legacy, and unknown-code responses retain their conservative
// classifications.
func (c *HTTPClient) parseCapacityError(body []byte, operation requestOperation) error {
	code, msg, err := c.parseErrorCode(body, operation)
	if err != nil {
		return err
	}
	return c.capacityError(code, msg, operation)
}

func (c *HTTPClient) capacityError(code, msg string, operation requestOperation) error {
	if code == CodeInsufficientResources {
		return detailOr(ErrCapacityRefused, msg)
	}
	if code != "" {
		c.noteUnrecognizedErrorCode(operation, http.StatusServiceUnavailable, code)
	}
	return detailOr(ErrInsufficientResources, msg)
}

// detailOr returns sentinel decorated with detail, or the bare sentinel when
// the backend supplied no detail. Keeps an empty detail from rendering as an
// empty tenant-facing message.
func detailOr(sentinel error, detail string) error {
	if detail == "" {
		return sentinel
	}
	return withDetail(sentinel, detail)
}

// noteUnrecognizedErrorCode records an envelope carrying a "code" fred does not
// know for that status. Operator channel only, and deliberately NOT counted in
// fred_backend_malformed_error_body_total: that counter means "the body was not
// the declared envelope" and its runbook entry sends the operator to fix the
// envelope or hunt an intermediary. Neither is the remedy here, which is to
// upgrade providerd or fix a producer emitting a code valid for another status.
func (c *HTTPClient) noteUnrecognizedErrorCode(operation requestOperation, status int, code string) {
	slog.Warn("backend error envelope carried an unrecognized code for this status",
		"backend", c.name,
		"operation", operation.name,
		"status", status,
		"code", code,
	)
}

// noteMalformedErrorBody records an off-contract error body on the OPERATOR
// channel — log plus counter — and returns the sentinel fred surfaces instead.
// This is the CWE-209 split the ENG-508 fix established for the async path:
// the detail is relocated to where operators can read it, not deleted.
func (c *HTTPClient) noteMalformedErrorBody(body []byte, operation requestOperation, why string) error {
	if counters, ok := c.requests[operation]; ok {
		counters.MalformedErrorBody.Inc()
	}
	slog.Warn("backend returned a malformed error body; withholding it from the tenant",
		"backend", c.name,
		"operation", operation.name,
		"why", why,
		"body", string(body),
	)
	return ErrMalformedErrorBody
}

// signRequest adds an HMAC-SHA256 signature header to the request.
// If no secret is configured, this is a no-op for transport test fixtures.
// Both production factories reject that state, so
// mutation-capable production clients cannot reach this compatibility branch.
func signRequest(wire *httpWire, req *http.Request, body []byte) {
	if wire.secret == "" {
		return
	}
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.SignRequest(wire.secret, req, body))
}

// doGet executes a GET request through the circuit breaker, decoding the
// JSON response as T. It handles 404→ErrNotProvisioned and enforces a
// response size limit.
func doGet[T any](c *HTTPClient, ctx context.Context, metric requestOperation, path string, maxBytes int64) (_ *T, err error) {
	return doGetDecoded(c, ctx, metric, path, maxBytes, func(r io.ReadCloser, limit int64) (*T, error) {
		var v T
		if err := decodeJSONLimited(r, limit, &v); err != nil {
			return nil, err
		}
		return &v, nil
	})
}

func doGetDecoded[T any](c *HTTPClient, ctx context.Context, metric requestOperation, path string, maxBytes int64, decode func(io.ReadCloser, int64) (*T, error)) (_ *T, err error) {
	start := time.Now()
	defer func() { c.recordMetrics(metric, start, err) }()

	wire, err := c.connection()
	if err != nil {
		return nil, err
	}
	result, cbErr := c.execute(ctx, func() (any, error) {
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, wire.baseURL+path, nil)
		if err != nil {
			return nil, fmt.Errorf("create request: %w", err)
		}
		if err := c.prepareRequest(wire, httpReq, nil, requestIdentityRead); err != nil {
			return nil, err
		}

		resp, err := c.do(wire, httpReq)
		if err != nil {
			return nil, fmt.Errorf("%s request failed: %w", metric, err)
		}
		defer func() { _ = resp.Body.Close() }()

		if resp.StatusCode == http.StatusNotFound {
			return nil, ErrNotProvisioned
		}
		if resp.StatusCode == http.StatusServiceUnavailable {
			envelope, err := c.decodeErrorEnvelope(readErrorBodyBytes(resp), metric)
			if err != nil {
				return nil, err
			}
			if envelope.Code == CodeInsufficientResources {
				return nil, &readCapacityError{detail: envelope.Error}
			}
			return nil, fmt.Errorf("%s failed with status %d: %s", metric, resp.StatusCode, envelope.Error)
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("%s failed with status %d: %s", metric, resp.StatusCode, readErrorBody(resp))
		}

		v, err := decode(resp.Body, maxBytes)
		if err != nil {
			return nil, fmt.Errorf("decode %s response: %w", metric, err)
		}
		return v, nil
	})

	if isCircuitBreakerError(cbErr) {
		return nil, ErrCircuitOpen
	}
	if cbErr != nil {
		return nil, cbErr
	}
	v, ok := result.(*T)
	if !ok {
		return nil, fmt.Errorf("%s: unexpected result type %T", metric, result)
	}
	return v, nil
}

// Provision sends a provision request to the backend while preserving the
// legacy Backend surface. Placement settlement uses InvokeProvision so causal
// transport evidence is not flattened back into an arbitrary error tree.
func (c *HTTPClient) Provision(ctx context.Context, req ProvisionRequest) error {
	return c.provisionCall(ctx, req).Err()
}

// provisionCall executes one request and mints its causal outcome at the exact
// transport branch that observed it.
func (c *HTTPClient) provisionCall(
	ctx context.Context,
	req ProvisionRequest,
) (outcome ProvisionCallOutcome) {
	start := time.Now()
	defer func() { c.recordMetrics(requestProvision, start, outcome.Err()) }()

	wire, err := c.connection()
	if err != nil {
		return notDispatchedProvisionCall(err)
	}
	body, err := json.Marshal(req)
	if err != nil {
		return notDispatchedProvisionCall(fmt.Errorf("marshal provision request: %w", err))
	}

	var observed ProvisionCallOutcome
	_, cbErr := c.execute(ctx, func() (any, error) {
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, wire.baseURL+"/provision", bytes.NewReader(body))
		if err != nil {
			callErr := fmt.Errorf("create request: %w", err)
			observed = notDispatchedProvisionCall(callErr)
			return nil, callErr
		}
		httpReq.Header.Set("Content-Type", "application/json")
		if err := c.prepareRequest(wire, httpReq, body, requestIdentitySideEffect); err != nil {
			observed = notDispatchedProvisionCall(err)
			return nil, err
		}

		resp, err := c.do(wire, httpReq)
		if err != nil {
			callErr := fmt.Errorf("provision request failed: %w", err)
			if isBackendUpgradeRequiredProof(err) {
				observed = notDispatchedProvisionCall(callErr)
			} else {
				observed = ambiguousProvisionCall(callErr)
			}
			return nil, callErr
		}
		defer func() { _ = resp.Body.Close() }()

		if resp.StatusCode != http.StatusAccepted {
			// Map well-known status codes to sentinel errors so the circuit
			// breaker and callers can distinguish them from backend failures.
			switch resp.StatusCode {
			case http.StatusBadRequest:
				// 400: validation error — permanent, won't succeed on retry.
				callErr := c.parseValidationError(readErrorBodyBytes(resp), requestProvision)
				if errors.Is(callErr, ErrValidation) {
					observed = refusedProvisionCall(callErr, ProvisionRefusalValidation)
				} else {
					observed = ambiguousProvisionCall(callErr)
				}
				return nil, callErr
			case http.StatusConflict:
				// 409: the backend reports a conflict. Callers must validate it
				// against authoritative inventory before treating it as ownership.
				code, msg, parseErr := c.parseErrorCode(readErrorBodyBytes(resp), requestProvision)
				if parseErr != nil {
					observed = ambiguousProvisionCall(parseErr)
					return nil, parseErr
				}
				callErr := detailOr(ErrAlreadyProvisioned, msg)
				if code == CodeOperationCompletionPending {
					callErr = &operationCompletionPendingResponse{}
				} else if code == CodeInvalidState {
					callErr = detailOr(ErrInvalidState, msg)
				}
				observed = ambiguousProvisionCall(callErr)
				return nil, callErr
			case http.StatusServiceUnavailable:
				// Only the contract envelope and shared code authorize refusal
				// settlement. A bare/proxy 503 remains ambiguous.
				callErr := c.parseCapacityError(readErrorBodyBytes(resp), requestProvision)
				if errors.Is(callErr, ErrCapacityRefused) {
					observed = refusedProvisionCall(callErr, ProvisionRefusalCapacity)
				} else {
					observed = ambiguousProvisionCall(callErr)
				}
				return nil, callErr
			default:
				callErr := fmt.Errorf("provision failed with status %d: %s", resp.StatusCode, readErrorBody(resp))
				observed = ambiguousProvisionCall(callErr)
				return nil, callErr
			}
		}

		observed = acceptedProvisionCall()
		return nil, nil
	})

	if observed.Valid() {
		return observed
	}
	if isCircuitBreakerError(cbErr) {
		return notDispatchedProvisionCall(ErrCircuitOpen)
	}
	if cbErr != nil {
		return ambiguousProvisionCall(cbErr)
	}
	return ambiguousProvisionCall(errors.New("provision transport returned no causal outcome"))
}

// GetInfo retrieves lease information including connection details.
func (c *HTTPClient) GetInfo(ctx context.Context, leaseUUID string) (*LeaseInfo, error) {
	return doGet[LeaseInfo](c, ctx, requestGetInfo, "/info/"+leaseUUID, c.maxInfoBytes)
}

// Deprovision releases resources for a lease.
func (c *HTTPClient) Deprovision(ctx context.Context, leaseUUID string) (err error) {
	start := time.Now()
	defer func() { c.recordMetrics(requestDeprovision, start, err) }()

	wire, err := c.connection()
	if err != nil {
		return &deprovisionNotDispatchedError{client: c, leaseUUID: leaseUUID, refusal: DeprovisionRefusedFenced}
	}
	body, err := json.Marshal(map[string]string{"lease_uuid": leaseUUID})
	if err != nil {
		return fmt.Errorf("marshal deprovision request: %w", err)
	}

	invoked := false
	_, cbErr := c.execute(ctx, func() (any, error) {
		invoked = true
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, wire.baseURL+"/deprovision", bytes.NewReader(body))
		if err != nil {
			return nil, fmt.Errorf("create request: %w", err)
		}
		httpReq.Header.Set("Content-Type", "application/json")
		if err := c.prepareRequest(wire, httpReq, body, requestIdentitySideEffect); err != nil {
			return nil, err
		}

		resp, err := c.doDeprovision(wire, httpReq)
		if err != nil {
			return nil, fmt.Errorf("deprovision request failed: %w", err)
		}
		defer func() { _ = resp.Body.Close() }()

		if resp.StatusCode == http.StatusServiceUnavailable {
			code, _, err := c.parseErrorCode(readErrorBodyBytes(resp), requestDeprovision)
			if err != nil {
				return nil, err
			}
			if code == CodeLifecyclePending {
				return nil, &deprovisionLifecyclePendingResponse{client: c, leaseUUID: leaseUUID, code: code}
			}
			return nil, fmt.Errorf("deprovision returned unknown unavailable code %q", code)
		}
		if resp.StatusCode == http.StatusConflict {
			code, msg, err := c.parseErrorCode(readErrorBodyBytes(resp), requestDeprovision)
			if err != nil {
				return nil, err
			}
			if code == CodeCloseDeferred {
				return nil, &deprovisionLifecyclePendingResponse{client: c, leaseUUID: leaseUUID, code: code}
			}
			if code == CodeInvalidState {
				// The lease's state refuses the close. It is a failed close,
				// but says nothing against the backend's health.
				return nil, detailOr(ErrInvalidState, msg)
			}
			return nil, fmt.Errorf("deprovision returned unknown conflict code %q", code)
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("deprovision failed with status %d: %s", resp.StatusCode, readErrorBody(resp))
		}

		return nil, nil
	})

	if !invoked && isCircuitBreakerError(cbErr) {
		return &deprovisionNotDispatchedError{client: c, leaseUUID: leaseUUID, refusal: DeprovisionRefusedCircuitOpen}
	}
	return cbErr
}

// inventoryPage carries the actual decoded response size alongside its data.
// Only the bounded HTTP decoder constructs pages used by production walks.
type inventoryPage[T any] struct {
	items     []T
	next      string
	identity  backendidentity.ID
	bodyBytes int64
}

// walkKeysetPages owns completeness, storage identity and resource budgets for
// both inventory endpoints. The configured request timeout bounds the whole
// walk, so successful slow pages cannot indefinitely stall fleet reconciliation.
// No prefix or identity escapes a failed walk.
func walkKeysetPages[T any](ctx context.Context, op string, requireIdentity bool, timeout time.Duration, fetchPage func(context.Context, string) (inventoryPage[T], error)) ([]T, backendidentity.ID, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	acc := []T{}
	var observed backendidentity.ID
	var totalBytes int64
	cont := ""
	for page := 0; ; page++ {
		if err := ctx.Err(); err != nil {
			return nil, backendidentity.ID{}, fmt.Errorf("%s: %w", op, err)
		}
		if page >= maxListPages {
			return nil, backendidentity.ID{}, fmt.Errorf("%s: exceeded %d pages; backend not converging", op, maxListPages)
		}
		current, err := fetchPage(ctx, cont)
		if err != nil {
			return nil, backendidentity.ID{}, err
		}
		if err := ctx.Err(); err != nil {
			return nil, backendidentity.ID{}, fmt.Errorf("%s: %w", op, err)
		}
		if current.items == nil {
			return nil, backendidentity.ID{}, fmt.Errorf("%s response must contain a non-null %s array", op, strings.TrimPrefix(op, "list "))
		}
		if current.bodyBytes <= 0 || current.bodyBytes > MaxInventoryBytes-totalBytes || len(current.items) > MaxInventoryItems-len(acc) {
			return nil, backendidentity.ID{}, fmt.Errorf("%s: %w: complete inventory exceeds %d items or %d response bytes", op, ErrResponseTooLarge, MaxInventoryItems, MaxInventoryBytes)
		}
		if requireIdentity && !current.identity.Valid() {
			return nil, backendidentity.ID{}, ErrBackendStorageIdentityMissing
		}
		if current.identity.Valid() {
			if observed.Valid() && observed != current.identity {
				return nil, backendidentity.ID{}, fmt.Errorf("%w: %s pages changed from %s to %s", ErrBackendStorageIdentityMismatch, op, observed, current.identity)
			}
			observed = current.identity
		}
		if current.next != "" && current.next <= cont {
			return nil, backendidentity.ID{}, fmt.Errorf("%s: backend returned non-advancing continue token %q (sent %q)", op, current.next, cont)
		}
		totalBytes += current.bodyBytes
		acc = append(acc, current.items...)
		if current.next == "" {
			return acc, observed, nil
		}
		cont = current.next
	}
}

// beginInventoryWalk bounds queueing and the entire paginated read with one
// deadline. Inventory is a recovery observation, so tenant transport failures
// must not suppress it. This lane neither trips nor resets the tenant breaker;
// all page authentication, identity, size, and completeness checks still apply.
func (c *HTTPClient) beginInventoryWalk(ctx context.Context, wire *httpWire) (context.Context, func(), error) {
	ctx, cancel := context.WithTimeout(ctx, wire.httpClient.Timeout)
	select {
	case c.inventorySlot <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-c.inventorySlot
			cancel()
			return nil, nil, err
		}
		return ctx, func() {
			<-c.inventorySlot
			cancel()
		}, nil
	case <-ctx.Done():
		cancel()
		return nil, nil, ctx.Err()
	}
}

// ListProvisions returns all provisioned resources from this backend. It walks
// the keyset-paginated /provisions endpoint, reassembling the complete set; it
// returns an error rather than a partial set (complete-or-error) so the
// reconciler never acts on incomplete data.
func (c *HTTPClient) ListProvisions(ctx context.Context) (_ []ProvisionInfo, err error) {
	provisions, _, err := c.listProvisionsWithIdentity(ctx, c.identity != nil)
	return provisions, err
}

// ListProvisionsWithIdentity returns a complete provision inventory plus the
// one storage identity carried consistently by every page.
func (c *HTTPClient) ListProvisionsWithIdentity(
	ctx context.Context,
) ([]ProvisionInfo, backendidentity.ID, error) {
	return c.listProvisionsWithIdentity(ctx, true)
}

func (c *HTTPClient) listProvisionsWithIdentity(
	ctx context.Context,
	requireIdentity bool,
) (_ []ProvisionInfo, observed backendidentity.ID, err error) {
	start := time.Now()
	defer func() { c.recordMetrics(requestListProvisions, start, err) }()

	wire, err := c.connection()
	if err != nil {
		return nil, backendidentity.ID{}, err
	}
	ctx, release, err := c.beginInventoryWalk(ctx, wire)
	if err != nil {
		return nil, backendidentity.ID{}, err
	}
	defer release()

	provisions, observed, err := walkKeysetPages(ctx, "list provisions", requireIdentity, wire.httpClient.Timeout, func(ctx context.Context, cont string) (inventoryPage[ProvisionInfo], error) {
		return c.fetchProvisionsPage(ctx, wire, cont, requireIdentity)
	})
	if err != nil {
		return nil, backendidentity.ID{}, err
	}
	if err := validateInventoryLeaseUUIDs("provisions", len(provisions), func(index int) string {
		return provisions[index].LeaseUUID
	}); err != nil {
		return nil, backendidentity.ID{}, err
	}
	return provisions, observed, nil
}

// fetchProvisionsPage fetches one keyset page. continueToken == "" requests the
// first page. The per-page body is bounded by maxProvisionsBytes (fail-closed).
func (c *HTTPClient) fetchProvisionsPage(
	ctx context.Context,
	wire *httpWire,
	continueToken string,
	requireIdentity bool,
) (inventoryPage[ProvisionInfo], error) {
	q := url.Values{}
	q.Set("limit", strconv.Itoa(c.provisionsPageLimit))
	if continueToken != "" {
		q.Set("continue", continueToken)
	}
	target := wire.baseURL + "/provisions?" + q.Encode()

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return inventoryPage[ProvisionInfo]{}, fmt.Errorf("create request: %w", err)
	}
	if err := c.prepareRequest(wire, httpReq, nil, requestIdentityBootstrap); err != nil {
		return inventoryPage[ProvisionInfo]{}, err
	}

	resp, err := c.do(wire, httpReq)
	if err != nil {
		return inventoryPage[ProvisionInfo]{}, fmt.Errorf("list provisions request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return inventoryPage[ProvisionInfo]{}, fmt.Errorf("list provisions failed with status %d: %s", resp.StatusCode, readErrorBody(resp))
	}
	var storageID backendidentity.ID
	if requireIdentity {
		storageID, err = responseStorageIdentity(resp)
		if err != nil {
			return inventoryPage[ProvisionInfo]{}, fmt.Errorf("list provisions response identity: %w", err)
		}
	}

	var provResult ListProvisionsResponse
	bodyBytes, err := decodeJSONMeasured(resp.Body, c.maxProvisionsBytes, &provResult)
	if err != nil {
		return inventoryPage[ProvisionInfo]{}, fmt.Errorf("decode provisions response: %w", err)
	}
	return inventoryPage[ProvisionInfo]{items: provResult.Provisions, next: provResult.Continue, identity: storageID, bodyBytes: bodyBytes}, nil
}

// GetProvision retrieves status information for a single provision.
func (c *HTTPClient) GetProvision(ctx context.Context, leaseUUID string) (*ProvisionInfo, error) {
	return doGet[ProvisionInfo](c, ctx, requestGetProvision, "/provisions/"+leaseUUID, c.maxProvisionBytes)
}

// LookupProvisions returns provision info for the requested lease UUIDs.
// Missing leases are absent from the returned slice (not an error).
//
// Wire path: GET {baseURL}/provisions?lease_uuid=...&lease_uuid=...
// The docker-backend handler shares the same route as the unfiltered ListProvisions
// path; the filter param toggles the subset behavior. Same wire type either way.
func (c *HTTPClient) LookupProvisions(ctx context.Context, uuids []string) ([]ProvisionInfo, error) {
	if len(uuids) == 0 || len(uuids) > MaxLookupUUIDs {
		return nil, fmt.Errorf("lookup provisions: invalid uuid count: %d", len(uuids))
	}

	// Copy and sort to produce a stable URL for the same UUID set, regardless of
	// caller order (HTTP cache friendliness; HMAC is over body so URL order is
	// signature-irrelevant). Don't mutate the caller's slice.
	sortedUUIDs := append([]string(nil), uuids...)
	sort.Strings(sortedUUIDs)

	q := url.Values{"lease_uuid": sortedUUIDs}
	resp, err := doGet[ListProvisionsResponse](c, ctx, requestLookupProvisions, "/provisions?"+q.Encode(), c.maxLookupProvisionsBytes)
	if errors.Is(err, ErrNotProvisioned) {
		// doGet maps 404 to ErrNotProvisioned. The filtered /provisions handler
		// always returns 200 with a possibly-empty Provisions list, so this branch
		// is defensive — but if any backend ever does return 404, treat it as
		// "no matches" so the top-level GetWorkloads handler can still merge
		// other backends' results.
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return resp.Provisions, nil
}

// GetLogs retrieves container logs for a provisioned lease.
func (c *HTTPClient) GetLogs(ctx context.Context, leaseUUID string, tail int) (map[string]string, error) {
	result, err := doGetDecoded(c, ctx, requestGetLogs, fmt.Sprintf("/logs/%s?tail=%d", leaseUUID, tail), c.maxLogsBytes, decodeLogResponse)
	if err != nil {
		return nil, err
	}
	return *result, nil
}

// Restart preserves the legacy Backend surface. Placement consumes InvokeRestart
// so a verified refusal cannot be confused with an arbitrary wrapped error.
func (c *HTTPClient) Restart(ctx context.Context, req RestartRequest) error {
	return c.restartCall(ctx, req).Err()
}

func (c *HTTPClient) restartCall(
	ctx context.Context,
	req RestartRequest,
) MaintenanceCallOutcome {
	return executeHTTPMaintenanceCall(c, ctx, requestRestart, req)
}

// Update preserves the legacy Backend surface. Placement consumes InvokeUpdate.
func (c *HTTPClient) Update(ctx context.Context, req UpdateRequest) error {
	return c.updateCall(ctx, req).Err()
}

func (c *HTTPClient) updateCall(
	ctx context.Context,
	req UpdateRequest,
) MaintenanceCallOutcome {
	return executeHTTPMaintenanceCall(c, ctx, requestUpdate, req)
}

func executeHTTPMaintenanceCall[T RestartRequest | UpdateRequest](
	c *HTTPClient,
	ctx context.Context,
	operation requestOperation,
	req T,
) (outcome MaintenanceCallOutcome) {
	start := time.Now()
	defer func() { c.recordMetrics(operation, start, outcome.Err()) }()

	wire, err := c.connection()
	if err != nil {
		return notDispatchedMaintenanceCall(err)
	}
	body, err := json.Marshal(req)
	if err != nil {
		return notDispatchedMaintenanceCall(fmt.Errorf("marshal %s request: %w", operation, err))
	}
	var observed MaintenanceCallOutcome
	_, cbErr := c.execute(ctx, func() (any, error) {
		httpReq, err := http.NewRequestWithContext(
			ctx, http.MethodPost, wire.baseURL+"/"+operation.name, bytes.NewReader(body),
		)
		if err != nil {
			callErr := fmt.Errorf("create request: %w", err)
			observed = notDispatchedMaintenanceCall(callErr)
			return nil, callErr
		}
		httpReq.Header.Set("Content-Type", "application/json")
		if err := c.prepareRequest(wire, httpReq, body, requestIdentitySideEffect); err != nil {
			observed = notDispatchedMaintenanceCall(err)
			return nil, err
		}

		resp, err := c.do(wire, httpReq)
		if err != nil {
			callErr := fmt.Errorf("%s request failed: %w", operation, err)
			if isBackendUpgradeRequiredProof(err) {
				observed = notDispatchedMaintenanceCall(callErr)
			} else {
				observed = ambiguousMaintenanceCall(callErr)
			}
			return nil, callErr
		}
		defer func() { _ = resp.Body.Close() }()

		switch resp.StatusCode {
		case http.StatusAccepted:
			observed = acceptedMaintenanceCall()
			return nil, nil
		case http.StatusBadRequest:
			callErr := c.parseValidationError(readErrorBodyBytes(resp), operation)
			if errors.Is(callErr, ErrValidation) {
				observed = refusedMaintenanceCall(callErr, MaintenanceRefusalValidation)
			} else {
				observed = ambiguousMaintenanceCall(callErr)
			}
			return nil, callErr
		case http.StatusNotFound:
			observed = refusedMaintenanceCall(ErrNotProvisioned, MaintenanceRefusalNotProvisioned)
			return nil, ErrNotProvisioned
		case http.StatusConflict:
			// Only the exact coded envelope selects expiry; any other 409 stays
			// the documented bare invalid-state refusal.
			if message, expired := maintenanceExpiredEnvelope(readErrorBodyBytes(resp)); expired {
				callErr := detailOr(ErrMaintenanceExpired, message)
				observed = refusedMaintenanceCall(callErr, MaintenanceRefusalExpired)
				return nil, callErr
			}
			observed = refusedMaintenanceCall(ErrInvalidState, MaintenanceRefusalInvalidState)
			return nil, ErrInvalidState
		case http.StatusServiceUnavailable:
			callErr := c.parseMaintenanceAvailability(readErrorBodyBytes(resp), operation)
			if errors.Is(callErr, ErrCapacityRefused) {
				observed = refusedMaintenanceCall(callErr, MaintenanceRefusalCapacity)
			} else {
				observed = ambiguousMaintenanceCall(callErr)
			}
			return nil, callErr
		default:
			callErr := fmt.Errorf("%s failed with status %d: %s", operation, resp.StatusCode, readErrorBody(resp))
			observed = ambiguousMaintenanceCall(callErr)
			return nil, callErr
		}
	})

	if observed.Valid() {
		return observed
	}
	if isCircuitBreakerError(cbErr) {
		return notDispatchedMaintenanceCall(ErrCircuitOpen)
	}
	if cbErr != nil {
		return ambiguousMaintenanceCall(cbErr)
	}
	return ambiguousMaintenanceCall(fmt.Errorf("%s transport returned no causal outcome", operation))
}

// Restore preserves the legacy Backend surface. Placement consumes InvokeRestore
// so only transport-minted causal evidence reaches durable settlement.
func (c *HTTPClient) Restore(ctx context.Context, req RestoreRequest) error {
	return c.restoreCall(ctx, req).Err()
}

// restoreCall executes one restore request and mints its causal outcome at the
// exact transport branch that observed it.
func (c *HTTPClient) restoreCall(
	ctx context.Context,
	req RestoreRequest,
) (outcome RestoreCallOutcome) {
	start := time.Now()
	defer func() { c.recordMetrics(requestRestore, start, outcome.Err()) }()

	wire, err := c.connection()
	if err != nil {
		return notDispatchedRestoreCall(err)
	}
	body, err := json.Marshal(req)
	if err != nil {
		return notDispatchedRestoreCall(fmt.Errorf("marshal restore request: %w", err))
	}

	var observed RestoreCallOutcome
	_, cbErr := c.execute(ctx, func() (any, error) {
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, wire.baseURL+"/restore", bytes.NewReader(body))
		if err != nil {
			callErr := fmt.Errorf("create request: %w", err)
			observed = notDispatchedRestoreCall(callErr)
			return nil, callErr
		}
		httpReq.Header.Set("Content-Type", "application/json")
		if err := c.prepareRequest(wire, httpReq, body, requestIdentitySideEffect); err != nil {
			observed = notDispatchedRestoreCall(err)
			return nil, err
		}

		resp, err := c.do(wire, httpReq)
		if err != nil {
			callErr := fmt.Errorf("restore request failed: %w", err)
			if isBackendUpgradeRequiredProof(err) {
				observed = notDispatchedRestoreCall(callErr)
			} else {
				observed = ambiguousRestoreCall(callErr)
			}
			return nil, callErr
		}
		defer func() { _ = resp.Body.Close() }()

		switch resp.StatusCode {
		case http.StatusAccepted:
			observed = acceptedRestoreCall()
			return nil, nil
		case http.StatusUnprocessableEntity:
			// 422 is overloaded: bare 422 = ErrNotRetained; 422 with
			// code="demote_exceeds_tier" = ErrDemoteDataExceedsTier.
			code, msg, perr := c.parseErrorCode(readErrorBodyBytes(resp), requestRestore)
			if perr != nil {
				observed = ambiguousRestoreCall(perr)
				return nil, perr
			}
			switch code {
			case "":
				// No discriminator: the documented bare 422.
				observed = refusedRestoreCall(ErrNotRetained, RestoreRefusalNotRetained)
				return nil, ErrNotRetained
			case CodeDemoteExceedsTier:
				callErr := detailOr(ErrDemoteDataExceedsTier, msg)
				observed = refusedRestoreCall(callErr, RestoreRefusalDemoteDataExceedsTier)
				return nil, callErr
			default:
				// A code fred does not know is evidence AGAINST "no retained
				// data", not for it — yet this used to fall through to
				// ErrNotRetained, which internal/api REMAPS to 404 "no retained
				// data found for that lease". That discarded the message the
				// backend was obliged to curate and replaced it with a positive
				// claim about the tenant's data that its own body contradicted.
				// Preserve the declared detail for operator diagnostics, but keep the
				// outcome ambiguous: an unknown protocol verdict cannot authorize
				// durable settlement or a tenant-facing lease-state claim.
				c.noteUnrecognizedErrorCode(requestRestore, resp.StatusCode, code)
				callErr := detailOr(ErrRestoreRefused, msg)
				observed = ambiguousRestoreCall(callErr)
				return nil, callErr
			}
		case http.StatusConflict:
			// Restore overloads 409 for two sentinels: the backend tags the
			// already-provisioned case with code="already_provisioned" so we can
			// reconstruct ErrAlreadyProvisioned (otherwise a duplicate restore would
			// surface the wrong ErrInvalidState message). A bare 409 (no code) is
			// ErrInvalidState (wrong lease state for restore).
			code, msg, perr := c.parseErrorCode(readErrorBodyBytes(resp), requestRestore)
			if perr != nil {
				observed = ambiguousRestoreCall(perr)
				return nil, perr
			}
			if code == CodeOperationCompletionPending {
				callErr := &operationCompletionPendingResponse{}
				observed = ambiguousRestoreCall(callErr)
				return nil, callErr
			}
			if code == CodeAlreadyProvisioned {
				callErr := detailOr(ErrAlreadyProvisioned, msg)
				observed = ambiguousRestoreCall(callErr)
				return nil, callErr
			}
			// An unrecognized code keeps ErrInvalidState only as an operator-facing
			// diagnostic. Its causal outcome remains ambiguous, so higher layers
			// cannot turn this public sentinel into a tenant-facing state claim.
			if code != "" {
				c.noteUnrecognizedErrorCode(requestRestore, resp.StatusCode, code)
				callErr := detailOr(ErrInvalidState, msg)
				observed = ambiguousRestoreCall(callErr)
				return nil, callErr
			}
			callErr := detailOr(ErrInvalidState, msg)
			observed = refusedRestoreCall(callErr, RestoreRefusalInvalidState)
			return nil, callErr
		case http.StatusServiceUnavailable:
			// Match Provision: only a contract-conforming coded refusal may settle.
			callErr := c.parseCapacityError(readErrorBodyBytes(resp), requestRestore)
			if errors.Is(callErr, ErrCapacityRefused) {
				observed = refusedRestoreCall(callErr, RestoreRefusalCapacity)
			} else {
				observed = ambiguousRestoreCall(callErr)
			}
			return nil, callErr
		case http.StatusBadRequest:
			// Reconstruct the validation sub-category sentinel from the
			// validation_code body field (matching Provision/Update). Restore's
			// prelude returns ErrUnknownSKU/ErrInvalidManifest/ErrImageNotAllowed
			// via GetSKUProfile/ValidateImage; the returned error still wraps
			// ErrValidation so the breaker allowlist and 400 mapping hold.
			callErr := c.parseValidationError(readErrorBodyBytes(resp), requestRestore)
			if errors.Is(callErr, ErrValidation) {
				observed = refusedRestoreCall(callErr, RestoreRefusalValidation)
			} else {
				observed = ambiguousRestoreCall(callErr)
			}
			return nil, callErr
		default:
			callErr := fmt.Errorf("restore failed with status %d: %s", resp.StatusCode, readErrorBody(resp))
			observed = ambiguousRestoreCall(callErr)
			return nil, callErr
		}
	})

	if observed.Valid() {
		return observed
	}
	if isCircuitBreakerError(cbErr) {
		return notDispatchedRestoreCall(ErrCircuitOpen)
	}
	if cbErr != nil {
		return ambiguousRestoreCall(cbErr)
	}
	return ambiguousRestoreCall(errors.New("restore transport returned no causal outcome"))
}

// GetReleases retrieves release history for a lease.
func (c *HTTPClient) GetReleases(ctx context.Context, leaseUUID string) ([]ReleaseInfo, error) {
	result, err := doGet[[]ReleaseInfo](c, ctx, requestGetReleases, "/releases/"+leaseUUID, c.maxReleasesBytes)
	if err != nil {
		return nil, err
	}
	return *result, nil
}

// RefreshState is a no-op for remote backends (they refresh server-side).
func (c *HTTPClient) RefreshState(ctx context.Context) error {
	return nil
}

// ReconcileCustomDomainRequest is the wire format for POST /reconcile_custom_domain.
type ReconcileCustomDomainRequest struct {
	LeaseUUID string      `json:"lease_uuid"`
	Items     []LeaseItem `json:"items"`
}

// ReconcileCustomDomain forwards a reconciliation request to the remote
// backend. The reconciler calls this on every active lease each tick; the
// remote side decides whether any action is needed (idempotent on no-change).
func (c *HTTPClient) ReconcileCustomDomain(ctx context.Context, leaseUUID string, items []LeaseItem) (err error) {
	start := time.Now()
	defer func() { c.recordMetrics(requestReconcileCustomDomain, start, err) }()

	wire, err := c.connection()
	if err != nil {
		return err
	}
	body, err := json.Marshal(ReconcileCustomDomainRequest{LeaseUUID: leaseUUID, Items: items})
	if err != nil {
		return fmt.Errorf("marshal reconcile_custom_domain request: %w", err)
	}

	_, cbErr := c.execute(ctx, func() (any, error) {
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, wire.baseURL+"/reconcile_custom_domain", bytes.NewReader(body))
		if err != nil {
			return nil, fmt.Errorf("create request: %w", err)
		}
		httpReq.Header.Set("Content-Type", "application/json")
		if err := c.prepareRequest(wire, httpReq, body, requestIdentitySideEffect); err != nil {
			return nil, err
		}

		resp, err := c.do(wire, httpReq)
		if err != nil {
			return nil, fmt.Errorf("reconcile_custom_domain request failed: %w", err)
		}
		defer func() { _ = resp.Body.Close() }()

		switch resp.StatusCode {
		case http.StatusAccepted, http.StatusNoContent:
			return nil, nil
		case http.StatusNotFound:
			return nil, ErrNotProvisioned
		case http.StatusServiceUnavailable:
			return nil, c.parseMaintenanceAvailability(readErrorBodyBytes(resp), requestReconcileCustomDomain)
		case http.StatusConflict:
			return nil, ErrInvalidState
		default:
			return nil, fmt.Errorf("reconcile_custom_domain failed with status %d: %s", resp.StatusCode, readErrorBody(resp))
		}
	})

	if isCircuitBreakerError(cbErr) {
		return ErrCircuitOpen
	}
	return cbErr
}

// GetLoadStats retrieves the backend's current resource-load snapshot from
// GET /stats. Used by the router for least-loaded provision placement.
func (c *HTTPClient) GetLoadStats(ctx context.Context) (*LoadStats, error) {
	return doGet[LoadStats](c, ctx, requestGetLoadStats, "/stats", c.maxStatsBytes)
}

// ListRetentions retrieves the leases whose data this backend currently retains
// (GET /retentions). Used by the reconciler for restore backend affinity. It
// walks the keyset-paginated endpoint, reassembling the complete set; it returns
// an error rather than a partial set (complete-or-error) so the reconciler never
// acts on incomplete retention data.
func (c *HTTPClient) ListRetentions(ctx context.Context) (_ []RetainedLease, err error) {
	retentions, _, err := c.listRetentionsWithIdentity(ctx, c.identity != nil)
	return retentions, err
}

// ListRetentionsWithIdentity returns a complete retention inventory plus the
// one storage identity carried consistently by every page.
func (c *HTTPClient) ListRetentionsWithIdentity(
	ctx context.Context,
) ([]RetainedLease, backendidentity.ID, error) {
	return c.listRetentionsWithIdentity(ctx, true)
}

func (c *HTTPClient) listRetentionsWithIdentity(
	ctx context.Context,
	requireIdentity bool,
) (_ []RetainedLease, observed backendidentity.ID, err error) {
	start := time.Now()
	defer func() { c.recordMetrics(requestListRetentions, start, err) }()

	wire, err := c.connection()
	if err != nil {
		return nil, backendidentity.ID{}, err
	}
	ctx, release, err := c.beginInventoryWalk(ctx, wire)
	if err != nil {
		return nil, backendidentity.ID{}, err
	}
	defer release()

	retentions, observed, err := walkKeysetPages(ctx, "list retentions", requireIdentity, wire.httpClient.Timeout, func(ctx context.Context, cont string) (inventoryPage[RetainedLease], error) {
		return c.fetchRetentionsPage(ctx, wire, cont, requireIdentity)
	})
	if err != nil {
		return nil, backendidentity.ID{}, err
	}
	if err := validateInventoryLeaseUUIDs("retentions", len(retentions), func(index int) string {
		return retentions[index].LeaseUUID
	}); err != nil {
		return nil, backendidentity.ID{}, err
	}
	return retentions, observed, nil
}

// validateInventoryLeaseUUIDs validates the fully reassembled endpoint rather
// than individual pages so a backend cannot evade duplicate detection by
// splitting the same lease across page boundaries. A malformed inventory is an
// endpoint failure: callers receive no partial slice, and reconciliation marks
// that backend unanswered instead of projecting or baselining the evidence.
func validateInventoryLeaseUUIDs(
	kind string,
	length int,
	leaseUUIDAt func(int) string,
) error {
	seen := make(map[string]struct{}, length)
	for index := range length {
		leaseUUID := leaseUUIDAt(index)
		if !IsCanonicalLeaseUUID(leaseUUID) {
			return fmt.Errorf("list %s: backend returned non-canonical lease UUID %q at index %d",
				kind, leaseUUID, index)
		}
		if _, duplicate := seen[leaseUUID]; duplicate {
			return fmt.Errorf("list %s: backend returned duplicate lease UUID %q",
				kind, leaseUUID)
		}
		seen[leaseUUID] = struct{}{}
	}
	return nil
}

// fetchRetentionsPage fetches one keyset page. continueToken == "" requests the
// first page. The per-page body is bounded by maxRetentionsBytes (fail-closed).
func (c *HTTPClient) fetchRetentionsPage(
	ctx context.Context,
	wire *httpWire,
	continueToken string,
	requireIdentity bool,
) (inventoryPage[RetainedLease], error) {
	q := url.Values{}
	q.Set("limit", strconv.Itoa(c.retentionsPageLimit))
	if continueToken != "" {
		q.Set("continue", continueToken)
	}
	target := wire.baseURL + "/retentions?" + q.Encode()

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return inventoryPage[RetainedLease]{}, fmt.Errorf("create request: %w", err)
	}
	if err := c.prepareRequest(wire, httpReq, nil, requestIdentityBootstrap); err != nil {
		return inventoryPage[RetainedLease]{}, err
	}

	resp, err := c.do(wire, httpReq)
	if err != nil {
		return inventoryPage[RetainedLease]{}, fmt.Errorf("list retentions request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return inventoryPage[RetainedLease]{}, fmt.Errorf("list retentions failed with status %d: %s", resp.StatusCode, readErrorBody(resp))
	}
	var storageID backendidentity.ID
	if requireIdentity {
		storageID, err = responseStorageIdentity(resp)
		if err != nil {
			return inventoryPage[RetainedLease]{}, fmt.Errorf("list retentions response identity: %w", err)
		}
	}

	var retResult ListRetentionsResponse
	bodyBytes, err := decodeJSONMeasured(resp.Body, c.maxRetentionsBytes, &retResult)
	if err != nil {
		return inventoryPage[RetainedLease]{}, fmt.Errorf("decode retentions response: %w", err)
	}
	return inventoryPage[RetainedLease]{items: retResult.Retentions, next: retResult.Continue, identity: storageID, bodyBytes: bodyBytes}, nil
}

// Health checks if the backend is reachable and healthy.
// It sends a GET request to /health on the backend.
func (c *HTTPClient) Health(ctx context.Context) (err error) {
	wire, err := c.connection()
	if err != nil {
		return err
	}
	ctx, observation := healthprobe.Start(ctx)
	status := 0
	defer func() { observation.Finish(slog.Default().With("backend", c.Name()), healthprobe.Client, status, err) }()
	// Don't go through circuit breaker for health checks - we want to know actual status
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, wire.baseURL+"/health", nil)
	if err != nil {
		return fmt.Errorf("create health request: %w", err)
	}
	httpReq.Header.Set(healthprobe.Header, observation.ID())

	if err := c.prepareRequest(wire, httpReq, nil, requestIdentityRead); err != nil {
		return err
	}
	resp, err := c.do(wire, httpReq)
	if err != nil {
		return fmt.Errorf("health check failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	status = resp.StatusCode

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("backend unhealthy: status %d", resp.StatusCode)
	}

	return nil
}
