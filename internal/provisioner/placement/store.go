package placement

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/callbackurl"
	"github.com/manifest-network/fred/internal/metrics"
	"github.com/manifest-network/fred/internal/provisioner/inventory"
	"github.com/manifest-network/fred/internal/provisioner/leaseitems"
	"github.com/manifest-network/fred/internal/provisioner/lifecycle"
	"github.com/manifest-network/fred/internal/provisioner/operation"
	"github.com/manifest-network/fred/internal/provisioner/storeauthority"
	"github.com/manifest-network/fred/internal/strictjson"
)

var bucketName = []byte("placements")

const placementRecordSchema uint8 = 1

// recordIssuerSequence provides process-local identities for opaque record
// capabilities. RecordRevision is never serialized, so reopening a Store
// deliberately mints a different issuer.
var recordIssuerSequence atomic.Uint64

// State describes what is durably known about one lease placement.
type State uint8

const (
	// StateAbsent means no record exists for the lease.
	StateAbsent State = iota
	// StateAttempting means a backend call may have happened but has not yet
	// been confirmed or authoritatively disproved.
	StateAttempting
	// StateConfirmed means Backend is the last positively observed owner. A
	// confirmed placement may also carry an unresolved Attempt.
	StateConfirmed
	// StateUnusable means a record exists but grants no ordinary authority: it
	// cannot safely be interpreted, it is a conflict quarantine, or it is a
	// terminal lost placement.
	StateUnusable
)

// String returns the stable log representation of a placement state.
func (s State) String() string {
	switch s {
	case StateAbsent:
		return "absent"
	case StateAttempting:
		return "attempting"
	case StateConfirmed:
		return "confirmed"
	case StateUnusable:
		return "unusable"
	default:
		return fmt.Sprintf("State(%d)", s)
	}
}

var (
	// ErrInvalidPlacement means a required lease or backend identifier is empty.
	ErrInvalidPlacement = errors.New("invalid placement")
	// ErrAttemptConflict means an unresolved attempt already exists. Retrying
	// even the same target is unsafe because the first backend outcome is unknown.
	ErrAttemptConflict = errors.New("placement attempt already exists")
	// ErrBackendConflict means an operation targeted a backend other than the
	// lease's confirmed owner.
	ErrBackendConflict = errors.New("placement backend conflicts with target")
	// ErrUnusablePlacement means an on-disk record exists but cannot safely be
	// used as either affinity or an attempt gate.
	ErrUnusablePlacement = errors.New("placement record is unusable")
	// ErrAttemptMismatch means an attempt settlement did not name the current
	// unresolved attempt.
	ErrAttemptMismatch = errors.New("placement attempt does not match target")
	// ErrAttemptClaimed means an exact durable generation is already reserved for
	// callback recovery in this process. Callers must retry instead of treating
	// contention as a terminal stale-callback verdict.
	ErrAttemptClaimed = errors.New("placement attempt is already claimed")
	// ErrInvalidAttemptToken means an attempt settlement capability was not
	// issued by this store or does not contain all required placement evidence.
	ErrInvalidAttemptToken = errors.New("invalid placement attempt token")
	// ErrInvalidInventoryFence means a typed inventory fence was not issued by
	// this store or was invalidated after it was issued.
	ErrInvalidInventoryFence = errors.New("invalid placement inventory fence")
	// ErrInvalidInventoryEvidence means negative evidence was not issued by the
	// collector/topology atomically bound to this Store's reconciler.
	ErrInvalidInventoryEvidence = errors.New("invalid placement inventory evidence")
	// ErrUnprojectedInventoryPositive means current inventory already observed
	// this recordless lease on a backend, but that affinity has not yet crossed
	// the durable projection boundary. Retrying after projection is safe.
	ErrUnprojectedInventoryPositive = errors.New("placement inventory positive is not yet projected")
	// ErrInvalidRecordRevision means a typed record mutation was attempted with
	// the invalid zero revision, including an unupgraded legacy record.
	ErrInvalidRecordRevision = errors.New("invalid placement record revision")
	// ErrInvalidRestoreClaim means a restore settlement capability was not
	// issued by this store or is missing facts needed for exact settlement.
	ErrInvalidRestoreClaim = errors.New("invalid placement restore claim")
	// ErrRestoreSourceNotFound means no durable placement identifies the
	// retained source requested by a restore.
	ErrRestoreSourceNotFound = errors.New("restore source placement not found")
	// ErrRestoreSourceUnavailable means the requested source is not one
	// unambiguous, confirmed, revisioned placement with no unresolved attempt.
	ErrRestoreSourceUnavailable = errors.New("restore source placement is unavailable")
	// ErrRestoreSourceClaimed means another synchronous restore dispatch already
	// holds the exclusive process-local claim for this source.
	ErrRestoreSourceClaimed = errors.New("restore source placement is claimed")
	// ErrRestoreTargetClaimed means the requested target is reserved as the
	// source of another synchronous restore dispatch.
	ErrRestoreTargetClaimed = errors.New("restore target placement is claimed")
	// ErrRestoreTargetUnavailable means the target already has durable placement
	// evidence. Restore admission requires a truly absent target and never
	// adopts, retries, or overwrites an existing placement.
	ErrRestoreTargetUnavailable = errors.New("restore target placement is unavailable")
)

// RecordRevision is the opaque identity of one durable placement record
// version. Its private fields bind the capability to the issuing store, lease,
// and exact revision. The zero value is invalid. It deliberately has no
// numeric or lease accessor: callers can only present it back to its issuer.
type RecordRevision struct {
	issuer    uint64
	leaseUUID string
	value     uint64
}

// Valid reports whether the revision identifies a durably written record.
func (revision RecordRevision) Valid() bool {
	return revision.issuer != 0 && revision.leaseUUID != "" && revision.value != 0
}

func (s *Store) newRecordRevision(leaseUUID string, value uint64) RecordRevision {
	if s == nil || s.recordIssuer == 0 || leaseUUID == "" || value == 0 {
		return RecordRevision{}
	}
	return RecordRevision{issuer: s.recordIssuer, leaseUUID: leaseUUID, value: value}
}

// inventoryFence is a causal placement-store boundary. Unlike RecordRevision,
// an explicitly issued fence may represent revision zero. The private issuer
// and authority epoch prevent mixing stores or reusing evidence after a newer
// inventory session supersedes the collection that minted it.
type inventoryFence struct {
	issuer           *Store
	revision         uint64
	epoch            uint64
	sweepID          uint64
	recoveryRequired bool
}

type inventoryPositiveClass uint8

const (
	inventoryPositiveProvision inventoryPositiveClass = iota + 1
	inventoryPositiveRetention
	inventoryPositiveUntrusted
)

type inventoryPositiveObservation struct {
	backendName string
	class       inventoryPositiveClass
}

// The marker identifies one committed projection, including the local
// retention routes it proved. No inventory rows survive in these routes.
type inventoryProjectionMarker struct {
	epoch    uint64
	retained map[string]restoreSourceIdentity
}

// Valid reports whether the fence was explicitly issued by a placement store.
// A store still revalidates the issuer and authority epoch when consuming it.
func (fence inventoryFence) valid() bool {
	return fence.issuer != nil && fence.epoch != 0 && fence.sweepID != 0
}

// LifecycleObservationKind classifies the non-secret callback generation a
// backend reports from its own persisted live-provision record. Its zero value
// is Unknown and grants no authority.
type LifecycleObservationKind uint8

const (
	LifecycleObservationUnknown LifecycleObservationKind = iota
	LifecycleObservationLegacy
	LifecycleObservationTyped
	LifecycleObservationUnusable
)

// LifecycleObservation is placement-owned inventory evidence. Typed requires
// one valid lifecycle UUID; every other kind requires the zero ID. Projection
// validates the value before consulting durable authority.
type LifecycleObservation struct {
	Kind LifecycleObservationKind
	ID   lifecycle.ID
}

// inventoryProjection is one fleet observation to be applied at a single
// causal boundary. Complete must be true only when every backend in the
// configured topology was authoritatively observed. A complete projection
// establishes the durable admission baseline in the same transaction as its
// placement mutations. Placements contains unique positive owners. A positive
// observation from the exact attempted backend may confirm that attempt only
// when its paired lifecycle generation is durably intact; otherwise the owner
// is recorded while the exact attempt remains available for callback recovery.
// Conflicts contains leases reported by at least two authoritative backends.
// UntrustedPositives contains positive membership reported by an endpoint whose
// response was rejected as placement authority (for example, because its two
// inventory endpoints disagreed). Those facts become a durable quarantine:
// they cannot establish an owner, but they also cannot be discarded as absence.
// Inventory silence is deliberately not representable: it cannot clear an
// attempt or a durable quarantine because an earlier backend request may commit
// after the inventory response.
//
// Lifecycle generations and runtime principals are deliberately not public
// inputs. The Store-bound private projector derives them from the exact
// provision rows sealed
// into AbsenceEvidence, so a caller cannot splice identity from another lease,
// backend, or collection epoch into an otherwise valid projection.
type inventoryProjection struct {
	Placements map[string]string
	Conflicts  map[string][]string
	// UntrustedPositives requires one or more configured backend names per
	// lease. It is distinct from Conflicts so a single rejected reporter cannot
	// be accidentally promoted to an authoritative owner by projection.
	UntrustedPositives map[string][]string
	// retentionPositives is derived inside ReconciliationSweep from the sealed
	// snapshot whenever the fleet observation is incomplete. A retention is a
	// conservative positive but cannot establish current ownership while any
	// peer is silent. Unlike a rejected endpoint, a trusted retention can
	// reaffirm an already confirmed owner. Keeping this field private prevents
	// callers from omitting or manufacturing that classification.
	retentionPositives map[string][]string
	// AbsenceEvidence is an opaque snapshot minted by the exact topology-bound
	// inventory collector. Only ReconciliationSweep.Project can consume it;
	// callers cannot
	// assemble, omit, or mix its independent endpoint observations.
	AbsenceEvidence inventory.Snapshot

	// Derived only after AbsenceEvidence is matched to the exact collector bound
	// to this Store. No caller can independently choose these authority facts.
	complete                 bool
	backendStorageIdentities map[string]backendidentity.ID
	emptyBackends            []string
	lifecycles               map[string]LifecycleObservation
	runtimePrincipals        map[string]RuntimePrincipalObservation
	// causalExclusions is derived from the exact operation boundary captured by
	// ReconciliationSweep. Those positives were deliberately omitted from
	// mutation policy; only a fact already represented by the exact durable
	// aggregate may discharge their sweep marker.
	causalExclusions map[string]struct{}
}

// projectionResult reports leases left unchanged because their durable
// evidence was newer than the input inventory or was exclusively claimed by a
// restore source or callback recovery.
type projectionResult struct {
	// Fenced contains the lease UUIDs whose submitted observations were not
	// applied at this inventory boundary.
	Fenced map[string]struct{}
	// unresolvedPositives is the subset of fenced/causally excluded positives
	// that the current durable aggregate does not already represent. It remains
	// private because only ReconciliationSweep may use it to carry forward
	// absence distrust; callers cannot choose which observations are discharged.
	unresolvedPositives map[string]struct{}

	// pruneAbsences is deliberately private. Only the Store that committed this
	// exact projection can mint evidence consumable by its joined coordinator.
	pruneAbsences map[string]PruneAbsenceProof
}

// PruneAbsence returns opaque proof that this exact projection observed one
// current placement record absent from every accountable candidate owner. The
// lookup key selects no mutation target: the returned proof already contains a
// private Store-, coordinator-, fence-, lease-, and revision-bound identity.
func (result projectionResult) pruneAbsence(leaseUUID string) (PruneAbsenceProof, bool) {
	proof, ok := result.pruneAbsences[leaseUUID]
	return proof, ok && proof.Valid()
}

// PruneAbsenceProof is negative inventory evidence minted by a projected
// ReconciliationSweep.
// It cannot be constructed or inspected outside placement, cannot survive a
// Store reopen, and is invalidated when a newer inventory session begins. Its
// zero value is invalid.
type PruneAbsenceProof struct {
	store       *Store
	coordinator *operationCoordinatorMarker
	fence       inventoryFence
	projection  *inventoryProjectionMarker
	record      RecordRevision
	evidence    inventory.Snapshot
}

// Valid reports only structural validity. The joined coordinator revalidates
// the live inventory epoch, registered snapshot, and exact record revision in
// one Store critical section immediately before deletion.
func (proof PruneAbsenceProof) Valid() bool {
	return proof.store != nil && proof.coordinator != nil && proof.projection != nil &&
		proof.fence.valid() &&
		proof.fence.issuer == proof.store && proof.record.Valid() &&
		proof.record.issuer == proof.store.recordIssuer &&
		proof.evidence.Present() &&
		proof.coordinator == proof.store.operationCoordinator
}

// AttemptToken is the exclusive capability for settling one durable
// write-ahead attempt. Its private fields bind the settlement to the issuing
// store, lease, backend, operation, and exact record revision. The zero value
// is invalid.
type AttemptToken struct {
	issuer                 *Store
	leaseUUID              string
	backendName            string
	operationID            operation.OperationID
	operationKind          operation.Kind
	restoreSourceLeaseUUID string
	payloadFingerprint     PayloadFingerprint
	requestSnapshot        BackendRequestSnapshot
	callbackPair           CallbackPair
	revision               RecordRevision
}

// Valid reports whether the token contains every fact required to identify a
// typed write-ahead attempt. The issuing store still performs an exact CAS.
func (token AttemptToken) Valid() bool {
	return token.issuer != nil && token.leaseUUID != "" && token.backendName != "" &&
		validAttemptMetadata(
			token.leaseUUID, token.operationID, token.operationKind,
			token.restoreSourceLeaseUUID, token.payloadFingerprint,
			token.requestSnapshot, token.callbackPair,
		) && token.revision.Valid() &&
		token.revision.issuer == token.issuer.recordIssuer &&
		token.revision.leaseUUID == token.leaseUUID
}

// PayloadFingerprint is the exact SHA-256 identity of a payload-bearing
// provision request. Private storage makes malformed lengths unconstructable;
// the zero value explicitly means the provision request carries no payload.
// Restore admission has a distinct API and rejects a nonzero fingerprint.
type PayloadFingerprint struct {
	sha256  [sha256.Size]byte
	present bool
}

// BackendRequestSnapshot is the immutable portion of the exact backend
// request that remains authoritative across provider restart. Tenant,
// provider, and lease items are reconstructed from this snapshot rather than
// from mutable chain projection (notably LeaseItem.CustomDomain). The private
// canonical representation keeps the type comparable for exact CAS tokens;
// the zero value is invalid.
type BackendRequestSnapshot struct {
	tenant       string
	providerUUID string
	itemsJSON    string
}

// newBackendRequestSnapshot validates and detaches the complete persisted
// representation. It is private because a production caller must never select
// provider authority independently from the Store that will persist it.
func newBackendRequestSnapshot(
	tenant string,
	providerUUID string,
	items []backend.LeaseItem,
) (BackendRequestSnapshot, error) {
	if !utf8.ValidString(tenant) {
		return BackendRequestSnapshot{}, errors.New("backend request tenant is not valid UTF-8")
	}
	if strings.TrimSpace(tenant) == "" {
		return BackendRequestSnapshot{}, errors.New("backend request tenant is required")
	}
	if !utf8.ValidString(providerUUID) {
		return BackendRequestSnapshot{}, errors.New("backend request provider UUID is not valid UTF-8")
	}
	if strings.TrimSpace(providerUUID) == "" {
		return BackendRequestSnapshot{}, errors.New("backend request provider UUID is required")
	}
	if len(items) == 0 {
		return BackendRequestSnapshot{}, errors.New("backend request items are required")
	}
	for index, item := range items {
		for _, field := range [...]struct {
			name  string
			value string
		}{
			{name: "SKU", value: item.SKU},
			{name: "service name", value: item.ServiceName},
			{name: "custom domain", value: item.CustomDomain},
		} {
			if !utf8.ValidString(field.value) {
				return BackendRequestSnapshot{}, fmt.Errorf(
					"backend request item %d %s is not valid UTF-8", index, field.name,
				)
			}
		}
		if strings.TrimSpace(item.SKU) == "" {
			return BackendRequestSnapshot{}, fmt.Errorf("backend request item %d has no SKU", index)
		}
	}
	if _, err := backend.ValidateOperationQuantities(items); err != nil {
		return BackendRequestSnapshot{}, fmt.Errorf("backend request quantities: %w", err)
	}
	encoded, err := json.Marshal(items)
	if err != nil {
		return BackendRequestSnapshot{}, fmt.Errorf("encode backend request items: %w", err)
	}
	return BackendRequestSnapshot{
		tenant: tenant, providerUUID: providerUUID, itemsJSON: string(encoded),
	}, nil
}

// MintBackendRequestSnapshot binds a deployable lease's tenant and items to
// this Store's exact durable provider authority. The provider UUID is
// deliberately not an input, making a cross-provider backend request
// unconstructable at production call sites. The lease must be a
// DeployableLease, which only BillingPolicy.Classify issues: every provision
// and restore request, fresh or redelivered from a durable attempt, is
// rebuilt from a snapshot minted here, so a billing-only lease can never
// reach a backend. The zero Store, the zero DeployableLease and withdrawn
// runtime authority fail closed.
func (s *Store) MintBackendRequestSnapshot(lease DeployableLease) (BackendRequestSnapshot, error) {
	if s == nil {
		return BackendRequestSnapshot{}, errors.New("placement store is required")
	}
	if !lease.valid() {
		return BackendRequestSnapshot{}, errors.New("backend request needs a lease classified as deployable")
	}
	if err := s.reattestRuntimeAuthority(); err != nil {
		return BackendRequestSnapshot{}, err
	}
	s.mu.RLock()
	providerUUID := s.providerUUID
	s.mu.RUnlock()
	return newBackendRequestSnapshot(lease.lease.Tenant, providerUUID, leaseitems.FromLease(&lease.lease))
}

// Valid reports whether the snapshot contains one complete exact request.
func (snapshot BackendRequestSnapshot) Valid() bool {
	return snapshot.tenant != "" && snapshot.providerUUID != "" && snapshot.itemsJSON != ""
}

// Tenant returns the exact tenant sent to the backend.
func (snapshot BackendRequestSnapshot) Tenant() string {
	if !snapshot.Valid() {
		return ""
	}
	return snapshot.tenant
}

// ProviderUUID returns the exact provider identity sent to the backend.
func (snapshot BackendRequestSnapshot) ProviderUUID() string {
	if !snapshot.Valid() {
		return ""
	}
	return snapshot.providerUUID
}

// Items returns a detached copy of the exact ordered backend item list.
func (snapshot BackendRequestSnapshot) Items() []backend.LeaseItem {
	if !snapshot.Valid() {
		return nil
	}
	var items []backend.LeaseItem
	if err := json.Unmarshal([]byte(snapshot.itemsJSON), &items); err != nil {
		// Only the constructor and strict durable decoder can populate itemsJSON.
		// Preserve the safe-zero contract if an internal invariant is ever broken.
		return nil
	}
	return items
}

// NewPayloadFingerprint constructs an exact request fingerprint. Empty input
// is not accepted: callers represent a payloadless request with the explicit
// zero PayloadFingerprint value.
func NewPayloadFingerprint(hash []byte) (PayloadFingerprint, error) {
	if len(hash) != sha256.Size {
		return PayloadFingerprint{}, fmt.Errorf(
			"payload fingerprint must be %d bytes", sha256.Size,
		)
	}
	var fingerprint PayloadFingerprint
	copy(fingerprint.sha256[:], hash)
	fingerprint.present = true
	return fingerprint, nil
}

// Valid reports whether this fingerprint identifies a payload-bearing request.
// The zero value deliberately reports false and means payloadless.
func (fingerprint PayloadFingerprint) Valid() bool {
	return fingerprint.present
}

// Bytes returns a detached hash value, or nil for a payloadless fingerprint.
func (fingerprint PayloadFingerprint) Bytes() []byte {
	if !fingerprint.Valid() {
		return nil
	}
	return append([]byte(nil), fingerprint.sha256[:]...)
}

// String returns the canonical lowercase wire form, or empty for payloadless.
func (fingerprint PayloadFingerprint) String() string {
	if !fingerprint.Valid() {
		return ""
	}
	return hex.EncodeToString(fingerprint.sha256[:])
}

// CallbackPair is the exact operation/lifecycle destination persisted before a
// backend call. The private fields are constructible only after both URLs prove
// they carry the expected, mutually exclusive typed generation. The zero value
// is invalid; callback-base changes after restart cannot rewrite an Attempt.
type CallbackPair struct {
	operationID  operation.OperationID
	operationURL string
	lifecycleURL string
}

// newCallbackPair validates and binds exact persisted callback destinations.
// Runtime construction goes through CallbackRouteFactory.ForOperation so a
// caller cannot select a second origin; this private validator is retained for
// decoding the immutable URL pair written by an earlier process.
func newCallbackPair(
	id operation.OperationID,
	operationURL string,
	lifecycleURL string,
) (CallbackPair, error) {
	if !id.Valid() {
		return CallbackPair{}, operation.ErrInvalidID
	}
	wantLifecycle, err := lifecycle.FromOperationID(id)
	if err != nil {
		return CallbackPair{}, err
	}
	if err := validateCallbackDestination(operationURL, id, lifecycle.ID{}); err != nil {
		return CallbackPair{}, fmt.Errorf("operation callback destination: %w", err)
	}
	if err := validateCallbackDestination(
		lifecycleURL, operation.OperationID{}, wantLifecycle,
	); err != nil {
		return CallbackPair{}, fmt.Errorf("lifecycle callback destination: %w", err)
	}
	if _, err := backend.ResolveLifecycleCallbackURL(operationURL, lifecycleURL); err != nil {
		return CallbackPair{}, fmt.Errorf("callback pair is not an exact derivation: %w", err)
	}
	return CallbackPair{
		operationID: id, operationURL: operationURL, lifecycleURL: lifecycleURL,
	}, nil
}

func validateCallbackDestination(
	raw string,
	wantOperation operation.OperationID,
	wantLifecycle lifecycle.ID,
) error {
	if raw == "" {
		return errors.New("URL is empty")
	}
	endpoint, err := callbackurl.ParseEndpoint(raw)
	if err != nil {
		return err
	}
	values, err := url.ParseQuery(endpoint.RawQuery())
	if err != nil {
		return fmt.Errorf("parse query: %w", err)
	}
	operationID, operationPresent, err := operation.ParseQuery(values)
	if err != nil {
		return err
	}
	lifecycleID, lifecyclePresent, err := lifecycle.ParseQuery(values)
	if err != nil {
		return err
	}
	if wantOperation.Valid() {
		if !operationPresent || operationID != wantOperation || lifecyclePresent {
			return errors.New("URL does not carry only the exact operation ID")
		}
		return nil
	}
	if !wantLifecycle.Valid() || !lifecyclePresent || lifecycleID != wantLifecycle || operationPresent {
		return errors.New("URL does not carry only the exact lifecycle ID")
	}
	return nil
}

// Valid reports whether the pair contains two exact destinations for id.
func (pair CallbackPair) ValidFor(id operation.OperationID) bool {
	return id.Valid() && pair.operationID == id && pair.operationURL != "" && pair.lifecycleURL != ""
}

// OperationURL returns the exact operation-scoped destination, or empty for an
// invalid pair.
func (pair CallbackPair) OperationURL() string {
	if !pair.ValidFor(pair.operationID) {
		return ""
	}
	return pair.operationURL
}

// LifecycleURL returns the exact observation-scoped destination, or empty for
// an invalid pair.
func (pair CallbackPair) LifecycleURL() string {
	if !pair.ValidFor(pair.operationID) {
		return ""
	}
	return pair.lifecycleURL
}

// AttemptMetadata is the immutable identity needed to reconstruct one exact
// backend request after process restart. It contains capability-bearing
// callback URLs and belongs to the placement database's sensitive operational
// state. Its fields are private so a caller cannot manufacture a restore
// without a source or attach a source to a provision. The zero value is invalid.
type AttemptMetadata struct {
	operationID            operation.OperationID
	operationKind          operation.Kind
	restoreSourceLeaseUUID string
	payloadFingerprint     PayloadFingerprint
	requestSnapshot        BackendRequestSnapshot
	callbackPair           CallbackPair
}

// Valid reports whether metadata describes one complete provision or restore
// operation. Target-specific invariants are rechecked by the issuing Placement
// or AttemptClaim before metadata is exposed.
func (metadata AttemptMetadata) Valid() bool {
	return metadata.operationID.Valid() && metadata.operationKind.Valid() &&
		metadata.requestSnapshot.Valid() &&
		metadata.callbackPair.ValidFor(metadata.operationID) &&
		((metadata.operationKind == operation.KindProvision &&
			metadata.restoreSourceLeaseUUID == "") ||
			(metadata.operationKind == operation.KindRestore &&
				metadata.restoreSourceLeaseUUID != "" &&
				!metadata.payloadFingerprint.Valid()))
}

// RequestSnapshot returns the exact durable backend request facts. Invalid
// metadata returns the invalid safe-zero snapshot.
func (metadata AttemptMetadata) RequestSnapshot() BackendRequestSnapshot {
	if !metadata.Valid() {
		return BackendRequestSnapshot{}
	}
	return metadata.requestSnapshot
}

// CallbackPair returns the exact durable callback destinations. Invalid
// metadata returns the invalid zero pair.
func (metadata AttemptMetadata) CallbackPair() CallbackPair {
	if !metadata.Valid() {
		return CallbackPair{}
	}
	return metadata.callbackPair
}

// PayloadFingerprint returns the exact payload identity for a valid provision
// attempt. Payloadless provisions, restores, and invalid metadata return zero.
func (metadata AttemptMetadata) PayloadFingerprint() PayloadFingerprint {
	if !metadata.Valid() || metadata.operationKind != operation.KindProvision {
		return PayloadFingerprint{}
	}
	return metadata.payloadFingerprint
}

// OperationID returns the exact callback operation identity. Invalid metadata
// returns the safe zero ID.
func (metadata AttemptMetadata) OperationID() operation.OperationID {
	if !metadata.Valid() {
		return operation.OperationID{}
	}
	return metadata.operationID
}

// Kind returns the exact operation protocol. Invalid metadata returns the
// safe-zero KindInvalid value.
func (metadata AttemptMetadata) Kind() operation.Kind {
	if !metadata.Valid() {
		return operation.KindInvalid
	}
	return metadata.operationKind
}

// RestoreSourceLeaseUUID returns the source only for valid restore metadata.
// Provision and invalid metadata return an empty string.
func (metadata AttemptMetadata) RestoreSourceLeaseUUID() string {
	if !metadata.Valid() || metadata.operationKind != operation.KindRestore {
		return ""
	}
	return metadata.restoreSourceLeaseUUID
}

func validAttemptMetadata(
	targetLeaseUUID string,
	operationID operation.OperationID,
	kind operation.Kind,
	restoreSourceLeaseUUID string,
	payloadFingerprint PayloadFingerprint,
	requestSnapshot BackendRequestSnapshot,
	callbackPair CallbackPair,
) bool {
	metadata := AttemptMetadata{
		operationID:            operationID,
		operationKind:          kind,
		restoreSourceLeaseUUID: restoreSourceLeaseUUID,
		payloadFingerprint:     payloadFingerprint,
		requestSnapshot:        requestSnapshot,
		callbackPair:           callbackPair,
	}
	return targetLeaseUUID != "" && metadata.Valid() &&
		(kind != operation.KindRestore || restoreSourceLeaseUUID != targetLeaseUUID)
}

// AttemptClaim is the exclusive process-local capability for settling one
// durable operation generation after its registry record has been lost. The
// authority is either the unresolved attempt or the exact lifecycle generation
// produced by matching paired-generation inventory. The claim fences callback
// recovery and inventory while chain settlement is in progress. Its private
// fields bind it to the issuing store and exact record revision, and its nonce
// prevents ABA reuse after release. The zero value is invalid.
type AttemptClaim struct {
	issuer                 *Store
	leaseUUID              string
	backendName            string
	operationID            operation.OperationID
	operationKind          operation.Kind
	restoreSourceLeaseUUID string
	payloadFingerprint     PayloadFingerprint
	requestSnapshot        BackendRequestSnapshot
	callbackPair           CallbackPair
	revision               RecordRevision
	nonce                  uint64
	kind                   attemptClaimKind
	// sameBackendOwner records that placement contains positive ownership
	// evidence for backendName alongside this operation generation. It does not
	// prove that the attempted generation succeeded or that the chain is ACTIVE.
	sameBackendOwner bool
}

type attemptClaimKind uint8

const (
	attemptClaimInvalid attemptClaimKind = iota
	attemptClaimUnresolved
	attemptClaimConfirmedGeneration
)

func (kind attemptClaimKind) valid() bool {
	return kind == attemptClaimUnresolved || kind == attemptClaimConfirmedGeneration
}

// Valid reports whether the claim carries every fact needed to identify one
// exact durable operation generation. The issuing store checks its reservation
// and performs a record-revision CAS when consuming it.
func (claim AttemptClaim) Valid() bool {
	return claim.issuer != nil && claim.leaseUUID != "" && claim.backendName != "" &&
		validAttemptMetadata(
			claim.leaseUUID, claim.operationID, claim.operationKind,
			claim.restoreSourceLeaseUUID, claim.payloadFingerprint,
			claim.requestSnapshot, claim.callbackPair,
		) && claim.revision.Valid() && claim.nonce != 0 &&
		claim.kind.valid() &&
		(claim.kind != attemptClaimConfirmedGeneration || claim.sameBackendOwner) &&
		claim.revision.issuer == claim.issuer.recordIssuer &&
		claim.revision.leaseUUID == claim.leaseUUID
}

// Metadata returns the exact durable operation identity bound to the claim.
// An invalid claim returns an invalid safe-zero value.
func (claim AttemptClaim) Metadata() AttemptMetadata {
	if !claim.Valid() {
		return AttemptMetadata{}
	}
	return AttemptMetadata{
		operationID:            claim.operationID,
		operationKind:          claim.operationKind,
		restoreSourceLeaseUUID: claim.restoreSourceLeaseUUID,
		payloadFingerprint:     claim.payloadFingerprint,
		requestSnapshot:        claim.requestSnapshot,
		callbackPair:           claim.callbackPair,
	}
}

// Backend returns the store-owned backend bound to the durable generation. An
// invalid claim returns an empty backend.
func (claim AttemptClaim) Backend() string {
	if !claim.Valid() {
		return ""
	}
	return claim.backendName
}

// HasSameBackendOwner reports positive placement evidence for the claimed
// backend. It does not prove that the attempted generation succeeded or that
// the chain lease is ACTIVE; callback recovery must re-read chain state before
// treating a failure as stale.
func (claim AttemptClaim) HasSameBackendOwner() bool {
	return claim.Valid() && claim.sameBackendOwner
}

// RestoreClaim is the exclusive capability for settling one synchronous
// restore dispatch. Its private fields bind it to the issuing store, exact
// source record, target attempt, backend, operation, and process-local nonce.
// The zero value is invalid.
//
// The source claim is intentionally process-local and short-lived: it fences
// source mutation only until the backend synchronously accepts, refuses, or
// returns an ambiguous outcome. The target attempt remains durable across
// process restarts and is the authority after dispatch returns.
type RestoreClaim struct {
	issuer          *Store
	sourceLeaseUUID string
	targetLeaseUUID string
	backendName     string
	operationID     operation.OperationID
	requestSnapshot BackendRequestSnapshot
	callbackPair    CallbackPair
	sourceRevision  RecordRevision
	targetRevision  RecordRevision
	nonce           uint64
}

// Valid reports whether the claim carries every fact required to identify an
// exact restore dispatch. The issuing store still checks its live reservation
// before consuming the claim.
func (claim RestoreClaim) Valid() bool {
	return claim.issuer != nil && claim.sourceLeaseUUID != "" &&
		claim.targetLeaseUUID != "" && claim.sourceLeaseUUID != claim.targetLeaseUUID &&
		claim.backendName != "" && claim.operationID.Valid() &&
		claim.requestSnapshot.Valid() &&
		claim.callbackPair.ValidFor(claim.operationID) &&
		claim.sourceRevision.Valid() && claim.targetRevision.Valid() && claim.nonce != 0 &&
		claim.sourceRevision.issuer == claim.issuer.recordIssuer &&
		claim.sourceRevision.leaseUUID == claim.sourceLeaseUUID &&
		claim.targetRevision.issuer == claim.issuer.recordIssuer &&
		claim.targetRevision.leaseUUID == claim.targetLeaseUUID
}

// Backend returns the confirmed source owner bound to the claim. An invalid
// claim returns an empty backend.
func (claim RestoreClaim) Backend() string {
	if !claim.Valid() {
		return ""
	}
	return claim.backendName
}

// Placement is an immutable snapshot of one cached placement record. Backend
// is the last positively observed owner. Attempt is a write-ahead record of a
// backend call whose outcome is not yet known. SetAt is the record's first-seen
// time and gates orphan pruning.
//
// State and revision deliberately remain opaque. Callers use State and
// Revision to make decisions without being able to mutate store-owned metadata.
type Placement struct {
	Backend string
	Attempt string
	SetAt   time.Time
	// Conflict is a durable quarantine marker: more than one backend reported
	// positive ownership, so no individual backend/status is authoritative.
	Conflict bool
	// ConflictBackends is the sorted durable set of backends that have been
	// positively identified as possible owners while Conflict is true. Keeping
	// the names is essential across restart/reconfiguration: a backend removed
	// from the current router must remain an unresolved deprovision candidate,
	// rather than disappearing from the evidence simply because it is offline.
	ConflictBackends []string
	// ConflictOwnersUnknown marks a legacy or malformed conflict whose complete
	// candidate set was not persisted. Such a record remains fail-closed until an
	// operator resolves it; a complete view of only the current configuration
	// cannot prove that a former owner is gone.
	ConflictOwnersUnknown bool
	// untrustedPositive distinguishes a complete set of rejected positive
	// reporters from a legacy conflict whose owner set is unknown. It remains
	// private so callers cannot manufacture a resolvable quarantine.
	untrustedPositive bool
	// lostBackend names the retired backend whose lost storage held this
	// lease. A lost placement is also unusable, so every caller that does not
	// ask fails closed; only the explicit retirement paths close, prune, or
	// report it.
	lostBackend string

	unusable bool
	revision uint64
	// recordRevision is attached only to immutable snapshots returned by a Store.
	// It is neither persisted nor trusted independently by another store.
	recordRevision RecordRevision
	// attemptOperationID is present only for attempts begun through the typed
	// API. Every typed attempt also carries an exact kind and, for restore, the
	// authorized source lease UUID. Incomplete combinations decode unusably.
	attemptOperationID            operation.OperationID
	attemptOperationKind          operation.Kind
	attemptRestoreSourceLeaseUUID string
	attemptPayloadFingerprint     PayloadFingerprint
	attemptRequestSnapshot        BackendRequestSnapshot
	attemptCallbackPair           CallbackPair
}

func clonePlacement(placement Placement) Placement {
	placement.ConflictBackends = slices.Clone(placement.ConflictBackends)
	return placement
}

func clonePlacements(input map[string]Placement) map[string]Placement {
	output := make(map[string]Placement, len(input))
	for leaseUUID, placement := range input {
		output[leaseUUID] = clonePlacement(placement)
	}
	return output
}

// LostBackend reports the retired backend whose attested-lost storage held
// this lease. A lost placement is terminal: StateUnusable, never
// re-provisioned, closed or rejected on chain, and pruned after an exact
// terminal chain read.
func (p Placement) LostBackend() (string, bool) {
	return p.lostBackend, p.lostBackend != ""
}

// State returns the placement's derived state. The zero Placement is Absent.
func (p Placement) State() State {
	if p.unusable || p.Conflict {
		return StateUnusable
	}
	if p.Backend != "" {
		return StateConfirmed
	}
	if p.Attempt != "" {
		return StateAttempting
	}
	// Only the completely empty public snapshot is Absent. A timestamp without
	// either placement fact is structurally present but cannot be interpreted.
	if !p.SetAt.IsZero() || p.revision != 0 {
		return StateUnusable
	}
	return StateAbsent
}

// CanResolveUntrustedPositive reports whether a later authoritative positive
// from backendName is the sole fact needed to replace a rejected-observation
// quarantine. The caller must additionally prove complete, identity-valid
// evidence for this lease; this value alone grants no mutation authority.
func (p Placement) CanResolveUntrustedPositive(backendName string) bool {
	return backendName != "" && p.Conflict && p.untrustedPositive &&
		!p.ConflictOwnersUnknown && len(p.ConflictBackends) == 1 &&
		p.ConflictBackends[0] == backendName
}

// representsRetention is the shared semantic rule for preserving a confirmed
// owner and discharging its redundant inventory evidence. Accepted retention
// from that sole owner adds no placement or lifecycle authority. An attempt,
// quarantine, or different reporter is not equivalent to this retained owner.
// Callers must derive reporters from accepted sealed retention evidence.
func (p Placement) representsRetention(reporters []string) bool {
	return p.State() == StateConfirmed && p.Attempt == "" &&
		len(reporters) == 1 && reporters[0] == p.Backend
}

// Revision returns the opaque per-record revision used by conditional writes.
func (p Placement) Revision() uint64 { return p.revision }

// RecordRevision returns the opaque identity of this exact durable snapshot.
// The zero Placement and legacy unrevisioned records return an invalid value.
func (p Placement) RecordRevision() RecordRevision {
	if !p.recordRevision.Valid() || p.recordRevision.value != p.revision {
		return RecordRevision{}
	}
	return p.recordRevision
}

// AttemptOperationID returns the operation identity associated with the
// unresolved attempt. Legacy attempts return an invalid ID.
func (p Placement) AttemptOperationID() operation.OperationID {
	metadata := p.AttemptMetadata()
	if !metadata.Valid() {
		return operation.OperationID{}
	}
	return metadata.OperationID()
}

// AttemptMetadata returns the complete exact-operation identity carried by an
// unresolved attempt. Missing, malformed, and settled attempts return the
// invalid safe-zero value.
func (p Placement) AttemptMetadata() AttemptMetadata {
	if p.Attempt == "" || p.State() == StateUnusable || !validAttemptMetadata(
		p.recordRevision.leaseUUID,
		p.attemptOperationID,
		p.attemptOperationKind,
		p.attemptRestoreSourceLeaseUUID,
		p.attemptPayloadFingerprint,
		p.attemptRequestSnapshot,
		p.attemptCallbackPair,
	) {
		return AttemptMetadata{}
	}
	return AttemptMetadata{
		operationID:            p.attemptOperationID,
		operationKind:          p.attemptOperationKind,
		restoreSourceLeaseUUID: p.attemptRestoreSourceLeaseUUID,
		payloadFingerprint:     p.attemptPayloadFingerprint,
		requestSnapshot:        p.attemptRequestSnapshot,
		callbackPair:           p.attemptCallbackPair,
	}
}

// record is the current bbolt representation. A Store reads no other: v0.13
// raw names and the pre-ENG-335 {backend,set_at} object are unusable rows.
type record struct {
	Schema                 uint8               `json:"schema"`
	Backend                string              `json:"backend"`
	Attempt                string              `json:"attempt,omitempty"`
	OperationID            string              `json:"operation_id,omitempty"`
	OperationKind          string              `json:"operation_kind,omitempty"`
	RestoreSourceLeaseUUID string              `json:"restore_source_lease_uuid,omitempty"`
	PayloadHash            string              `json:"payload_hash,omitempty"`
	Tenant                 string              `json:"tenant,omitempty"`
	ProviderUUID           string              `json:"provider_uuid,omitempty"`
	RequestItems           []backend.LeaseItem `json:"request_items,omitempty"`
	CallbackURL            string              `json:"callback_url,omitempty"`
	LifecycleCallbackURL   string              `json:"lifecycle_callback_url,omitempty"`
	SetAt                  time.Time           `json:"set_at"`
	Revision               uint64              `json:"revision,omitempty"`
	Conflict               bool                `json:"conflict,omitempty"`
	ConflictBackends       []string            `json:"conflict_backends,omitempty"`
	ConflictOwnersUnknown  bool                `json:"conflict_owners_unknown,omitempty"`
	UntrustedPositive      bool                `json:"untrusted_positive,omitempty"`
	// LostBackend is set only by an attested backend retirement: the lease's
	// data lived on that backend's irrecoverably lost storage. Such a record
	// carries no other placement evidence.
	LostBackend string `json:"lost_backend,omitempty"`
}

// Store is a bbolt-backed placement store with an in-memory read cache. All
// writes commit to bbolt before the cache or revision clock is changed.
type Store struct {
	// Completion wakeups carry no authority; the journal remains the work queue.
	maintenanceChanged           chan struct{}
	maintenanceCompletionVersion atomic.Uint64
	maintenanceAccounting        *maintenancePendingAccounting
	db                           *bolt.DB
	cache                        map[string]Placement
	lifecycleCache               map[string]lifecycleCapability
	// inventoryRevisions holds per-lease changes with no new placement
	// revision (deletion or lifecycle retirement). They matter only to
	// snapshots already in flight. A later placement write supersedes them.
	inventoryRevisions map[string]uint64
	// activeSnapshots counts registered inventory cutoffs. More than one caller
	// may begin at the same revision, so a refcount is required before tombstones
	// at that cutoff can be pruned.
	activeSnapshots map[uint64]uint64
	now             func() time.Time
	revision        uint64
	authorityEpoch  uint64
	// currentInventoryProjection makes negative evidence identify one exact
	// successful ReconciliationSweep.Project invocation, not merely a reusable session
	// fence. A second projection through the same session invalidates the first.
	currentInventoryProjection *inventoryProjectionMarker
	// Backend topology and its admission baseline are loaded from the metadata
	// bucket. The baseline remains durable across process restart, but is usable
	// only while it exactly matches the current topology identity.
	providerUUID        string
	backendTopology     []string
	backendTopologySet  map[string]struct{}
	knownBackendNames   map[string]struct{}
	backendStorageIDs   map[string]backendidentity.ID
	callbackRoutes      *CallbackRouteFactory
	topologyFingerprint string
	topologyID          uint64
	baselineFingerprint string
	baselineTopologyID  uint64
	// emptyInventoryBackends is the latest complete inventory's proof that a
	// configured backend reported neither provisions nor retentions. It is
	// usable for removal only while inventoryTopologyID equals topologyID.
	inventoryTopologyID    uint64
	emptyInventoryBackends map[string]struct{}
	// pendingInventorySweepID is written before a sweep performs backend
	// inventory reads and cleared atomically with its successful semantic
	// projection (or by an orderly End that observed no positive at all).
	// recoveryRequired is the process-local interpretation of a marker inherited
	// from, or superseded after, an unfinished sweep: only a complete projection
	// may restore fresh lease side-effect authority in that state.
	inventorySweepSequence    uint64
	pendingInventorySweepID   uint64
	inventoryRecoveryRequired bool
	// inventoryReporters is the durable write-ahead journal of backends whose
	// positives the pending sweep chain may not have projected. It narrows
	// what an inherited marker must re-observe to exactly those reporters.
	inventoryReporters sweepReporterJournal
	inventoryDisputes  map[string]inventoryDispute
	// retiredBackends are the operator-attested retirements carried by every
	// metadata write.
	retiredBackends map[string]retiredBackend
	// fencedBackends are the backends the operator fenced (backends[].fenced;
	// unrelated to the lease barriers this package also calls fences), fixed
	// when the Store is built and validated against the active topology. An
	// operator-fenced backend is never asked for inventory, so interrupted-sweep
	// recovery does not wait for it.
	fencedBackends map[string]struct{}
	// unprojectedFencedReporters is the durable record of fenced reporters
	// whose journaled positives a cleared recovery never re-observed. A live
	// lease with no placement row may live on one of them until it answers
	// both inventories again; retiring it records exactly that.
	unprojectedFencedReporters map[string]struct{}
	// inheritedFencedReporters are the fenced backends that may hold a
	// positive of the sweep chain pending at open. A fenced backend is never
	// asked in this process, so no later chain can involve it.
	inheritedFencedReporters map[string]struct{}
	// unprojectedPositives is the lease-local same-process half of the durable
	// sweep marker. Sweep-owned collection installs typed reporter affinity here
	// before an opaque endpoint receipt returns, so policy code cannot race the
	// observation-to-projection window. A crash loses this map but not the durable
	// pending marker.
	unprojectedPositives map[string]map[uint64]map[inventoryPositiveObservation]struct{}
	// restoreClaims holds one closed reservation stage per source: authorization
	// reserves its exact record before target chain I/O; durable admission then
	// replaces that stage with the full synchronous dispatch claim. The durable
	// target attempt is the authority after dispatch returns or process restart.
	restoreClaims map[string]restoreSourceReservationStage
	restoreNonce  uint64
	// attemptClaims are process-local reservations issued only when an
	// authenticated callback names an exact unresolved attempt or confirmed
	// lifecycle generation but its ephemeral Registry record is gone.
	// ReconciliationSweep.Project observes these claims and fences all submitted evidence
	// until chain and placement settlement finish.
	attemptClaims map[string]AttemptClaim
	attemptNonce  uint64
	recordIssuer  uint64
	// operationCoordinator is a one-shot construction binding. Callback and
	// timeout placement settlement must pass through that exact Registry/Store
	// pair rather than presenting caller-assembled lease/backend/operation tuples.
	operationCoordinator *operationCoordinatorMarker
	// boundOperationCoordinator retains the concrete one-to-one composition so
	// independently constructed application services can reuse the same joined
	// authority without attempting to bind either half a second time.
	boundOperationCoordinator *OperationCoordinator
	// inventoryEvidence is bound atomically with reconciliation's chain reader
	// and recovery executor. Only snapshots from that exact collector/topology
	// can mint or preserve destructive absence authority.
	inventoryEvidence  inventory.Binding
	inventoryProjector *inventoryProjector
	// runtimeAuthorityFile retains the exact database inode opened by bbolt.
	// Every authority-bearing read and write re-attests runtimeAuthorityPath
	// against it; runtimeAuthorityGate permanently withdraws authority after a
	// pathname mismatch or an indeterminate commit outcome and linearizes that
	// withdrawal with already-admitted write boundaries.
	runtimeAuthorityPath   string
	runtimeAuthorityFile   *os.File
	runtimeAuthorityGate   *storeauthority.Gate
	runtimeAuthorityMu     sync.RWMutex
	runtimeAuthorityClosed bool
	mu                     sync.RWMutex
	closeOnce              sync.Once
	closeErr               error
}

// Option configures a Store at construction.
type Option func(*Store)

// WithClock replaces the clock that stamps the store's durable records. It
// defaults to time.Now, and a nil clock keeps the default.
//
// The daemon passes no clock. The option is only used in tests, which date
// records in the past or move time themselves. It stays in production code
// as Go's usual shape for a replaceable clock, a default plus an option, and
// is exempted by name in internal/testutil/no_test_only_code_test.go.
func WithClock(now func() time.Time) Option {
	return func(s *Store) { s.now = now }
}

// WithCallbackRouteFactory binds the sole validated callback origin to this
// store for its entire lifetime. Every operation and lifecycle route is then
// derived from the same construction-time authority; purpose facets cannot be
// paired with another origin later.
func WithCallbackRouteFactory(factory *CallbackRouteFactory) Option {
	return func(s *Store) {
		if factory != nil && factory.Valid() {
			s.callbackRoutes = factory
		}
	}
}

// WithFencedBackends names the backends the operator fenced for this process
// (backends[].fenced). Each must be in the durable active topology; the set
// cannot change for the Store's lifetime.
func WithFencedBackends(names []string) Option {
	return func(s *Store) {
		s.fencedBackends = make(map[string]struct{}, len(names))
		for _, backendName := range names {
			s.fencedBackends[backendName] = struct{}{}
		}
	}
}

// ErrPreparationRequired means the placement database is empty or still has the
// v0.13 layout. This release cannot convert a v0.13 database: only the 0.14
// line's placement-preflight can, so a provider upgrades through the final 0.14
// release first.
var ErrPreparationRequired = errors.New("placement database is not in the current layout")

func canonicalLeaseUUID(value string) bool {
	parsed, err := uuid.Parse(value)
	return err == nil && parsed != uuid.Nil && parsed.String() == value
}

// OpenStore opens an existing placement authority in the current layout without
// creating a file, bucket, schema, or migration write. Production startup uses
// this boundary: an absent or empty database, or one still in the v0.13 layout,
// fails before any durable byte can change.
func OpenStore(dbPath, providerUUID string, opts ...Option) (*Store, error) {
	if dbPath == "" {
		return nil, fmt.Errorf("placement db path is required")
	}
	if !canonicalLeaseUUID(providerUUID) {
		return nil, fmt.Errorf("%w: configured provider UUID %q is not canonical",
			ErrProviderAuthorityMismatch, providerUUID)
	}
	info, err := os.Lstat(dbPath)
	if err != nil {
		return nil, fmt.Errorf("stat placement db: %w", err)
	}
	if err := validatePlacementAuthorityFile(dbPath, info); err != nil {
		return nil, err
	}
	if info.Size() == 0 {
		return nil, fmt.Errorf("%w: placement database is empty", ErrPreparationRequired)
	}

	db, err := bolt.Open(dbPath, 0o600, &bolt.Options{
		Timeout:         5 * time.Second,
		InitialMmapSize: liveStoreInitialMmapSize,
		OpenFile: func(name string, flag int, mode os.FileMode) (*os.File, error) {
			// #nosec G304 -- dbPath is an absolute clean operator-supplied path;
			// the database is opened without create and checked against the inode
			// obtained before bbolt was invoked.
			if name != dbPath {
				return nil, errors.New("bbolt requested an unexpected placement database path")
			}
			file, openErr := openPlacementAuthorityFileNoFollow(name, flag&^os.O_CREATE, mode)
			if openErr != nil {
				return nil, openErr
			}
			openedInfo, statErr := file.Stat()
			validationErr := validatePlacementAuthorityFile(name, openedInfo)
			if statErr != nil || validationErr != nil || !os.SameFile(info, openedInfo) {
				_ = file.Close()
				if statErr != nil {
					return nil, fmt.Errorf("stat opened placement db: %w", statErr)
				}
				if validationErr != nil {
					return nil, validationErr
				}
				return nil, errors.New("placement db changed between validation and open")
			}
			return file, nil
		},
	})
	if err != nil {
		return nil, fmt.Errorf("open existing placement db: %w", err)
	}
	if err := db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(metadataBucketName) == nil {
			return fmt.Errorf(
				"%w: a v0.13 database is converted by the final 0.14 release, not by this one",
				ErrPreparationRequired,
			)
		}
		return verifyAuthorityBuckets(tx)
	}); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("verify prepared placement db: %w", err)
	}
	store, err := loadStoreWithExpectedAuthority(
		db, info, verifiedAuthoritySchema{db: db}, opts...,
	)
	if err != nil {
		return nil, err
	}
	if err := store.VerifyProviderUUID(providerUUID); err != nil {
		_ = store.Close()
		return nil, err
	}
	return store, nil
}

// loadStore builds the in-memory authority from an already-open, initialized
// database without performing any schema or migration writes. It takes
// ownership of db and closes it on failure. Offline repair openers can use this
// only after their own strict existing-schema checks.
// verifiedAuthoritySchema is a package-local construction token. A Store can
// be materialized only after the exact current bucket and row schemas have been
// checked against the same open database handle. The db identity prevents a
// proof obtained for one authority file from being replayed against another.
type verifiedAuthoritySchema struct {
	db *bolt.DB
}

func loadStore(db *bolt.DB, opts ...Option) (*Store, error) {
	if db == nil {
		return nil, errors.New("placement db is required")
	}
	if err := db.View(verifyAuthorityBuckets); err != nil {
		return nil, err
	}
	return loadStoreWithExpectedAuthority(
		db, nil, verifiedAuthoritySchema{db: db}, opts...,
	)
}

func loadStoreWithExpectedAuthority(
	db *bolt.DB,
	expected os.FileInfo,
	verified verifiedAuthoritySchema,
	opts ...Option,
) (*Store, error) {
	if db == nil {
		return nil, errors.New("placement db is required")
	}
	if verified.db != db {
		_ = db.Close()
		return nil, errors.New("placement authority schema was not verified")
	}
	cache := make(map[string]Placement)
	var lifecycleCache map[string]lifecycleCapability
	var maintenanceAccounting *maintenancePendingAccounting
	var revision uint64
	var metadata topologyMetadata
	if err := db.View(func(tx *bolt.Tx) error {
		var err error
		metadata, err = loadTopologyMetadata(tx)
		if err != nil {
			return err
		}
		b := tx.Bucket(bucketName)
		if err := b.ForEach(func(k, v []byte) error {
			p := decodeRecord(string(k), v)
			if p.attemptRequestSnapshot.Valid() &&
				p.attemptRequestSnapshot.ProviderUUID() != metadata.ProviderUUID {
				return fmt.Errorf(
					"%w: lease %q backend request belongs to %q, store belongs to %q",
					ErrProviderAuthorityMismatch, string(k),
					p.attemptRequestSnapshot.ProviderUUID(), metadata.ProviderUUID,
				)
			}
			cache[string(k)] = p
			if p.revision > revision {
				revision = p.revision
			}
			return nil
		}); err != nil {
			return err
		}
		lifecycleCache, err = loadLifecycleCapabilities(tx)
		if err != nil {
			return err
		}
		quarantineLifecycleBindings(cache, lifecycleCache)
		maintenanceAccounting, err = loadMaintenanceAccounting(tx)
		return err
	}); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed to load placement store: %w", err)
	}
	backendStorageIDs := make(map[string]backendidentity.ID, len(metadata.KnownBackendStorageIDs))
	for backendName, encodedID := range metadata.KnownBackendStorageIDs {
		id, err := backendidentity.Parse(encodedID)
		if err != nil {
			_ = db.Close()
			return nil, fmt.Errorf(
				"failed to load backend storage identity for %q: %w", backendName, err,
			)
		}
		backendStorageIDs[backendName] = id
	}

	recordIssuer := recordIssuerSequence.Add(1)
	if recordIssuer == 0 {
		_ = db.Close()
		return nil, errors.New("placement record capability issuer exhausted")
	}
	authorityPath, authorityFile, err := openRuntimeAuthorityIdentity(db, expected)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("bind placement runtime authority: %w", err)
	}
	authorityGate, err := storeauthority.New(
		func(err error) bool {
			return errors.Is(err, ErrRuntimeAuthorityUnavailable) ||
				errors.Is(err, errBoltCommitOutcomeUnknown)
		},
		func(failure error) {
			slog.Error("placement runtime authority withdrawn", "error", failure)
		},
	)
	if err != nil {
		_ = authorityFile.Close()
		_ = db.Close()
		return nil, fmt.Errorf("construct placement runtime authority gate: %w", err)
	}
	s := &Store{
		maintenanceChanged:    make(chan struct{}, 1),
		maintenanceAccounting: maintenanceAccounting,
		db:                    db,
		cache:                 cache,
		lifecycleCache:        lifecycleCache,
		inventoryRevisions:    make(map[string]uint64),
		activeSnapshots:       make(map[uint64]uint64),
		unprojectedPositives:  make(map[string]map[uint64]map[inventoryPositiveObservation]struct{}),
		now:                   time.Now,
		revision:              revision,
		authorityEpoch:        1,
		providerUUID:          metadata.ProviderUUID,
		backendTopology:       slices.Clone(metadata.Topology),
		backendTopologySet: func() map[string]struct{} {
			set := make(map[string]struct{}, len(metadata.Topology))
			for _, backendName := range metadata.Topology {
				set[backendName] = struct{}{}
			}
			return set
		}(),
		knownBackendNames: func() map[string]struct{} {
			set := make(map[string]struct{}, len(metadata.KnownBackends))
			for _, backendName := range metadata.KnownBackends {
				set[backendName] = struct{}{}
			}
			return set
		}(),
		backendStorageIDs:         backendStorageIDs,
		topologyFingerprint:       metadata.TopologyFingerprint,
		topologyID:                metadata.TopologyID,
		baselineFingerprint:       metadata.BaselineFingerprint,
		baselineTopologyID:        metadata.BaselineTopologyID,
		inventoryTopologyID:       metadata.InventoryTopologyID,
		inventorySweepSequence:    metadata.InventorySweepSequence,
		pendingInventorySweepID:   metadata.PendingInventorySweepID,
		inventoryRecoveryRequired: metadata.PendingInventorySweepID != 0,
		inventoryReporters:        sweepReporterJournalFromMetadata(metadata),
		inventoryDisputes:         metadata.InventoryDisputes,
		retiredBackends:           cloneRetiredBackends(metadata.RetiredBackends),
		unprojectedFencedReporters: func() map[string]struct{} {
			set := make(map[string]struct{}, len(metadata.UnprojectedFencedReporters))
			for _, backendName := range metadata.UnprojectedFencedReporters {
				set[backendName] = struct{}{}
			}
			return set
		}(),
		emptyInventoryBackends: func() map[string]struct{} {
			set := make(map[string]struct{}, len(metadata.EmptyInventoryBackends))
			for _, backendName := range metadata.EmptyInventoryBackends {
				set[backendName] = struct{}{}
			}
			return set
		}(),
		restoreClaims:        make(map[string]restoreSourceReservationStage),
		attemptClaims:        make(map[string]AttemptClaim),
		recordIssuer:         recordIssuer,
		runtimeAuthorityPath: authorityPath,
		runtimeAuthorityFile: authorityFile,
		runtimeAuthorityGate: authorityGate,
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.now == nil {
		s.now = time.Now
	}
	if err := s.validateFencedBackends(); err != nil {
		_ = s.Close()
		return nil, err
	}
	s.inheritedFencedReporters = s.inheritedFencedReportersAtOpen()
	s.publishUnprojectedFencedReporters()
	s.setInventoryRecoveryRequiredLocked(s.inventoryRecoveryRequired)
	if s.inventoryRecoveryRequired {
		s.logInventoryRecoveryPendingLocked()
	}
	s.logInheritedFencedReporters()
	return s, nil
}

// decodeRecord parses only the explicit current schema. Legacy raw names and
// versionless pre-ENG-335 objects remain present but Unusable.
func decodeRecord(leaseUUID string, v []byte) Placement {
	r, fields, err := decodeCurrentPlacementRecord(v)
	if err != nil {
		return unusableRecord(leaseUUID, err)
	}
	if r.LostBackend != "" {
		return decodeLostRecord(leaseUUID, r)
	}

	operationID, operationErr := decodeOperationID(r.OperationID)
	operationKind, kindErr := decodeOperationKind(r.OperationKind)
	payloadFingerprint, fingerprintErr := decodePayloadFingerprint(r.PayloadHash)
	requestItemsRaw, requestItemsPresent := fields["request_items"]
	requestSnapshot, requestErr := decodeBackendRequestSnapshot(
		r.Tenant, r.ProviderUUID, r.RequestItems, requestItemsRaw, requestItemsPresent,
	)
	callbackPair, callbackErr := decodeCallbackPair(
		operationID, r.CallbackURL, r.LifecycleCallbackURL,
	)
	p := Placement{
		Backend:                       r.Backend,
		Attempt:                       r.Attempt,
		SetAt:                         r.SetAt,
		Conflict:                      r.Conflict,
		ConflictBackends:              normalizeBackendNames(r.ConflictBackends),
		ConflictOwnersUnknown:         r.ConflictOwnersUnknown,
		untrustedPositive:             r.UntrustedPositive,
		revision:                      r.Revision,
		attemptOperationID:            operationID,
		attemptOperationKind:          operationKind,
		attemptRestoreSourceLeaseUUID: r.RestoreSourceLeaseUUID,
		attemptPayloadFingerprint:     payloadFingerprint,
		attemptRequestSnapshot:        requestSnapshot,
		attemptCallbackPair:           callbackPair,
	}
	if operationErr != nil {
		return unusableRecord(leaseUUID, operationErr)
	}
	if kindErr != nil {
		return unusableRecord(leaseUUID, kindErr)
	}
	if fingerprintErr != nil {
		return unusableRecord(leaseUUID, fingerprintErr)
	}
	if requestErr != nil {
		return unusableRecord(leaseUUID, requestErr)
	}
	if callbackErr != nil {
		return unusableRecord(leaseUUID, callbackErr)
	}
	if p.Conflict {
		// Records written before conflict candidates were introduced contain only
		// conflict=true. Preserve them, but never mistake the missing owner set for
		// proof that the current router represents the whole historical fleet.
		if p.untrustedPositive && len(p.ConflictBackends) == 0 {
			return unusableRecord(leaseUUID, errors.New(
				"untrusted positive quarantine has no backend candidates",
			))
		}
		if !p.untrustedPositive && len(p.ConflictBackends) < 2 {
			p.ConflictOwnersUnknown = true
		}
	} else {
		// Candidate metadata has meaning only while the quarantine is active.
		p.ConflictBackends = nil
		p.ConflictOwnersUnknown = false
		p.untrustedPositive = false
	}
	if p.Attempt == "" {
		if p.attemptOperationID.Valid() || p.attemptOperationKind.Valid() ||
			p.attemptRestoreSourceLeaseUUID != "" || p.attemptPayloadFingerprint.Valid() ||
			p.attemptRequestSnapshot.Valid() ||
			p.attemptCallbackPair.ValidFor(p.attemptOperationID) {
			if p.Backend == "" || !validAttemptMetadata(
				leaseUUID,
				p.attemptOperationID,
				p.attemptOperationKind,
				p.attemptRestoreSourceLeaseUUID,
				p.attemptPayloadFingerprint,
				p.attemptRequestSnapshot,
				p.attemptCallbackPair,
			) {
				return unusableRecord(leaseUUID, errors.New("confirmed operation metadata is incomplete"))
			}
		}
	} else {
		if !validAttemptMetadata(
			leaseUUID,
			p.attemptOperationID,
			p.attemptOperationKind,
			p.attemptRestoreSourceLeaseUUID,
			p.attemptPayloadFingerprint,
			p.attemptRequestSnapshot,
			p.attemptCallbackPair,
		) {
			return unusableRecord(leaseUUID, errors.New("attempt is missing exact operation metadata"))
		}
	}
	if p.Backend == "" && p.Attempt == "" && !p.Conflict {
		p.unusable = true
		slog.Warn("placement: loaded record with no backend or attempt",
			"lease_uuid", leaseUUID)
	}
	return p
}

func decodeCurrentPlacementRecord(
	value []byte,
) (record, map[string]json.RawMessage, error) {
	if len(value) == 0 {
		return record{}, nil, errors.New("empty value")
	}
	var current record
	if err := strictjson.DecodeObject(
		value, maxAuthorityRowValueBytes, &current,
	); err != nil {
		return record{}, nil, fmt.Errorf("invalid placement JSON object: %w", err)
	}
	if current.Schema != placementRecordSchema {
		return record{}, nil, fmt.Errorf(
			"unsupported placement record schema %d", current.Schema,
		)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(value, &fields); err != nil {
		return record{}, nil, fmt.Errorf("decode placement fields: %w", err)
	}
	return current, fields, nil
}

func decodeOperationKind(value string) (operation.Kind, error) {
	if value == "" {
		return operation.KindInvalid, nil
	}
	kind, err := operation.ParseKind(value)
	if err != nil {
		return operation.KindInvalid, fmt.Errorf("invalid persisted operation kind: %w", err)
	}
	return kind, nil
}

func decodePayloadFingerprint(value string) (PayloadFingerprint, error) {
	if value == "" {
		return PayloadFingerprint{}, nil
	}
	decoded, err := hex.DecodeString(value)
	if err != nil {
		return PayloadFingerprint{}, fmt.Errorf("invalid persisted payload fingerprint: %w", err)
	}
	fingerprint, err := NewPayloadFingerprint(decoded)
	if err != nil || !fingerprint.Valid() || fingerprint.String() != value {
		return PayloadFingerprint{}, errors.New(
			"invalid persisted payload fingerprint: expected canonical SHA-256",
		)
	}
	return fingerprint, nil
}

func decodeBackendRequestSnapshot(
	tenant string,
	providerUUID string,
	items []backend.LeaseItem,
	rawItems json.RawMessage,
	itemsPresent bool,
) (BackendRequestSnapshot, error) {
	if tenant == "" && providerUUID == "" && !itemsPresent {
		return BackendRequestSnapshot{}, nil
	}
	if !itemsPresent {
		return BackendRequestSnapshot{}, errors.New(
			"invalid persisted backend request snapshot: request_items is missing",
		)
	}
	snapshot, err := newBackendRequestSnapshot(tenant, providerUUID, items)
	if err != nil {
		return BackendRequestSnapshot{}, fmt.Errorf(
			"invalid persisted backend request snapshot: %w", err,
		)
	}
	// The writer emits one canonical nested representation. Requiring that exact
	// form rejects duplicate item keys, invalid UTF-8, unknown fields, and
	// alternate structures that encoding/json would otherwise normalize away.
	if !bytes.Equal(rawItems, []byte(snapshot.itemsJSON)) {
		return BackendRequestSnapshot{}, errors.New(
			"invalid persisted backend request snapshot: request_items is not canonical",
		)
	}
	return snapshot, nil
}

func decodeCallbackPair(
	operationID operation.OperationID,
	operationURL string,
	lifecycleURL string,
) (CallbackPair, error) {
	if operationURL == "" && lifecycleURL == "" && !operationID.Valid() {
		return CallbackPair{}, nil
	}
	pair, err := newCallbackPair(operationID, operationURL, lifecycleURL)
	if err != nil {
		return CallbackPair{}, fmt.Errorf("invalid persisted callback pair: %w", err)
	}
	return pair, nil
}

func decodeOperationID(value string) (operation.OperationID, error) {
	if value == "" {
		return operation.OperationID{}, nil
	}
	id, err := operation.ParseID(value)
	if err != nil {
		return operation.OperationID{}, fmt.Errorf("invalid persisted operation identity: %w", err)
	}
	return id, nil
}

// decodeLostRecord accepts a lost placement only in the exact shape the
// retirement writes: the retired name, its time and revision, and no live
// placement evidence. It keeps the revision so the row stays prunable and
// conditionally writable.
func decodeLostRecord(leaseUUID string, r record) Placement {
	lost, ok := lostPlacementFromRecord(r)
	if !ok {
		return unusableRecord(leaseUUID, errors.New("lost placement carries live placement evidence"))
	}
	return lost
}

// lostPlacementFromRecord accepts only the exact LOST shape: the retired name,
// a revision and a time, and no live placement evidence of any kind.
func lostPlacementFromRecord(r record) (Placement, bool) {
	if r.LostBackend == "" || r.Backend != "" || r.Attempt != "" || r.OperationID != "" ||
		r.OperationKind != "" || r.RestoreSourceLeaseUUID != "" || r.PayloadHash != "" ||
		r.Tenant != "" || r.ProviderUUID != "" || r.RequestItems != nil || r.CallbackURL != "" ||
		r.LifecycleCallbackURL != "" || r.Conflict || r.ConflictBackends != nil ||
		r.ConflictOwnersUnknown || r.UntrustedPositive || r.Revision == 0 || r.SetAt.IsZero() {
		return Placement{}, false
	}
	return Placement{SetAt: r.SetAt, revision: r.Revision, lostBackend: r.LostBackend, unusable: true}, true
}

func unusableRecord(leaseUUID string, err error) Placement {
	slog.Warn("placement: loaded unparseable record",
		"lease_uuid", leaseUUID, "error", err)
	return Placement{unusable: true}
}

func encodePlacement(p Placement) ([]byte, error) {
	operationID := ""
	operationKind := ""
	if p.attemptOperationID.Valid() {
		operationID = p.attemptOperationID.String()
	}
	if p.attemptOperationKind.Valid() {
		operationKind = p.attemptOperationKind.String()
	}
	return json.Marshal(record{
		Schema:                 placementRecordSchema,
		Backend:                p.Backend,
		Attempt:                p.Attempt,
		OperationID:            operationID,
		OperationKind:          operationKind,
		RestoreSourceLeaseUUID: p.attemptRestoreSourceLeaseUUID,
		PayloadHash:            p.attemptPayloadFingerprint.String(),
		Tenant:                 p.attemptRequestSnapshot.Tenant(),
		ProviderUUID:           p.attemptRequestSnapshot.ProviderUUID(),
		RequestItems:           p.attemptRequestSnapshot.Items(),
		CallbackURL:            p.attemptCallbackPair.OperationURL(),
		LifecycleCallbackURL:   p.attemptCallbackPair.LifecycleURL(),
		SetAt:                  p.SetAt,
		Revision:               p.revision,
		Conflict:               p.Conflict,
		ConflictBackends:       normalizeBackendNames(p.ConflictBackends),
		ConflictOwnersUnknown:  p.ConflictOwnersUnknown,
		UntrustedPositive:      p.untrustedPositive,
		LostBackend:            p.lostBackend,
	})
}

func normalizeBackendNames(names []string) []string {
	unique := make(map[string]struct{}, len(names))
	for _, name := range names {
		if name != "" {
			unique[name] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(unique))
}

func canonicalProjectionBackendNames(names []string) ([]string, error) {
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if strings.TrimSpace(name) == "" {
			return nil, errors.New("backend name is blank")
		}
		if _, duplicate := seen[name]; duplicate {
			return nil, fmt.Errorf("duplicate backend name %q", name)
		}
		seen[name] = struct{}{}
	}
	return slices.Sorted(maps.Keys(seen)), nil
}

func equalPlacementIgnoringRevision(a, b Placement) bool {
	return a.Backend == b.Backend &&
		a.Attempt == b.Attempt &&
		a.SetAt.Equal(b.SetAt) &&
		a.Conflict == b.Conflict &&
		slices.Equal(a.ConflictBackends, b.ConflictBackends) &&
		a.ConflictOwnersUnknown == b.ConflictOwnersUnknown &&
		a.untrustedPositive == b.untrustedPositive &&
		a.attemptOperationID == b.attemptOperationID &&
		a.attemptOperationKind == b.attemptOperationKind &&
		a.attemptRestoreSourceLeaseUUID == b.attemptRestoreSourceLeaseUUID &&
		a.attemptPayloadFingerprint == b.attemptPayloadFingerprint &&
		a.attemptRequestSnapshot == b.attemptRequestSnapshot &&
		a.attemptCallbackPair == b.attemptCallbackPair &&
		a.lostBackend == b.lostBackend &&
		a.unusable == b.unusable
}

// Lookup returns an immutable placement snapshot. A missing key returns the
// zero Placement (StateAbsent).
func (s *Store) Lookup(leaseUUID string) Placement {
	if err := s.reattestRuntimeAuthority(); err != nil {
		return unavailablePlacement()
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	p := clonePlacement(s.cache[leaseUUID])
	p.recordRevision = s.newRecordRevision(leaseUUID, p.revision)
	return p
}

// RestoreRepeat is what the placement of a restore's target says about a
// request for that same restore. The zero value is no evidence.
type RestoreRepeat uint8

const (
	// RestoreRepeatNone: the target's placement does not come from a restore
	// from that source.
	RestoreRepeatNone RestoreRepeat = iota
	// RestoreRepeatUnresolved: that restore was admitted and its outcome is
	// not settled. This is also the state of a restore whose backend answer
	// was lost, until its callback has been applied.
	RestoreRepeatUnresolved
	// RestoreRepeatAccepted: a backend accepted that restore. It does not say
	// that the restore has finished, or that it succeeded.
	RestoreRepeatAccepted
)

// restoreRepeat reports what leaseUUID's placement says about a restore from
// sourceLeaseUUID, and the backend the placement names.
//
// A restore's attempt carries its kind and source. The placement is confirmed
// when the backend accepts the restore, and the operation that confirmed a
// placement stays on its row until a later attempt, a refusal or a repair
// replaces it. So the evidence is durable and survives a restart.
func (s *Store) restoreRepeat(leaseUUID, sourceLeaseUUID string) (string, RestoreRepeat) {
	if sourceLeaseUUID == "" || s.reattestRuntimeAuthority() != nil {
		return "", RestoreRepeatNone
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, exists := s.cache[leaseUUID]
	if !exists || p.State() == StateUnusable ||
		p.attemptOperationKind != operation.KindRestore ||
		p.attemptRestoreSourceLeaseUUID != sourceLeaseUUID {
		return "", RestoreRepeatNone
	}
	if p.Attempt != "" {
		return p.Attempt, RestoreRepeatUnresolved
	}
	if p.State() != StateConfirmed {
		return "", RestoreRepeatNone
	}
	return p.Backend, RestoreRepeatAccepted
}

// List returns a point-in-time copy of every cached placement, including
// StateUnusable records. Mutating the returned map cannot affect the store.
func (s *Store) List() map[string]Placement {
	if err := s.reattestRuntimeAuthority(); err != nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		out := make(map[string]Placement, len(s.cache))
		for leaseUUID := range s.cache {
			out[leaseUUID] = unavailablePlacement()
		}
		return out
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := clonePlacements(s.cache)
	for leaseUUID, p := range out {
		p.recordRevision = s.newRecordRevision(leaseUUID, p.revision)
		out[leaseUUID] = p
	}
	return out
}

// beginInventorySession durably registers and returns a typed inventory
// boundary before any backend inventory read can begin. Callers must pair it
// with endInventorySession even when collection fails.
func (s *Store) beginInventorySession() (inventoryFence, error) {
	if err := s.reattestRuntimeAuthority(); err != nil {
		return inventoryFence{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.topologyID == 0 {
		return inventoryFence{}, ErrBackendTopologyNotConfigured
	}
	if s.inventorySweepSequence == math.MaxUint64 {
		return inventoryFence{}, errors.New("placement inventory sweep identity exhausted")
	}
	nextSweepID := s.inventorySweepSequence + 1
	inheritedRecovery := s.inventoryRecoveryRequired || s.pendingInventorySweepID != 0
	// A sweep that inherits nothing unresolved starts an empty journal; one
	// that supersedes an unresolved chain keeps every reporter it recorded.
	nextReporters := trackedSweepReporters()
	if inheritedRecovery {
		nextReporters = s.inventoryReporters.successor()
	}
	metadata := s.topologyMetadataLocked()
	metadata.InventorySweepSequence = nextSweepID
	metadata.PendingInventorySweepID = nextSweepID
	metadata.InventorySweepReporters = nextReporters.persisted(nextSweepID)
	if err := s.updateRuntimeAuthority(func(tx *bolt.Tx) error {
		return putTopologyMetadata(tx, metadata)
	}); err != nil {
		return inventoryFence{}, mutationFailure("begin placement inventory sweep", err)
	}
	s.inventoryReporters = nextReporters
	s.inventorySweepSequence = nextSweepID
	s.pendingInventorySweepID = nextSweepID
	if inheritedRecovery {
		// Superseding a still-pending sweep means it may already have observed a
		// positive that never reached the durable projection.
		s.setInventoryRecoveryRequiredLocked(true)
	}
	// A new collection supersedes every process-local inventory fence issued
	// from an older collection.
	s.advanceAuthorityEpochLocked()
	s.currentInventoryProjection = nil
	fence := s.inventoryFenceLocked()
	fence.recoveryRequired = inheritedRecovery
	s.activeSnapshots[fence.revision]++
	return fence, nil
}

// setInventoryRecoveryRequiredLocked is the only writer of the recovery flag
// after construction, so the exported gauge cannot drift from the state that
// withholds fresh lease side effects.
// Caller holds s.mu.
func (s *Store) setInventoryRecoveryRequiredLocked(required bool) {
	changed := s.inventoryRecoveryRequired != required
	s.inventoryRecoveryRequired = required
	if !required {
		metrics.PlacementInventoryRecoveryPending.Set(0)
		if changed {
			slog.Info("placement inventory recovery complete", "sweep_id", s.pendingInventorySweepID)
		}
		return
	}
	metrics.PlacementInventoryRecoveryPending.Set(1)
	if changed {
		s.logInventoryRecoveryPendingLocked()
	}
}

// logInventoryRecoveryPendingLocked names what recovery waits for, so an
// operator can see which backends hold every lease side effect back.
// Caller holds s.mu.
func (s *Store) logInventoryRecoveryPendingLocked() {
	if s.inventoryReporters.tracked {
		slog.Warn("placement inventory recovery pending: waiting for the interrupted sweep's reporters "+
			"to answer both endpoints with their pinned storage",
			"sweep_id", s.pendingInventorySweepID, "reporters", s.inventoryReporters.names())
		return
	}
	slog.Warn("placement inventory recovery pending: waiting for every configured backend "+
		"to answer both endpoints with its pinned storage",
		"sweep_id", s.pendingInventorySweepID, "backends", s.backendTopology)
}

// recordUnprojectedPositives installs the process-local exclusion half of an
// inventory observation before a sweep-owned endpoint receipt returns to its
// caller. The durable pending sweep marker is already committed by
// beginInventorySession, and the reporter is committed to the sweep's durable
// journal before any barrier is installed. The barriers themselves stay
// volatile: after a restart, the journal names every backend whose lost
// positives must be re-observed.
func (s *Store) recordUnprojectedPositives(
	fence inventoryFence,
	backendName string,
	class inventoryPositiveClass,
	attribution inventoryAttribution,
	leaseUUIDs []string,
) error {
	if len(leaseUUIDs) == 0 {
		return nil
	}
	if class < inventoryPositiveProvision || class > inventoryPositiveUntrusted ||
		(class == inventoryPositiveUntrusted && attribution == inventoryAttributed) {
		return ErrInvalidInventoryEvidence
	}
	if err := s.reattestRuntimeAuthority(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !fence.valid() || fence.issuer != s || fence.epoch != s.authorityEpoch ||
		fence.sweepID != s.pendingInventorySweepID {
		return ErrInvalidInventoryFence
	}
	if err := s.validateConfiguredBackendLocked(backendName); err != nil {
		return err
	}
	recorded, err := s.recordSweepReporterLocked(fence, backendName, attribution)
	if err != nil {
		return err
	}
	s.installUnprojectedPositivesLocked(recorded, class, leaseUUIDs)
	return nil
}

// untrackSweepReporters returns the pending chain to the whole-topology rule
// before a sweep records any positive as untrusted.
func (s *Store) untrackSweepReporters(fence inventoryFence) error {
	if err := s.reattestRuntimeAuthority(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !fence.valid() || fence.issuer != s || fence.epoch != s.authorityEpoch ||
		fence.sweepID != s.pendingInventorySweepID {
		return ErrInvalidInventoryFence
	}
	return s.untrackSweepReportersLocked()
}

// untrackSweepReportersLocked lowers the live process to the stricter rule
// before writing it, so a failed write cannot leave memory narrower than the
// evidence it holds; the error stops the caller from using that evidence.
// Caller holds s.mu.
func (s *Store) untrackSweepReportersLocked() error {
	if !s.inventoryReporters.tracked {
		return nil
	}
	s.inventoryReporters = untrackedSweepReporters()
	metadata := s.topologyMetadataLocked()
	if err := s.updateRuntimeAuthority(func(tx *bolt.Tx) error {
		return putTopologyMetadata(tx, metadata)
	}); err != nil {
		return mutationFailure("untrack placement inventory sweep reporters", err)
	}
	return nil
}

// recordSweepReporterLocked durably journals backendName for the fence's
// pending sweep before its first positive can become a lease barrier. An
// untracked chain writes nothing: it already requires every configured
// backend to answer. A failed write returns an error, so the caller discards
// the response and the backend is treated as silent for this sweep.
// Caller holds s.mu.
func (s *Store) recordSweepReporterLocked(
	fence inventoryFence,
	backendName string,
	attribution inventoryAttribution,
) (sweepReporterRecorded, error) {
	if attribution != inventoryAttributed {
		if err := s.untrackSweepReportersLocked(); err != nil {
			return sweepReporterRecorded{}, err
		}
	} else if s.inventoryReporters.tracked && !s.inventoryReporters.recorded(backendName) {
		next := s.inventoryReporters.with(backendName)
		metadata := s.topologyMetadataLocked()
		metadata.InventorySweepReporters = next.persisted(s.pendingInventorySweepID)
		if err := s.updateRuntimeAuthority(func(tx *bolt.Tx) error {
			return putTopologyMetadata(tx, metadata)
		}); err != nil {
			return sweepReporterRecorded{}, mutationFailure("record placement inventory sweep reporter", err)
		}
		s.inventoryReporters = next
	}
	return sweepReporterRecorded{sweepID: fence.sweepID, backendName: backendName}, nil
}

// installUnprojectedPositivesLocked takes its reporter and sweep only from a
// recordSweepReporterLocked proof, so a barrier cannot name a reporter the
// durable journal does not.
// Caller holds s.mu.
func (s *Store) installUnprojectedPositivesLocked(
	recorded sweepReporterRecorded,
	class inventoryPositiveClass,
	leaseUUIDs []string,
) {
	for _, leaseUUID := range leaseUUIDs {
		if leaseUUID == "" {
			continue
		}
		boundaries := s.unprojectedPositives[leaseUUID]
		if boundaries == nil {
			boundaries = make(map[uint64]map[inventoryPositiveObservation]struct{})
			s.unprojectedPositives[leaseUUID] = boundaries
		}
		reporters := boundaries[recorded.sweepID]
		if reporters == nil {
			reporters = make(map[inventoryPositiveObservation]struct{})
			boundaries[recorded.sweepID] = reporters
		}
		reporters[inventoryPositiveObservation{
			backendName: recorded.backendName,
			class:       class,
		}] = struct{}{}
	}
}

func (s *Store) unprojectedPositiveErrorLocked(leaseUUID string) error {
	boundaries := s.unprojectedPositives[leaseUUID]
	if !s.inventoryRecoveryRequired && len(boundaries) == 0 {
		return nil
	}
	if s.inventoryRecoveryRequired || s.pendingInventorySweepID == 0 {
		return fmt.Errorf("%w: lease %q", ErrUnprojectedInventoryPositive, leaseUUID)
	}
	for sweepID := range boundaries {
		if sweepID != s.pendingInventorySweepID {
			// An earlier projection left this lease unresolved. Its barrier
			// outlives the open sweep, so the refusal is not retryable.
			return fmt.Errorf("%w: lease %q", ErrUnprojectedInventoryPositive, leaseUUID)
		}
	}
	return inventorySweepRefusal{leaseUUID: leaseUUID, sweepID: s.pendingInventorySweepID}
}

func (s *Store) leaseSideEffectError(leaseUUID string) error {
	if err := s.reattestRuntimeAuthority(); err != nil {
		return err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.unprojectedPositiveErrorLocked(leaseUUID)
}

type deprovisionPlacementDisposition uint8

const (
	deprovisionPlacementUnavailable deprovisionPlacementDisposition = iota
	deprovisionPlacementObserved
	deprovisionPlacementInventoryPending
)

// deprovisionPlacementObservation keeps a local inventory wait distinct from
// storage failure. Only the mutex-protected Store observation can issue it.
type deprovisionPlacementObservation struct {
	disposition deprovisionPlacementDisposition
	placement   Placement
	err         error
}

// observeDeprovisionPlacement returns a detached teardown view only when no
// inventory observation is waiting to change its candidate owner set. The
// coordinator's observation after acquiring a lease claim supplies authority;
// its preflight observation may only defer a call without claiming mutation.
func (s *Store) observeDeprovisionPlacement(leaseUUID string) deprovisionPlacementObservation {
	if err := s.reattestRuntimeAuthority(); err != nil {
		return deprovisionPlacementObservation{disposition: deprovisionPlacementUnavailable, err: err}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.unprojectedPositiveErrorLocked(leaseUUID); err != nil {
		return deprovisionPlacementObservation{
			disposition: deprovisionPlacementInventoryPending, err: err,
		}
	}
	record := s.cache[leaseUUID]
	record.ConflictBackends = slices.Clone(record.ConflictBackends)
	record.recordRevision = s.newRecordRevision(leaseUUID, record.revision)
	return deprovisionPlacementObservation{disposition: deprovisionPlacementObserved, placement: record}
}

type inventorySessionReport struct {
	evidence    inventory.Snapshot
	hasPositive bool
}

// endInventorySession releases a typed boundary returned by
// beginInventorySession. Invalid or foreign fences are harmless no-ops. An
// authority-invalidated fence still releases its registered snapshot.
func (s *Store) endInventorySession(fence inventoryFence, report inventorySessionReport) {
	if !fence.valid() || fence.issuer != s {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pendingInventorySweepID == fence.sweepID {
		sealed := report.evidence.Present() &&
			report.evidence.ValidFor(s.inventoryEvidence)
		if sealed &&
			len(report.evidence.LeaseUUIDs(s.inventoryEvidence)) != 0 {
			report.hasPositive = true
		}
		canClear := !fence.recoveryRequired && sealed && !report.hasPositive && len(s.inventoryDisputes) == 0
		if canClear {
			metadata := s.topologyMetadataLocked()
			metadata.clearPendingInventorySweep()
			if err := s.updateRuntimeAuthority(func(tx *bolt.Tx) error {
				return putTopologyMetadata(tx, metadata)
			}); err == nil {
				s.pendingInventorySweepID = 0
				s.inventoryReporters = sweepReporterJournal{}
				s.setInventoryRecoveryRequiredLocked(false)
				s.clearInventoryPositiveBarriersLocked(fence.sweepID, false, nil)
			} else {
				failure := mutationFailure("clear represented inventory sweep", err)
				slog.Error("placement inventory sweep marker remains recovery-required",
					"sweep_id", fence.sweepID,
					"error", failure,
				)
				s.setInventoryRecoveryRequiredLocked(true)
			}
		} else {
			// A successful projection clears this exact durable marker first. If
			// an unrepresented positive remains at End, degraded recordless
			// admission stays withdrawn until a complete projection accounts for
			// every reporter.
			s.setInventoryRecoveryRequiredLocked(true)
		}
	}
	s.endInventorySnapshotLocked(fence.revision)
}

// InventoryReadiness is the closed reason placement inventory does or does not
// currently admit fresh lease side effects. Its zero value is invalid and is
// never returned.
type InventoryReadiness uint8

const (
	// The zero value is reserved as invalid.
	_ InventoryReadiness = iota
	// InventoryReady means a complete inventory for the current topology is
	// durable and no interrupted sweep withholds fresh side effects.
	InventoryReady
	// InventoryAwaitingBaseline means no complete inventory has committed for
	// the current topology yet.
	InventoryAwaitingBaseline
	// InventoryRecoveryPending means an interrupted sweep withholds fresh side
	// effects until every backend that could have reported a lost positive
	// answers both endpoints again.
	InventoryRecoveryPending
	// InventoryAuthorityWithdrawn means the placement store's durable runtime
	// authority failed.
	InventoryAuthorityWithdrawn
	// InventoryFencedReporterUnaccounted means a fenced backend may hold a
	// lease with no placement row, so no lease without a row is admitted until
	// it answers both endpoints again or is retired. Leases with a row are
	// unaffected.
	InventoryFencedReporterUnaccounted
)

// InventoryReadiness reports why fresh lease side effects are or are not
// currently admitted. Recovery takes precedence over a missing baseline: it is
// the state that names what must answer next.
func (s *Store) InventoryReadiness() InventoryReadiness {
	if err := s.reattestRuntimeAuthority(); err != nil {
		return InventoryAuthorityWithdrawn
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	switch {
	case s.runtimeAuthorityFailure() != nil:
		return InventoryAuthorityWithdrawn
	case s.inventoryRecoveryRequired:
		return InventoryRecoveryPending
	case len(s.unprojectedFencedReporters) != 0:
		return InventoryFencedReporterUnaccounted
	case !s.hasCurrentAdmissionBaselineLocked():
		return InventoryAwaitingBaseline
	default:
		return InventoryReady
	}
}

// InventoryBootstrapped reports whether a complete fleet inventory was
// durably committed for the currently configured backend topology. It remains
// true across process restart and ordinary inventory sessions. A topology
// change makes the prior baseline inapplicable until a complete projection
// commits for the new topology.
func (s *Store) InventoryBootstrapped() bool {
	return s.InventoryReadiness() == InventoryReady
}

// Caller holds s.mu.
func (s *Store) advanceAuthorityEpochLocked() {
	s.authorityEpoch++
	if s.authorityEpoch == 0 {
		// Epoch wrap is not operationally reachable, but zero is reserved for an
		// invalid fence and must never be issued.
		s.authorityEpoch = 1
	}
}

// Caller holds at least s.mu.RLock.
func (s *Store) inventoryFenceLocked() inventoryFence {
	return inventoryFence{
		issuer: s, revision: s.revision, epoch: s.authorityEpoch,
		sweepID: s.pendingInventorySweepID,
	}
}

// inventoryFenceCurrent reports whether no newer inventory session has
// superseded the process-local authority epoch that minted fence. A
// successful projection may clear its durable pending marker, so sweepID is
// intentionally not compared here; beginInventorySession advances epoch
// before a newer sweep can escape.
func (s *Store) inventoryFenceCurrent(fence inventoryFence) bool {
	if s == nil || !fence.valid() || fence.issuer != s {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return fence.epoch == s.authorityEpoch
}

// Caller holds s.mu.
func (s *Store) endInventorySnapshotLocked(revision uint64) {

	count := s.activeSnapshots[revision]
	switch count {
	case 0:
		return
	case 1:
		delete(s.activeSnapshots, revision)
	default:
		s.activeSnapshots[revision] = count - 1
	}
	s.pruneInventoryRevisionsLocked()
}

func validateTypedAttempt(
	leaseUUID, backendName string,
	operationID operation.OperationID,
) error {
	if err := validateIDs(leaseUUID, backendName); err != nil {
		return err
	}
	if !operationID.Valid() {
		return operation.ErrInvalidID
	}
	return nil
}

// Caller holds at least s.mu.RLock.
func (s *Store) newAttemptToken(
	leaseUUID, backendName string,
	operationID operation.OperationID,
	operationKind operation.Kind,
	restoreSourceLeaseUUID string,
	payloadFingerprint PayloadFingerprint,
	requestSnapshot BackendRequestSnapshot,
	callbackPair CallbackPair,
	revision uint64,
) AttemptToken {
	token := AttemptToken{
		issuer:                 s,
		leaseUUID:              leaseUUID,
		backendName:            backendName,
		operationID:            operationID,
		operationKind:          operationKind,
		restoreSourceLeaseUUID: restoreSourceLeaseUUID,
		payloadFingerprint:     payloadFingerprint,
		requestSnapshot:        requestSnapshot,
		callbackPair:           callbackPair,
		revision:               s.newRecordRevision(leaseUUID, revision),
	}
	if !token.Valid() {
		return AttemptToken{}
	}
	return token
}

// ClaimAttempt reserves the exact typed durable generation named by operationID
// for callback recovery. The generation may still be an unresolved Attempt, or
// it may have been promoted by matching paired-generation inventory while the
// Registry was empty. In the latter case the exact lifecycle capability
// preserves the operation identity needed to finish chain acknowledgement
// safely. Backend is always derived from the store rather than body-supplied
// metadata. Missing,
// legacy, unusable, and mismatched generations return claimed=false.
// Contention returns ErrAttemptClaimed so a durable callback outbox retries.
func (s *Store) claimAttempt(
	leaseUUID string,
	operationID operation.OperationID,
) (claim AttemptClaim, claimed bool, err error) {
	if leaseUUID == "" {
		return AttemptClaim{}, false, fmt.Errorf("%w: lease UUID is required", ErrInvalidPlacement)
	}
	if !operationID.Valid() {
		return AttemptClaim{}, false, operation.ErrInvalidID
	}
	if err := s.reattestRuntimeAuthority(); err != nil {
		return AttemptClaim{}, false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	p, exists := s.cache[leaseUUID]
	if !exists || p.State() == StateUnusable || p.revision == 0 || s.inventoryDisputedLocked(leaseUUID) {
		return AttemptClaim{}, false, nil
	}

	var (
		backendName      string
		kind             attemptClaimKind
		sameBackendOwner bool
	)
	switch {
	case p.Attempt != "":
		if p.attemptOperationID != operationID ||
			(p.Backend != "" && p.Backend != p.Attempt) {
			return AttemptClaim{}, false, nil
		}
		backendName = p.Attempt
		kind = attemptClaimUnresolved
		sameBackendOwner = p.Backend == p.Attempt

	case p.State() == StateConfirmed:
		id, idErr := lifecycleIDForOperation(operationID)
		if idErr != nil {
			return AttemptClaim{}, false, nil
		}
		capability, capabilityExists := s.lifecycleCache[leaseUUID]
		authorization := authorizeLifecycleCapability(capability, id)
		if !capabilityExists || !authorization.Authorized() ||
			authorization.Backend() != p.Backend {
			return AttemptClaim{}, false, nil
		}
		backendName = p.Backend
		kind = attemptClaimConfirmedGeneration
		sameBackendOwner = true

	default:
		return AttemptClaim{}, false, nil
	}
	if !validAttemptMetadata(
		leaseUUID,
		p.attemptOperationID,
		p.attemptOperationKind,
		p.attemptRestoreSourceLeaseUUID,
		p.attemptPayloadFingerprint,
		p.attemptRequestSnapshot,
		p.attemptCallbackPair,
	) {
		return AttemptClaim{}, false, nil
	}
	if s.attemptClaimedLocked(leaseUUID) {
		return AttemptClaim{}, false, fmt.Errorf("%w: lease %q", ErrAttemptClaimed, leaseUUID)
	}
	if s.attemptNonce == math.MaxUint64 {
		return AttemptClaim{}, false, errors.New("placement attempt claim nonce exhausted")
	}
	s.attemptNonce++
	claim = AttemptClaim{
		issuer:                 s,
		leaseUUID:              leaseUUID,
		backendName:            backendName,
		operationID:            operationID,
		operationKind:          p.attemptOperationKind,
		restoreSourceLeaseUUID: p.attemptRestoreSourceLeaseUUID,
		payloadFingerprint:     p.attemptPayloadFingerprint,
		requestSnapshot:        p.attemptRequestSnapshot,
		callbackPair:           p.attemptCallbackPair,
		revision:               s.newRecordRevision(leaseUUID, p.revision),
		nonce:                  s.attemptNonce,
		kind:                   kind,
		sameBackendOwner:       sameBackendOwner,
	}
	if !claim.Valid() {
		return AttemptClaim{}, false, ErrInvalidAttemptToken
	}
	s.attemptClaims[leaseUUID] = claim
	return claim, true, nil
}

// ReleaseAttemptClaim releases only the exact live recovery claim. A stale,
// foreign, or already-consumed claim returns false without changing state.
func (s *Store) releaseAttemptClaim(claim AttemptClaim) bool {
	if !claim.Valid() || claim.issuer != s {
		return false
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	return s.releaseAttemptClaimLocked(claim)
}

// Caller holds s.mu. Only the live ticket can release its slot, even
// after lifecycle retirement invalidates the confirmed generation.
func (s *Store) releaseAttemptClaimLocked(claim AttemptClaim) bool {
	current, exists := s.attemptClaims[claim.leaseUUID]
	if !exists || current != claim {
		return false
	}
	delete(s.attemptClaims, claim.leaseUUID)
	return true
}

// ConfirmClaimedAttempt promotes an unresolved attempt or idempotently verifies
// the exact confirmed generation reserved by claim. The live claim is consumed
// for every valid settlement attempt; a failed durable write leaves unresolved
// authority intact so a later callback can claim and retry it.
func (s *Store) confirmClaimedAttempt(claim AttemptClaim) (bool, error) {
	if !claim.Valid() || claim.issuer != s {
		return false, ErrInvalidAttemptToken
	}
	if err := s.reattestRuntimeAuthority(); err != nil {
		s.releaseAttemptClaim(claim)
		return false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.consumeAttemptClaimLocked(claim) {
		return false, nil
	}
	if claim.kind == attemptClaimConfirmedGeneration {
		return true, nil
	}
	return s.confirmAttemptLocked(claim.attemptToken())
}

// RefuseClaimedAttempt clears only the exact unresolved attempt reserved by
// claim. An already-confirmed generation is verified without demoting it. The
// live claim is consumed for every valid settlement attempt; a failed durable
// write leaves unresolved authority intact for callback retry.
func (s *Store) refuseClaimedAttempt(claim AttemptClaim) (bool, error) {
	if !claim.Valid() || claim.issuer != s {
		return false, ErrInvalidAttemptToken
	}
	if err := s.reattestRuntimeAuthority(); err != nil {
		s.releaseAttemptClaim(claim)
		return false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.consumeAttemptClaimLocked(claim) {
		return false, nil
	}
	if claim.kind == attemptClaimConfirmedGeneration {
		return true, nil
	}
	return s.refuseAttemptLocked(claim.attemptToken())
}

func (claim AttemptClaim) attemptToken() AttemptToken {
	if !claim.Valid() || claim.kind != attemptClaimUnresolved {
		return AttemptToken{}
	}
	return AttemptToken{
		issuer:                 claim.issuer,
		leaseUUID:              claim.leaseUUID,
		backendName:            claim.backendName,
		operationID:            claim.operationID,
		operationKind:          claim.operationKind,
		restoreSourceLeaseUUID: claim.restoreSourceLeaseUUID,
		payloadFingerprint:     claim.payloadFingerprint,
		requestSnapshot:        claim.requestSnapshot,
		callbackPair:           claim.callbackPair,
		revision:               claim.revision,
	}
}

// Settlement always consumes the exact reservation. Retirement can
// revoke its authority to settle while leaving the reservation intact.
// The caller holds s.mu through validation and any placement write.
func (s *Store) consumeAttemptClaimLocked(claim AttemptClaim) bool {
	return s.releaseAttemptClaimLocked(claim) && s.matchesClaimGenerationLocked(claim)
}

// Caller holds at least s.mu.RLock. Observation leaves the claim live.
func (s *Store) matchAttemptClaimLocked(claim AttemptClaim) bool {
	current, exists := s.attemptClaims[claim.leaseUUID]
	return exists && current == claim && s.matchesClaimGenerationLocked(claim)
}

// Caller holds at least s.mu.RLock and has checked the exact ticket.
func (s *Store) matchesClaimGenerationLocked(claim AttemptClaim) bool {
	if claim.kind == attemptClaimUnresolved {
		_, matches := s.matchAttemptTokenLocked(claim.attemptToken())
		return matches
	}
	p, exists := s.cache[claim.leaseUUID]
	if !exists || p.revision != claim.revision.value || p.State() != StateConfirmed || s.inventoryDisputedLocked(claim.leaseUUID) ||
		p.Backend != claim.backendName || p.Attempt != "" {
		return false
	}
	id, err := lifecycleIDForOperation(claim.operationID)
	if err != nil {
		return false
	}
	capability, capabilityExists := s.lifecycleCache[claim.leaseUUID]
	authorization := authorizeLifecycleCapability(capability, id)
	return capabilityExists && authorization.Authorized() &&
		authorization.Backend() == claim.backendName
}

// Caller holds at least s.mu.RLock.
func (s *Store) attemptClaimedLocked(leaseUUID string) bool {
	_, claimed := s.attemptClaims[leaseUUID]
	return claimed
}

// beginReservedRestore consumes a live source authorization and atomically
// replaces it with the source/target dispatch claim. No detached placement
// snapshot can redirect the request or race target chain authorization.
func (s *Store) beginReservedRestore(
	baseline AdmissionBaseline,
	reserved *restoreSourceReservation,
	targetLeaseUUID string,
	operationID operation.OperationID,
	requestSnapshot BackendRequestSnapshot,
	callbackPair CallbackPair,
) (RestoreClaim, error) {
	if !reserved.validFor(s) {
		return RestoreClaim{}, ErrInvalidRestoreClaim
	}
	sourceLeaseUUID := reserved.revision.leaseUUID
	if sourceLeaseUUID == "" {
		return RestoreClaim{}, fmt.Errorf("%w: source lease UUID is required", ErrInvalidPlacement)
	}
	if targetLeaseUUID == "" {
		return RestoreClaim{}, fmt.Errorf("%w: target lease UUID is required", ErrInvalidPlacement)
	}
	if sourceLeaseUUID == targetLeaseUUID {
		return RestoreClaim{}, fmt.Errorf("%w: source and target lease UUIDs must differ", ErrInvalidPlacement)
	}
	if !operationID.Valid() {
		return RestoreClaim{}, operation.ErrInvalidID
	}
	if !requestSnapshot.Valid() {
		return RestoreClaim{}, ErrInvalidRestoreClaim
	}
	if !callbackPair.ValidFor(operationID) {
		return RestoreClaim{}, ErrInvalidRestoreClaim
	}
	if err := s.reattestRuntimeAuthority(); err != nil {
		return RestoreClaim{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.validateAdmissionBaselineLocked(baseline); err != nil {
		return RestoreClaim{}, err
	}
	// The target lease has no placement row yet, so restoring into it is
	// admission of a lease a recorded fenced reporter might already hold.
	if err := s.recordlessAdmissionErrorLocked(); err != nil {
		return RestoreClaim{}, err
	}
	if s.restoreClaims[sourceLeaseUUID] != reserved {
		return RestoreClaim{}, ErrInvalidRestoreClaim
	}
	// A source-reserved lease cannot simultaneously become another restore's
	// target. This is the restore counterpart to the typed attempt-admission
	// fence and keeps the source immutable for the holder of the first claim.
	if s.restoreSourceClaimedLocked(targetLeaseUUID) {
		return RestoreClaim{}, fmt.Errorf("%w: lease %q", ErrRestoreTargetClaimed, targetLeaseUUID)
	}
	if err := s.unprojectedPositiveErrorLocked(sourceLeaseUUID); err != nil {
		return RestoreClaim{}, err
	}
	if err := s.unprojectedPositiveErrorLocked(targetLeaseUUID); err != nil {
		return RestoreClaim{}, err
	}

	source, err := s.reservedSourceLocked(reserved)
	if err != nil {
		return RestoreClaim{}, err
	}
	if !reserved.allows(source, requestSnapshot) {
		return RestoreClaim{}, ErrRestoreSourceUnavailable
	}
	target, targetExists := s.cache[targetLeaseUUID]
	if targetExists || target.State() != StateAbsent {
		return RestoreClaim{}, fmt.Errorf("%w: lease %q is %s",
			ErrRestoreTargetUnavailable, targetLeaseUUID, target.State())
	}
	if s.restoreNonce == math.MaxUint64 {
		return RestoreClaim{}, errors.New("placement restore nonce exhausted")
	}
	nonce := s.restoreNonce + 1

	targetRevision, err := s.setAttemptingLocked(
		targetLeaseUUID, source.Backend, operationID,
		operation.KindRestore, sourceLeaseUUID, PayloadFingerprint{},
		requestSnapshot, callbackPair,
	)
	if err != nil {
		return RestoreClaim{}, err
	}

	claim := RestoreClaim{
		issuer:          s,
		sourceLeaseUUID: sourceLeaseUUID,
		targetLeaseUUID: targetLeaseUUID,
		backendName:     source.Backend,
		operationID:     operationID,
		requestSnapshot: requestSnapshot,
		callbackPair:    callbackPair,
		sourceRevision:  reserved.revision,
		targetRevision:  s.newRecordRevision(targetLeaseUUID, targetRevision),
		nonce:           nonce,
	}
	if !claim.Valid() {
		// This is unreachable after the validation above. Returning an error is
		// still safer than exposing a durable attempt with no settlement claim.
		return RestoreClaim{}, ErrInvalidRestoreClaim
	}
	s.restoreNonce = nonce
	s.restoreClaims[sourceLeaseUUID] = claim
	return claim, nil
}

// ConfirmRestore consumes the exact live source claim and promotes the target
// attempt after synchronous backend acceptance. If an exact fast callback has
// already settled the target, it leaves that result untouched and still
// consumes the source claim successfully.
func (s *Store) confirmRestore(claim RestoreClaim) (bool, error) {
	return s.settleRestore(claim, restoreSettlementConfirm)
}

// RefuseRestore consumes the exact live source claim and clears the target
// attempt after a definitive synchronous refusal. An exact fast callback wins:
// its already-settled target is never deleted or rewritten.
func (s *Store) refuseRestore(claim RestoreClaim) (bool, error) {
	return s.settleRestore(claim, restoreSettlementRefuse)
}

// AbandonRestore consumes the exact live source claim without changing the
// durable target attempt. Call it for an ambiguous synchronous outcome: the
// exact backend callback or a later matching paired-generation inventory
// observation owns settlement after dispatch.
func (s *Store) abandonRestore(claim RestoreClaim) (bool, error) {
	return s.settleRestore(claim, restoreSettlementAbandon)
}

type restoreSettlement uint8

const (
	restoreSettlementConfirm restoreSettlement = iota + 1
	restoreSettlementRefuse
	restoreSettlementAbandon
)

func (s *Store) settleRestore(claim RestoreClaim, settlement restoreSettlement) (bool, error) {
	if !claim.Valid() || claim.issuer != s {
		return false, ErrInvalidRestoreClaim
	}
	authorityErr := s.reattestRuntimeAuthority()

	s.mu.Lock()
	defer s.mu.Unlock()
	current, exists := s.restoreClaims[claim.sourceLeaseUUID]
	if !exists || current != claim {
		return false, nil
	}
	// Source reservations must never leak beyond synchronous dispatch, even if
	// the target settlement write itself fails. The unresolved durable target
	// attempt is the conservative recovery state in that case.
	defer delete(s.restoreClaims, claim.sourceLeaseUUID)
	if authorityErr != nil {
		return true, authorityErr
	}

	if settlement == restoreSettlementAbandon {
		return true, nil
	}
	if s.attemptClaimedLocked(claim.targetLeaseUUID) {
		return true, fmt.Errorf("%w: lease %q", ErrAttemptClaimed, claim.targetLeaseUUID)
	}

	targetToken := AttemptToken{
		issuer:                 s,
		leaseUUID:              claim.targetLeaseUUID,
		backendName:            claim.backendName,
		operationID:            claim.operationID,
		operationKind:          operation.KindRestore,
		restoreSourceLeaseUUID: claim.sourceLeaseUUID,
		payloadFingerprint:     PayloadFingerprint{},
		requestSnapshot:        claim.requestSnapshot,
		callbackPair:           claim.callbackPair,
		revision:               claim.targetRevision,
	}
	target, matches := s.matchAttemptTokenLocked(targetToken)
	if !matches {
		// Exact callback settlement (or a later authoritative mutation) wins. A
		// synchronous response must never recreate or delete that result.
		return true, nil
	}
	if target.State() == StateUnusable {
		return true, fmt.Errorf("%w: lease %q", ErrUnusablePlacement, claim.targetLeaseUUID)
	}

	switch settlement {
	case restoreSettlementConfirm:
		_, err := s.promoteExactAttemptLocked(attemptPromotionGuard{
			leaseUUID:        claim.targetLeaseUUID,
			backendName:      claim.backendName,
			operationID:      claim.operationID,
			expectedRevision: claim.targetRevision,
			mutation:         "confirm restore placement",
		})
		return true, err

	case restoreSettlementRefuse:
		if target.Backend == "" {
			if err := s.deleteLocked(claim.targetLeaseUUID, "refuse restore placement"); err != nil {
				return true, err
			}
			return true, nil
		}
		return true, s.clearRefusedAttemptLocked(
			claim.targetLeaseUUID, target, claim.backendName, claim.operationID,
			"refuse restore placement",
		)

	default:
		return true, ErrInvalidRestoreClaim
	}
}

// Caller holds at least s.mu.RLock.
func (s *Store) restoreSourceClaimedLocked(leaseUUID string) bool {
	_, claimed := s.restoreClaims[leaseUUID]
	return claimed
}

// Caller holds s.mu.
func (s *Store) setAttemptingLocked(
	leaseUUID, backendName string,
	operationID operation.OperationID,
	operationKind operation.Kind,
	restoreSourceLeaseUUID string,
	payloadFingerprint PayloadFingerprint,
	requestSnapshot BackendRequestSnapshot,
	callbackPair CallbackPair,
) (uint64, error) {
	if !validAttemptMetadata(
		leaseUUID, operationID, operationKind, restoreSourceLeaseUUID,
		payloadFingerprint, requestSnapshot, callbackPair,
	) {
		return 0, operation.ErrInvalidKind
	}
	existing, exists := s.cache[leaseUUID]
	if exists && existing.State() == StateUnusable {
		return 0, fmt.Errorf("%w: lease %q", ErrUnusablePlacement, leaseUUID)
	}
	if existing.Attempt != "" {
		return 0, fmt.Errorf("%w: lease %q targets %q", ErrAttemptConflict, leaseUUID, existing.Attempt)
	}
	if existing.Backend != "" && existing.Backend != backendName {
		return 0, fmt.Errorf("%w: lease %q is confirmed on %q, not %q",
			ErrBackendConflict, leaseUUID, existing.Backend, backendName)
	}

	revision, err := s.nextRevision()
	if err != nil {
		return 0, err
	}
	p := existing
	if !exists {
		p.SetAt = s.now().UTC()
	}
	capability, err := s.lifecycleWithAttemptLocked(leaseUUID, backendName, operationID)
	if err != nil {
		return 0, err
	}
	p.Attempt = backendName
	p.attemptOperationID = operationID
	p.attemptOperationKind = operationKind
	p.attemptRestoreSourceLeaseUUID = restoreSourceLeaseUUID
	p.attemptPayloadFingerprint = payloadFingerprint
	p.attemptRequestSnapshot = requestSnapshot
	p.attemptCallbackPair = callbackPair
	p.revision = revision
	if err := s.putPlacementWithLifecycleLocked(
		leaseUUID, p, capability, "set attempting placement",
	); err != nil {
		return 0, err
	}
	s.revision = revision
	return revision, nil
}

func clearOperationMetadata(p *Placement) {
	if p == nil {
		return
	}
	p.attemptOperationID = operation.OperationID{}
	p.attemptOperationKind = operation.KindInvalid
	p.attemptRestoreSourceLeaseUUID = ""
	p.attemptPayloadFingerprint = PayloadFingerprint{}
	p.attemptRequestSnapshot = BackendRequestSnapshot{}
	p.attemptCallbackPair = CallbackPair{}
}

// attemptPromotionGuard names every durable fact that must still match before
// an attempt can become current ownership. Callers may differ in how they
// obtained the guard, but all confirmation paths share this one transaction
// body and therefore the same lifecycle-generation promotion semantics.
type attemptPromotionGuard struct {
	leaseUUID        string
	backendName      string
	operationID      operation.OperationID
	expectedRevision RecordRevision
	mutation         string
}

// Caller holds s.mu.
func (s *Store) promoteExactAttemptLocked(
	guard attemptPromotionGuard,
) (bool, error) {
	if err := validateTypedAttempt(
		guard.leaseUUID, guard.backendName, guard.operationID,
	); err != nil {
		return false, err
	}
	if !guard.expectedRevision.Valid() ||
		guard.expectedRevision.issuer != s.recordIssuer ||
		guard.expectedRevision.leaseUUID != guard.leaseUUID ||
		guard.mutation == "" {
		return false, ErrInvalidAttemptToken
	}
	p, exists := s.cache[guard.leaseUUID]
	if !exists || p.revision != guard.expectedRevision.value ||
		p.Attempt != guard.backendName || p.attemptOperationID != guard.operationID {
		return false, nil
	}
	if p.State() == StateUnusable {
		return false, fmt.Errorf("%w: lease %q", ErrUnusablePlacement, guard.leaseUUID)
	}
	if p.Backend != "" && p.Backend != guard.backendName {
		return false, fmt.Errorf("%w: lease %q is confirmed on %q, not %q",
			ErrBackendConflict, guard.leaseUUID, p.Backend, guard.backendName)
	}

	next, err := s.nextRevision()
	if err != nil {
		return false, err
	}
	p.Backend = guard.backendName
	p.Attempt = ""
	// Retain the exact operation metadata alongside the promoted lifecycle
	// generation. Callback recovery after restart needs the kind/source even
	// when inventory confirmed ownership before the callback arrived.
	p.revision = next
	capability := promoteAttemptLifecycle(
		guard.backendName, guard.operationID, p.attemptRequestSnapshot,
	)
	if err := s.putPlacementWithLifecycleLocked(
		guard.leaseUUID, p, capability, guard.mutation,
	); err != nil {
		return false, err
	}
	s.revision = next
	return true, nil
}

// Caller holds s.mu.
func (s *Store) confirmAttemptLocked(token AttemptToken) (bool, error) {
	return s.promoteExactAttemptLocked(attemptPromotionGuard{
		leaseUUID:        token.leaseUUID,
		backendName:      token.backendName,
		operationID:      token.operationID,
		expectedRevision: token.revision,
		mutation:         "confirm typed placement attempt",
	})
}

// Caller holds s.mu.
func (s *Store) refuseAttemptLocked(token AttemptToken) (bool, error) {
	p, matches := s.matchAttemptTokenLocked(token)
	if !matches {
		return false, nil
	}
	if p.State() == StateUnusable {
		return false, fmt.Errorf("%w: lease %q", ErrUnusablePlacement, token.leaseUUID)
	}

	if p.Backend == "" {
		if err := s.deleteLocked(token.leaseUUID, "refuse typed placement attempt"); err != nil {
			return false, err
		}
		return true, nil
	}

	if err := s.clearRefusedAttemptLocked(
		token.leaseUUID, p, token.backendName, token.operationID,
		"refuse typed placement attempt",
	); err != nil {
		return false, err
	}
	return true, nil
}

// clearRefusedAttemptLocked clears a refused exact attempt from a placement
// that keeps its confirmed owner, together with the attempt's lifecycle
// marker. Caller holds s.mu and has matched the exact attempt.
//
// When inventory confirmed the owner while the capability held only that
// attempt, the attempt was its only evidence: clearing it leaves a confirmed
// placement whose capability names no owner and no attempt, written as the
// evidence-free quarantine sentinel. Callbacks and maintenance for the lease
// are then withheld until an exact operation or a repair establishes a
// generation, so the transition is logged with what an operator needs to find
// it.
func (s *Store) clearRefusedAttemptLocked(
	leaseUUID string,
	p Placement,
	backendName string,
	operationID operation.OperationID,
	mutation string,
) error {
	next, err := s.nextRevision()
	if err != nil {
		return err
	}
	p.Attempt = ""
	clearOperationMetadata(&p)
	p.revision = next
	before := s.lifecycleCache[leaseUUID]
	capability := clearAttemptLifecycle(before, backendName, operationID)
	if err := s.putPlacementWithLifecycleLocked(leaseUUID, p, capability, mutation); err != nil {
		return err
	}
	s.revision = next
	if before.usable() && !capability.usable() {
		slog.Warn("placement: refused attempt was the lifecycle capability's only evidence",
			"lease_uuid", leaseUUID,
			"backend", p.Backend,
			"attempt_backend", backendName,
			"operation_id", operationID.String(),
			"mutation", mutation,
		)
	}
	return nil
}

// matchAttemptTokenLocked checks every durable token component in one critical
// section. Caller holds s.mu.
func (s *Store) matchAttemptTokenLocked(token AttemptToken) (Placement, bool) {
	p, exists := s.cache[token.leaseUUID]
	if !exists || p.revision != token.revision.value ||
		p.Attempt != token.backendName || p.attemptOperationID != token.operationID ||
		p.attemptOperationKind != token.operationKind ||
		p.attemptRestoreSourceLeaseUUID != token.restoreSourceLeaseUUID ||
		p.attemptPayloadFingerprint != token.payloadFingerprint ||
		p.attemptRequestSnapshot != token.requestSnapshot ||
		p.attemptCallbackPair != token.callbackPair {
		return Placement{}, false
	}
	return p, true
}

// consumePruneAbsence performs the final proof validation and record deletion
// in one critical section. A newer inventory session, record mutation,
// maintenance command, restore use, or attempt recovery therefore invalidates
// the proof before it can affect durable state.
func (s *Store) consumePruneAbsence(proof PruneAbsenceProof) (bool, error) {
	if !proof.Valid() || proof.store != s {
		return false, ErrInvalidRecordRevision
	}
	if err := s.reattestRuntimeAuthority(); err != nil {
		return false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if proof.coordinator != s.operationCoordinator || proof.fence.issuer != s ||
		proof.fence.epoch != s.authorityEpoch ||
		proof.projection != s.currentInventoryProjection ||
		!proof.evidence.ValidFor(s.inventoryEvidence) ||
		s.activeSnapshots[proof.fence.revision] == 0 ||
		proof.record.issuer != s.recordIssuer ||
		s.mutationRevisionLocked(proof.record.leaseUUID) > proof.fence.revision {
		return false, nil
	}
	leaseUUID := proof.record.leaseUUID
	if s.restoreSourceClaimedLocked(leaseUUID) || s.attemptClaimedLocked(leaseUUID) {
		return false, nil
	}
	var pendingMaintenance map[string]struct{}
	if err := s.viewRuntimeAuthority(func(tx *bolt.Tx) error {
		var loadErr error
		pendingMaintenance, loadErr = pendingMaintenanceLeasesTx(tx)
		return loadErr
	}); err != nil {
		return false, mutationFailure("read pending maintenance fences before prune", err)
	}
	if _, pending := pendingMaintenance[leaseUUID]; pending {
		return false, nil
	}
	record, exists := s.cache[leaseUUID]
	if !exists || record.revision != proof.record.value || record.Attempt != "" {
		return false, nil
	}
	if err := s.deleteLocked(leaseUUID, "consume projected placement absence"); err != nil {
		return false, err
	}
	return true, nil
}

type projectionMutation struct {
	placement Placement
	encoded   []byte
	revision  uint64
}

type projectionLifecycleMutation struct {
	capability lifecycleCapability
	encoded    []byte
	persist    bool
}

// projectInventory computes a placement projection against fence and persists
// every material write in one bbolt transaction. When Complete is true, that
// same transaction also establishes the durable admission baseline for the
// configured topology, including for empty or idempotent projections. No
// cache, baseline, or revision-clock change is visible unless the transaction
// commits. A partial projection never erases an existing matching baseline.
func (s *Store) projectInventory(
	fence inventoryFence,
	input inventoryProjection,
) (projectionResult, error) {
	if err := s.reattestRuntimeAuthority(); err != nil {
		return projectionResult{}, err
	}
	projection, err := normalizeInventoryProjection(input)
	if err != nil {
		return projectionResult{}, err
	}
	if !fence.valid() || fence.issuer != s {
		return projectionResult{}, ErrInvalidInventoryFence
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if fence.epoch != s.authorityEpoch || fence.sweepID != s.pendingInventorySweepID {
		return projectionResult{}, ErrInvalidInventoryFence
	}
	// One session may be presented more than once by an adapter. Invalidate any
	// earlier negative proof before inspecting the replacement input so a later
	// positive or rejected projection cannot leave stale absence executable.
	s.currentInventoryProjection = nil
	if err := s.deriveInventoryAuthorityLocked(&projection); err != nil {
		return projectionResult{}, err
	}
	if err := s.validateProjectionBackendsLocked(projection); err != nil {
		return projectionResult{}, err
	}
	if err := s.validateProjectionAggregateLocked(projection); err != nil {
		return projectionResult{}, err
	}
	if err := s.validateRuntimePrincipalObservationsLocked(fence, projection); err != nil {
		return projectionResult{}, err
	}
	var pendingMaintenance map[string]struct{}
	if err := s.viewRuntimeAuthority(func(tx *bolt.Tx) error {
		var loadErr error
		pendingMaintenance, loadErr = pendingMaintenanceLeasesTx(tx)
		return loadErr
	}); err != nil {
		return projectionResult{}, mutationFailure("read pending maintenance fences", err)
	}

	result := projectionResult{Fenced: make(map[string]struct{})}
	// An in-flight operation owns its transition, but must not prevent a later
	// exact inventory from removing an observation-only quarantine. These
	// Store-issued proofs preserve the operation and lifecycle byte-for-byte;
	// they are independent of caller-selected positive projection policy.
	reaffirmations := make(map[string]quarantineReaffirmation)
	for leaseUUID := range projection.causalExclusions {
		proof := s.observeQuarantineReaffirmationLocked(fence, projection.AbsenceEvidence, leaseUUID)
		if _, valid := proof.placementLocked(s); valid {
			reaffirmations[leaseUUID] = proof
		}
	}
	keySet := make(map[string]struct{},
		len(projection.Placements)+len(projection.Conflicts)+
			len(projection.UntrustedPositives)+len(projection.retentionPositives))
	for leaseUUID := range projection.Placements {
		keySet[leaseUUID] = struct{}{}
	}
	for leaseUUID := range projection.Conflicts {
		keySet[leaseUUID] = struct{}{}
	}
	for leaseUUID := range projection.UntrustedPositives {
		keySet[leaseUUID] = struct{}{}
	}
	for leaseUUID := range projection.retentionPositives {
		keySet[leaseUUID] = struct{}{}
	}
	for leaseUUID := range reaffirmations {
		keySet[leaseUUID] = struct{}{}
	}
	// Apply a deferred denial even if the next sweep finds no positive.
	// Never apply a stale observation to a replacement record.
	disputes := maps.Clone(s.inventoryDisputes)
	for lease, dispute := range disputes {
		if s.cache[lease].revision != dispute.Revision {
			delete(disputes, lease)
			continue
		}
		keySet[lease] = struct{}{}
	}
	keys := slices.Sorted(maps.Keys(keySet))

	now := s.now().UTC()
	nextRevision := s.revision
	mutations := make(map[string]projectionMutation, len(keys))
	lifecycleMutations := make(map[string]projectionLifecycleMutation, len(keys))
	for _, leaseUUID := range keys {
		if existing, exists := s.cache[leaseUUID]; exists {
			if _, lost := existing.LostBackend(); lost {
				// A lost placement is terminal and absorbs every observation.
				// Nothing may rewrite it, fence it, or hold recovery on it: the
				// retirement attested the owner's storage is gone, and a copy a
				// survivor still reports becomes an ordinary orphan once the lease
				// is closed.
				continue
			}
		}
		dispute, disputed := disputes[leaseUUID]
		reaffirmed, reaffirmationValid := reaffirmations[leaseUUID].placementLocked(s)
		if _, excluded := projection.causalExclusions[leaseUUID]; excluded &&
			(projection.Placements[leaseUUID] != "" || disputed) && !reaffirmationValid {
			result.markFenced(leaseUUID)
			continue
		}
		if _, pending := pendingMaintenance[leaseUUID]; pending {
			result.markFenced(leaseUUID)
			continue
		}
		if s.restoreSourceClaimedLocked(leaseUUID) || s.attemptClaimedLocked(leaseUUID) {
			result.markFenced(leaseUUID)
			continue
		}
		if s.mutationRevisionLocked(leaseUUID) > fence.revision {
			result.markFenced(leaseUUID)
			continue
		}

		existing, exists := s.cache[leaseUUID]
		var candidate Placement
		acceptedPositive := false
		withdraw := false
		switch {
		case disputed:
			delete(disputes, leaseUUID)
			names := normalizeBackendNames(append(slices.Clone(dispute.Backends),
				projection.AbsenceEvidence.LeaseReporters(s.inventoryEvidence, leaseUUID)...))
			switch {
			case len(names) > 1:
				candidate = projectConflict(existing, exists, names, now)
			case s.lifecycleCache[leaseUUID].retired:
				candidate = disputedOwner(existing, existing.Backend, now)
			default:
				// A single known live backend remains available for teardown
				// and explicit generation adoption, never automatic restore.
				candidate = existing
			}
			withdraw = true

		case reaffirmationValid:
			candidate = reaffirmed

		case projection.Conflicts[leaseUUID] != nil:
			candidate = projectConflict(existing, exists, projection.Conflicts[leaseUUID], now)

		case projection.UntrustedPositives[leaseUUID] != nil:
			switch s.pairedOwnerEvidenceLocked(projection.AbsenceEvidence, leaseUUID) {
			case ownerContradiction:
				candidate = disputedOwner(existing, existing.Backend, now)
				withdraw = true
			case ownerMatching:
				candidate = existing
			default:
				candidate = projectUntrustedPositive(
					existing, exists, projectionQuarantineBackends(projection, leaseUUID), now,
				)
			}

		case projection.retentionPositives[leaseUUID] != nil:
			reporters := projection.retentionPositives[leaseUUID]
			if existing.representsRetention(reporters) {
				// A trusted retention adds no owner or lifecycle authority to this
				// exact confirmed record. Reaffirm it under the projection fence;
				// silence from an unrelated backend cannot revoke restore affinity.
				candidate = existing
			} else {
				candidate = projectUntrustedPositive(existing, exists, reporters, now)
			}

		case projection.Placements[leaseUUID] != "":
			backendName := projection.Placements[leaseUUID]
			if retained, handled := s.projectRetiredOwnerLocked(
				fence, projection.AbsenceEvidence, leaseUUID, backendName, now,
			); handled {
				candidate = retained
			} else if exists && existing.Conflict &&
				!s.canResolveInventoryQuarantineLocked(projection, leaseUUID, existing, backendName) {
				// Inventory is not an operator conflict-resolution capability. Preserve
				// and enlarge an ordinary or multi-candidate quarantine rather than
				// allowing one later positive to erase historical evidence.
				if existing.CanResolveUntrustedPositive(backendName) {
					// The fresh reporter is already represented by this exact
					// quarantine, but coverage may be insufficient to resolve it.
					// Preserve its provenance for a later complete observation.
					candidate = existing
				} else {
					candidate = projectConflict(existing, exists, []string{backendName}, now)
				}
			} else {
				candidate = projectPositivePlacement(existing, exists, backendName, now)
				acceptedPositive = true
			}
		}

		var lifecycleMutation projectionLifecycleMutation
		lifecycleWrite := false
		if backendName := projection.Placements[leaseUUID]; acceptedPositive {
			currentCapability, capabilityExists := s.lifecycleCache[leaseUUID]
			observation, observationPresent := projection.lifecycles[leaseUUID]
			capability, persist, settlesAttempt := projectPositiveLifecycle(
				currentCapability, capabilityExists, existing, exists, backendName,
				observation, observationPresent,
			)
			if persist && existing.Attempt == "" {
				capability = s.projectRetentionLineageLocked(projection.AbsenceEvidence, leaseUUID, backendName, capability)
			}
			if principalObservation, observed := projection.runtimePrincipals[leaseUUID]; observed {
				var principalWrite bool
				capability, principalWrite = applyRuntimePrincipalObservation(
					capability,
					principalObservation,
					!exists || existing.Attempt == "" || settlesAttempt,
				)
				persist = persist || principalWrite
			}
			if exists && existing.Attempt == backendName && !settlesAttempt {
				// Positive inventory may record the owner, but it cannot discard the
				// only exact operation identity when lifecycle evidence is missing or
				// corrupt. A later authenticated callback must remain able to claim and
				// repair that generation while settling the chain.
				candidate.Attempt = existing.Attempt
				candidate.attemptOperationID = existing.attemptOperationID
				candidate.attemptOperationKind = existing.attemptOperationKind
				candidate.attemptRestoreSourceLeaseUUID = existing.attemptRestoreSourceLeaseUUID
				candidate.attemptPayloadFingerprint = existing.attemptPayloadFingerprint
				candidate.attemptRequestSnapshot = existing.attemptRequestSnapshot
				candidate.attemptCallbackPair = existing.attemptCallbackPair
			}
			lifecycleWrite = persist &&
				(!capabilityExists || capability != currentCapability ||
					capability.needsPersistence)
			if lifecycleWrite {
				capability.needsPersistence = false
			}
			var capabilityEncoded []byte
			if lifecycleWrite {
				var capabilityErr error
				capabilityEncoded, capabilityErr = encodeLifecycleCapability(capability)
				if capabilityErr != nil {
					return projectionResult{}, mutationFailure(
						"encode inventory lifecycle projection", capabilityErr,
					)
				}
			}
			lifecycleMutation = projectionLifecycleMutation{
				capability: capability,
				encoded:    capabilityEncoded,
				persist:    lifecycleWrite,
			}
		} else if backendName != "" || withdraw {
			// A conflict cannot create lifecycle authority. Persist an
			// explicit withdrawal or a cross-row quarantine found on load.
			capability, capabilityExists := s.lifecycleCache[leaseUUID]
			if withdraw && capabilityExists && !capability.rawCorrupt && !capability.retired && capability.attemptBackend == "" {
				capability = capability.withoutRestoreLineage()
			}
			if capabilityExists && !capability.usable() &&
				(capability.needsPersistence || capability != s.lifecycleCache[leaseUUID]) {
				capability.needsPersistence = false
				capabilityEncoded, capabilityErr := encodeLifecycleCapability(capability)
				if capabilityErr != nil {
					return projectionResult{}, mutationFailure(
						"encode quarantined inventory lifecycle", capabilityErr,
					)
				}
				lifecycleWrite = true
				lifecycleMutation = projectionLifecycleMutation{
					capability: capability,
					encoded:    capabilityEncoded,
					persist:    true,
				}
			}
		}
		mutate := !exists || existing.revision == 0 ||
			!equalPlacementIgnoringRevision(candidate, existing) || lifecycleWrite
		if !mutate {
			continue
		}
		if nextRevision == math.MaxUint64 {
			return projectionResult{}, fmt.Errorf("placement revision exhausted")
		}
		nextRevision++
		candidate.revision = nextRevision
		if lifecycleWrite {
			lifecycleMutations[leaseUUID] = lifecycleMutation
		}
		encoded, err := encodePlacement(candidate)
		if err != nil {
			return projectionResult{}, mutationFailure("encode inventory projection", err)
		}
		mutations[leaseUUID] = projectionMutation{
			placement: candidate,
			encoded:   encoded,
			revision:  nextRevision,
		}
	}

	mutationKeys := slices.Sorted(maps.Keys(mutations))
	excluded := maps.Clone(projection.causalExclusions)
	if excluded == nil {
		excluded = make(map[string]struct{})
	}
	for leaseUUID := range result.Fenced {
		if projection.AbsenceEvidence.LeasePresent(s.inventoryEvidence, leaseUUID) {
			excluded[leaseUUID] = struct{}{}
		}
	}
	unresolvedPositives := make(map[string]struct{})
	for leaseUUID := range excluded {
		if projectionMutationDurablyQuarantinesPositive(
			mutations, projection.AbsenceEvidence, s.inventoryEvidence, leaseUUID,
		) {
			// The quarantine row and marker clear commit in the same bbolt
			// transaction below. Its candidate set represents the rejected
			// observation without relying on owner-name equality alone.
			continue
		}
		if dispute, ok := s.fencedOwnerDisputeLocked(fence, projection.AbsenceEvidence, leaseUUID); ok {
			if disputes == nil {
				disputes = make(map[string]inventoryDispute)
			}
			disputes[leaseUUID] = dispute
		}
		if !s.excludedPositiveDurablyRepresentedLocked(
			fence.sweepID, projection.AbsenceEvidence, leaseUUID,
		) {
			unresolvedPositives[leaseUUID] = struct{}{}
		}
	}
	for lease := range disputes {
		unresolvedPositives[lease] = struct{}{}
	}
	result.unresolvedPositives = unresolvedPositives
	unresolvedPositive := len(unresolvedPositives) != 0
	nextMetadata := s.topologyMetadataLocked()
	if len(disputes) == 0 {
		disputes = nil
	}
	nextMetadata.InventoryDisputes = disputes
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
	if (!s.inventoryRecoveryRequired || recoveryCovered) && !unresolvedPositive {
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
		b := tx.Bucket(bucketName)
		capabilities := tx.Bucket(lifecycleCapabilityBucketName)
		if b == nil || capabilities == nil {
			return errors.New("placement lifecycle buckets missing")
		}
		for _, leaseUUID := range mutationKeys {
			mutation := mutations[leaseUUID]
			if err := b.Put([]byte(leaseUUID), mutation.encoded); err != nil {
				return err
			}
			if lifecycleMutation, ok := lifecycleMutations[leaseUUID]; ok &&
				lifecycleMutation.persist {
				if err := capabilities.Put(
					[]byte(leaseUUID), lifecycleMutation.encoded,
				); err != nil {
					return err
				}
			}
		}
		if err := putTopologyMetadata(tx, nextMetadata); err != nil {
			return err
		}
		return nil
	}); err != nil {
		return projectionResult{}, mutationFailure("project placement inventory", err)
	}

	for _, leaseUUID := range mutationKeys {
		mutation := mutations[leaseUUID]
		s.cache[leaseUUID] = mutation.placement
		if lifecycleMutation, ok := lifecycleMutations[leaseUUID]; ok {
			s.cacheWrittenLifecycleLocked(leaseUUID, lifecycleMutation.capability)
		}
		delete(s.inventoryRevisions, leaseUUID)
	}
	s.revision = nextRevision
	s.pendingInventorySweepID = nextMetadata.PendingInventorySweepID
	s.inventoryDisputes = nextMetadata.InventoryDisputes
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
	s.setInventoryRecoveryRequiredLocked(nextMetadata.PendingInventorySweepID != 0)
	s.clearInventoryPositiveBarriersLocked(
		fence.sweepID, recoveryCovered, unresolvedPositives,
	)
	s.currentInventoryProjection = s.committedProjectionLocked(projection, result)
	s.mintPruneAbsenceProofsLocked(&result, fence, projection, pendingMaintenance)
	return result, nil
}

func projectionMutationDurablyQuarantinesPositive(
	mutations map[string]projectionMutation,
	snapshot inventory.Snapshot,
	binding inventory.Binding,
	leaseUUID string,
) bool {
	mutation, present := mutations[leaseUUID]
	if !present || mutation.placement.State() != StateUnusable ||
		!snapshot.ValidFor(binding) {
		return false
	}
	candidates := placementCandidateBackends(mutation.placement)
	reporters := snapshot.LeaseReporters(binding, leaseUUID)
	if len(reporters) == 0 {
		return false
	}
	for _, backendName := range reporters {
		if _, represented := candidates[backendName]; !represented {
			return false
		}
	}
	return true
}

func placementCandidateBackends(record Placement) map[string]struct{} {
	candidates := make(map[string]struct{}, len(record.ConflictBackends)+2)
	for _, backendName := range record.ConflictBackends {
		if backendName != "" {
			candidates[backendName] = struct{}{}
		}
	}
	for _, backendName := range []string{record.Backend, record.Attempt} {
		if backendName != "" {
			candidates[backendName] = struct{}{}
		}
	}
	return candidates
}

// excludedPositiveDurablyRepresentedLocked reports whether every positive
// observation for one excluded lease is already made safe by the current
// durable aggregate. This is intentionally stricter than backend-name
// equality: rejected evidence and contradictory lifecycle generations or
// runtime principals must remain recovery-required.
// Accepted retention may preserve its exact confirmed owner; a matching trusted
// provision is redundant when its exact backend and generation are already
// represented by Backend/Attempt/quarantine.
// Caller holds s.mu.
func (s *Store) excludedPositiveDurablyRepresentedLocked(
	sweepID uint64,
	snapshot inventory.Snapshot,
	leaseUUID string,
) bool {
	record, exists := s.cache[leaseUUID]
	if _, lost := record.LostBackend(); exists && lost {
		// The durable lost fact represents every observation of the lease.
		return true
	}
	observations := s.unprojectedPositives[leaseUUID][sweepID]
	if len(observations) == 0 ||
		!snapshot.ValidFor(s.inventoryEvidence) ||
		!snapshot.LeasePresent(s.inventoryEvidence, leaseUUID) {
		return false
	}
	if s.pairedOwnerEvidenceLocked(snapshot, leaseUUID) == ownerMatching {
		return true
	}
	if exists && record.State() == StateUnusable {
		candidates := placementCandidateBackends(record)
		represented := true
		for _, backendName := range snapshot.LeaseReporters(s.inventoryEvidence, leaseUUID) {
			if _, present := candidates[backendName]; !present {
				represented = false
				break
			}
		}
		if represented {
			// An existing durable quarantine is semantic representation for
			// every observation class: it exposes no owner-affine authority and
			// retains every reported backend as a repair candidate.
			return true
		}
	}
	reporters := make(map[string]struct{}, len(observations))
	for observation := range observations {
		reporters[observation.backendName] = struct{}{}
		switch observation.class {
		case inventoryPositiveProvision:
			if !s.trustedProvisionDurablyRepresentedLocked(
				snapshot, observation.backendName, leaseUUID,
			) {
				return false
			}
		case inventoryPositiveRetention:
			if !snapshot.RetentionReporter(s.inventoryEvidence, observation.backendName, leaseUUID) ||
				snapshot.UntrustedReporter(s.inventoryEvidence, observation.backendName, leaseUUID) ||
				!record.representsRetention(snapshot.RetentionReporters(s.inventoryEvidence, leaseUUID)) {
				return false
			}
		case inventoryPositiveUntrusted:
			return false
		default:
			return false
		}
	}
	for _, backendName := range snapshot.LeaseReporters(s.inventoryEvidence, leaseUUID) {
		if _, recorded := reporters[backendName]; !recorded {
			return false
		}
	}
	return true
}

// trustedProvisionDurablyRepresentedLocked is the provision-specific
// ordinary-concurrency discharge rule. Losing this exact row cannot create
// authority: the placement records its backend, and the row agrees with either the
// current lifecycle or the exact durable attempt generation. A contradictory
// principal would have quarantined current authority and is therefore not
// redundant.
// Caller holds s.mu.
func (s *Store) trustedProvisionDurablyRepresentedLocked(
	snapshot inventory.Snapshot,
	backendName string,
	leaseUUID string,
) bool {
	if !snapshot.TrustedReporter(s.inventoryEvidence, backendName, leaseUUID) {
		return false
	}
	record, exists := s.cache[leaseUUID]
	if !exists {
		return false
	}
	if _, represented := placementCandidateBackends(record)[backendName]; !represented {
		return false
	}
	if record.State() == StateUnusable && !record.untrustedPositive {
		// The durable placement already withholds all single-owner authority.
		return true
	}
	row, provisioned := snapshot.Provision(s.inventoryEvidence, backendName, leaseUUID)
	if !provisioned {
		return false
	}
	capability, exists := s.lifecycleCache[leaseUUID]
	if !exists {
		return false
	}
	if !capability.usable() && !capability.retainedOn.Valid() {
		return true
	}
	if record.Attempt == "" && capability.backend == backendName {
		observed := s.compareOwnerLocked(leaseUUID, capability, row)
		return observed == ownerMatching || observed == ownerNeutral
	}
	generation := sealedLifecycleObservation(row.LifecycleGeneration())
	var expectedPrincipal runtimePrincipal
	switch generation.Kind {
	case LifecycleObservationUnknown:
		switch {
		case capability.backend == backendName:
			expectedPrincipal = capability.principal
		case capability.attemptBackend == backendName:
			expectedPrincipal = runtimePrincipal{
				tenant:       record.attemptRequestSnapshot.Tenant(),
				providerUUID: record.attemptRequestSnapshot.ProviderUUID(),
			}
		default:
			return false
		}
	case LifecycleObservationLegacy:
		if capability.backend != backendName || capability.id.Valid() {
			return false
		}
		expectedPrincipal = capability.principal
	case LifecycleObservationTyped:
		switch {
		case capability.backend == backendName && capability.id == generation.ID:
			expectedPrincipal = capability.principal
		case capability.attemptBackend == backendName && capability.attemptID == generation.ID:
			expectedPrincipal = runtimePrincipal{
				tenant:       record.attemptRequestSnapshot.Tenant(),
				providerUUID: record.attemptRequestSnapshot.ProviderUUID(),
			}
		default:
			return false
		}
	default:
		return false
	}

	providerUUID := row.ProviderUUID()
	tenant := row.Tenant()
	providerPresent := strings.TrimSpace(providerUUID) != ""
	tenantPresent := strings.TrimSpace(tenant) != ""
	if providerUUID == "" && tenant == "" {
		return true
	}
	// A partial or malformed principal is not equivalent to absence. It may be
	// a truncated contradiction, so it cannot discharge safety memory.
	if !providerPresent || !tenantPresent ||
		!utf8.ValidString(providerUUID) || !utf8.ValidString(tenant) ||
		providerUUID != s.providerUUID {
		return false
	}
	observedPrincipal := runtimePrincipal{
		tenant: tenant, providerUUID: providerUUID,
	}
	return !expectedPrincipal.valid() || expectedPrincipal == observedPrincipal
}

// clearInventoryPositiveBarriersLocked retires only lease/backend facts that
// the Store can now prove durable. A successful projection with attested
// whole-topology coverage may also retire older facts, after all observed
// positives are durably represented.
// Semantically unresolved exclusions remain installed; redundant accepted
// observations do not penalize unrelated leases.
// Caller holds s.mu and invokes this only after the corresponding metadata
// transaction commits.
func (s *Store) clearInventoryPositiveBarriersLocked(
	sweepID uint64,
	coversPriorSweeps bool,
	unresolved map[string]struct{},
) {
	for leaseUUID, boundaries := range s.unprojectedPositives {
		_, leaseUnresolved := unresolved[leaseUUID]
		for boundaryID := range boundaries {
			if boundaryID != sweepID && !coversPriorSweeps {
				continue
			}
			if !leaseUnresolved {
				delete(boundaries, boundaryID)
			}
		}
		if len(boundaries) == 0 {
			delete(s.unprojectedPositives, leaseUUID)
		}
	}
}

func (result *projectionResult) markFenced(leaseUUID string) {
	result.Fenced[leaseUUID] = struct{}{}
}

// mintPruneAbsenceProofsLocked turns raw negative inventory observations into
// per-record capabilities only after the complete projection transaction has
// succeeded. The proof is deliberately narrower than "this backend answered":
// it identifies one immutable record revision and every durable candidate
// owner whose two independent inventories omitted that lease.
// Caller holds s.mu.
func (s *Store) mintPruneAbsenceProofsLocked(
	result *projectionResult,
	fence inventoryFence,
	projection inventoryProjection,
	pendingMaintenance map[string]struct{},
) {
	if result == nil || s.operationCoordinator == nil || s.currentInventoryProjection == nil ||
		s.inventoryRecoveryRequired ||
		fence.issuer != s || fence.epoch != s.authorityEpoch ||
		!projection.AbsenceEvidence.ValidFor(s.inventoryEvidence) ||
		s.activeSnapshots[fence.revision] == 0 {
		return
	}

	proofs := make(map[string]PruneAbsenceProof)
	for leaseUUID, record := range s.cache {
		if _, lost := record.LostBackend(); lost {
			// The retirement is the lost placement's absence evidence; no
			// survivor answer can add to it. Consumption still needs an exact
			// terminal chain read.
			if record.revision == 0 || s.mutationRevisionLocked(leaseUUID) > fence.revision {
				continue
			}
			if _, pending := pendingMaintenance[leaseUUID]; pending {
				continue
			}
			if s.restoreSourceClaimedLocked(leaseUUID) || s.attemptClaimedLocked(leaseUUID) {
				continue
			}
			proofs[leaseUUID] = PruneAbsenceProof{
				store: s, coordinator: s.operationCoordinator,
				fence: fence, projection: s.currentInventoryProjection,
				record:   s.newRecordRevision(leaseUUID, record.revision),
				evidence: projection.AbsenceEvidence,
			}
			continue
		}
		_, projected := projection.Placements[leaseUUID]
		_, conflicted := projection.Conflicts[leaseUUID]
		_, untrusted := projection.UntrustedPositives[leaseUUID]
		_, retained := projection.retentionPositives[leaseUUID]
		if projection.AbsenceEvidence.LeasePresent(s.inventoryEvidence, leaseUUID) ||
			projected || conflicted || untrusted || retained || record.Attempt != "" ||
			record.revision == 0 || s.mutationRevisionLocked(leaseUUID) > fence.revision {
			continue
		}
		if _, pending := pendingMaintenance[leaseUUID]; pending {
			continue
		}
		if s.restoreSourceClaimedLocked(leaseUUID) || s.attemptClaimedLocked(leaseUUID) {
			continue
		}

		owners := make(map[string]struct{}, len(record.ConflictBackends)+1)
		switch {
		case record.Conflict:
			// An explicitly rejected positive can have one known candidate.
			// Its later exact dual-endpoint absence is just as authoritative as
			// absence from every candidate of a multi-owner conflict. Legacy
			// conflicts with an incomplete candidate set remain fenced.
			if record.ConflictOwnersUnknown || len(record.ConflictBackends) == 0 ||
				(len(record.ConflictBackends) < 2 && !record.untrustedPositive) {
				continue
			}
			for _, backendName := range record.ConflictBackends {
				if backendName != "" {
					owners[backendName] = struct{}{}
				}
			}
			if record.Backend != "" {
				owners[record.Backend] = struct{}{}
			}
		case record.State() == StateConfirmed:
			owners[record.Backend] = struct{}{}
		default:
			continue
		}
		if len(owners) == 0 {
			continue
		}
		accounted := true
		for backendName := range owners {
			storageID := projection.backendStorageIdentities[backendName]
			if !projection.AbsenceEvidence.OwnerAbsent(
				s.inventoryEvidence, backendName, storageID, leaseUUID,
			) {
				accounted = false
				break
			}
		}
		if !accounted {
			continue
		}

		revision := s.newRecordRevision(leaseUUID, record.revision)
		proofs[leaseUUID] = PruneAbsenceProof{
			store: s, coordinator: s.operationCoordinator,
			fence: fence, projection: s.currentInventoryProjection, record: revision,
			evidence: projection.AbsenceEvidence,
		}
	}
	if len(proofs) != 0 {
		result.pruneAbsences = proofs
	}
}

func normalizeInventoryProjection(input inventoryProjection) (inventoryProjection, error) {
	projection := inventoryProjection{
		Placements:         maps.Clone(input.Placements),
		Conflicts:          make(map[string][]string, len(input.Conflicts)),
		UntrustedPositives: make(map[string][]string, len(input.UntrustedPositives)),
		retentionPositives: make(map[string][]string, len(input.retentionPositives)),
		AbsenceEvidence:    input.AbsenceEvidence,
		lifecycles:         maps.Clone(input.lifecycles),
		runtimePrincipals:  maps.Clone(input.runtimePrincipals),
		causalExclusions:   maps.Clone(input.causalExclusions),
	}
	for leaseUUID, backendName := range projection.Placements {
		if err := validateIDs(leaseUUID, backendName); err != nil {
			return inventoryProjection{}, err
		}
	}
	for leaseUUID, observation := range projection.lifecycles {
		if _, active := projection.Placements[leaseUUID]; !active {
			return inventoryProjection{}, fmt.Errorf(
				"%w: lifecycle observation for lease %q has no positive placement",
				ErrInvalidPlacement, leaseUUID,
			)
		}
		if err := validateLifecycleObservation(observation); err != nil {
			return inventoryProjection{}, fmt.Errorf(
				"%w: lifecycle observation for lease %q: %w",
				ErrInvalidPlacement, leaseUUID, err,
			)
		}
	}
	for leaseUUID := range projection.runtimePrincipals {
		if _, active := projection.Placements[leaseUUID]; !active {
			return inventoryProjection{}, fmt.Errorf(
				"%w: runtime principal for lease %q has no positive placement",
				ErrInvalidPlacement, leaseUUID,
			)
		}
		if _, lifecycleObserved := projection.lifecycles[leaseUUID]; !lifecycleObserved {
			return inventoryProjection{}, fmt.Errorf(
				"%w: runtime principal for lease %q has no lifecycle evidence",
				ErrInvalidPlacement, leaseUUID,
			)
		}
	}
	for leaseUUID, backendNames := range input.Conflicts {
		if leaseUUID == "" {
			return inventoryProjection{}, fmt.Errorf("%w: lease UUID is required", ErrInvalidPlacement)
		}
		normalized, normalizeErr := canonicalProjectionBackendNames(backendNames)
		if normalizeErr != nil {
			return inventoryProjection{}, fmt.Errorf(
				"%w: conflict for lease %q: %w",
				ErrInvalidPlacement, leaseUUID, normalizeErr,
			)
		}
		if len(normalized) < 2 {
			return inventoryProjection{}, fmt.Errorf(
				"%w: conflict for lease %q requires at least two backends",
				ErrInvalidPlacement, leaseUUID,
			)
		}
		projection.Conflicts[leaseUUID] = normalized
	}
	for leaseUUID, backendNames := range input.UntrustedPositives {
		if leaseUUID == "" {
			return inventoryProjection{}, fmt.Errorf("%w: lease UUID is required", ErrInvalidPlacement)
		}
		normalized, normalizeErr := canonicalProjectionBackendNames(backendNames)
		if normalizeErr != nil {
			return inventoryProjection{}, fmt.Errorf(
				"%w: untrusted positive for lease %q: %w",
				ErrInvalidPlacement, leaseUUID, normalizeErr,
			)
		}
		if len(normalized) == 0 {
			return inventoryProjection{}, fmt.Errorf(
				"%w: untrusted positive for lease %q requires at least one backend",
				ErrInvalidPlacement, leaseUUID,
			)
		}
		projection.UntrustedPositives[leaseUUID] = normalized
	}
	for leaseUUID, backendNames := range input.retentionPositives {
		if leaseUUID == "" {
			return inventoryProjection{}, fmt.Errorf("%w: lease UUID is required", ErrInvalidPlacement)
		}
		normalized, normalizeErr := canonicalProjectionBackendNames(backendNames)
		if normalizeErr != nil {
			return inventoryProjection{}, fmt.Errorf(
				"%w: retention positive for lease %q: %w",
				ErrInvalidPlacement, leaseUUID, normalizeErr,
			)
		}
		if len(normalized) == 0 {
			return inventoryProjection{}, fmt.Errorf(
				"%w: retention positive for lease %q requires at least one backend",
				ErrInvalidPlacement, leaseUUID,
			)
		}
		projection.retentionPositives[leaseUUID] = normalized
	}
	for leaseUUID := range projection.Conflicts {
		if _, overlaps := projection.Placements[leaseUUID]; overlaps {
			return inventoryProjection{}, projectionOverlapError(leaseUUID)
		}
		if _, overlaps := projection.UntrustedPositives[leaseUUID]; overlaps {
			return inventoryProjection{}, projectionOverlapError(leaseUUID)
		}
		if _, overlaps := projection.retentionPositives[leaseUUID]; overlaps {
			return inventoryProjection{}, projectionOverlapError(leaseUUID)
		}
	}
	for leaseUUID := range projection.UntrustedPositives {
		if _, overlaps := projection.Placements[leaseUUID]; overlaps {
			return inventoryProjection{}, projectionOverlapError(leaseUUID)
		}
	}
	for leaseUUID := range projection.retentionPositives {
		if _, overlaps := projection.Placements[leaseUUID]; overlaps {
			return inventoryProjection{}, projectionOverlapError(leaseUUID)
		}
	}
	return projection, nil
}

func projectionQuarantineBackends(
	projection inventoryProjection,
	leaseUUID string,
) []string {
	backends := make(map[string]struct{},
		len(projection.UntrustedPositives[leaseUUID])+
			len(projection.retentionPositives[leaseUUID]))
	for _, candidates := range [][]string{
		projection.UntrustedPositives[leaseUUID],
		projection.retentionPositives[leaseUUID],
	} {
		for _, backendName := range candidates {
			backends[backendName] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(backends))
}

func validateLifecycleObservation(observation LifecycleObservation) error {
	switch observation.Kind {
	case LifecycleObservationUnknown, LifecycleObservationLegacy,
		LifecycleObservationUnusable:
		if observation.ID.Valid() {
			return errors.New("non-typed lifecycle observation carries an ID")
		}
		return nil
	case LifecycleObservationTyped:
		if !observation.ID.Valid() {
			return errors.New("typed lifecycle observation has no valid ID")
		}
		return nil
	default:
		return fmt.Errorf("unknown lifecycle observation kind %d", observation.Kind)
	}
}

func projectionOverlapError(leaseUUID string) error {
	return fmt.Errorf("%w: projection contains contradictory outcomes for lease %q",
		ErrInvalidPlacement, leaseUUID)
}

func projectConflict(
	existing Placement,
	exists bool,
	backendNames []string,
	now time.Time,
) Placement {
	setAt := existing.SetAt
	if setAt.IsZero() {
		setAt = now
	}
	candidateSet := make(map[string]struct{}, len(backendNames)+len(existing.ConflictBackends)+2)
	for _, backendName := range backendNames {
		candidateSet[backendName] = struct{}{}
	}
	for _, backendName := range existing.ConflictBackends {
		candidateSet[backendName] = struct{}{}
	}
	if existing.Backend != "" {
		candidateSet[existing.Backend] = struct{}{}
	}
	if existing.Attempt != "" {
		candidateSet[existing.Attempt] = struct{}{}
	}
	unknownOwners := existing.ConflictOwnersUnknown ||
		(existing.Conflict && len(existing.ConflictBackends) < 2 && !existing.untrustedPositive) ||
		(exists && existing.State() == StateUnusable && !existing.Conflict)
	return Placement{
		Backend:                       existing.Backend,
		Attempt:                       existing.Attempt,
		SetAt:                         setAt,
		Conflict:                      true,
		ConflictBackends:              slices.Sorted(maps.Keys(candidateSet)),
		ConflictOwnersUnknown:         unknownOwners,
		untrustedPositive:             false,
		attemptOperationID:            existing.attemptOperationID,
		attemptOperationKind:          existing.attemptOperationKind,
		attemptRestoreSourceLeaseUUID: existing.attemptRestoreSourceLeaseUUID,
		attemptPayloadFingerprint:     existing.attemptPayloadFingerprint,
		attemptRequestSnapshot:        existing.attemptRequestSnapshot,
		attemptCallbackPair:           existing.attemptCallbackPair,
	}
}

// inheritedFenceCoveredLocked reports whether this sealed collection
// re-observed every backend that could have reported a positive the pending
// chain lost, each bound to its durable storage pin. A tracked journal names
// exactly those reporters. An untracked chain cannot name a subset, so the
// whole configured topology must answer, as before reporter tracking.
//
// An operator-fenced backend (WithFencedBackends) is excused and named in
// excused: it is never asked, so requiring it would hold every lease until the
// operator re-trusts it. The caller records the excused reporters durably
// instead.
// Caller holds s.mu.
func (s *Store) inheritedFenceCoveredLocked(snapshot inventory.Snapshot) (covered bool, excused []string) {
	var required []string
	if s.inventoryReporters.tracked {
		required = s.inventoryReporters.names()
	} else {
		if len(s.fencedTopologyLocked()) == 0 {
			return s.pairedTopologyObservationLocked(snapshot).ValidFor(s.inventoryEvidence), nil
		}
		required = slices.Clone(s.backendTopology)
	}
	required = slices.DeleteFunc(required, func(backendName string) bool {
		if _, fenced := s.fencedBackends[backendName]; fenced {
			excused = append(excused, backendName)
			return true
		}
		return false
	})
	if !s.pairedCoverageLocked(snapshot, required) {
		return false, nil
	}
	return true, excused
}

// pairedCoverageLocked reports whether every named backend answered both
// inventories in this sealed collection, each with its durable storage pin.
// Caller holds s.mu.
func (s *Store) pairedCoverageLocked(snapshot inventory.Snapshot, backends []string) bool {
	identities := snapshot.StorageIdentities(s.inventoryEvidence)
	for _, backendName := range backends {
		expected, bound := s.backendStorageIDs[backendName]
		if !bound || !expected.Valid() || identities[backendName] != expected {
			return false
		}
	}
	return snapshot.PairedCoverage(s.inventoryEvidence, backends).ValidFor(s.inventoryEvidence)
}

// fencedTopologyLocked returns the fenced members of the active topology.
// Caller holds s.mu.
func (s *Store) fencedTopologyLocked() []string {
	fenced := make([]string, 0, len(s.fencedBackends))
	for _, backendName := range s.backendTopology {
		if _, ok := s.fencedBackends[backendName]; ok {
			fenced = append(fenced, backendName)
		}
	}
	return fenced
}

// reobservedUnprojectedFencedReportersLocked names the recorded reporters
// that answered both inventories with their storage pins in this sealed
// collection: their current inventory now accounts for whatever they hold.
// Caller holds s.mu.
func (s *Store) reobservedUnprojectedFencedReportersLocked(snapshot inventory.Snapshot) []string {
	var answered []string
	for _, backendName := range slices.Sorted(maps.Keys(s.unprojectedFencedReporters)) {
		if s.pairedCoverageLocked(snapshot, []string{backendName}) {
			answered = append(answered, backendName)
		}
	}
	return answered
}

// nextUnprojectedFencedReporters adds the reporters a cleared recovery
// abandoned and drops the ones that answered again. The result is canonical,
// and nil when empty so the metadata omits it.
func nextUnprojectedFencedReporters(current, abandoned, answered []string) []string {
	set := make(map[string]struct{}, len(current)+len(abandoned))
	for _, backendName := range current {
		set[backendName] = struct{}{}
	}
	for _, backendName := range abandoned {
		set[backendName] = struct{}{}
	}
	for _, backendName := range answered {
		delete(set, backendName)
	}
	if len(set) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(set))
}

// inheritedFencedReportersAtOpen names the fenced backends that may hold a
// positive the pending chain lost. fenceRestartRecords decides, so offline
// classification reports exactly this set before the fence is applied.
func (s *Store) inheritedFencedReportersAtOpen() map[string]struct{} {
	records := fenceRestartRecords(
		s.pendingInventorySweepID, s.inventoryReporters, slices.Sorted(maps.Keys(s.fencedBackends)),
	)
	inherited := make(map[string]struct{}, len(records))
	for _, backendName := range records {
		inherited[backendName] = struct{}{}
	}
	return inherited
}

// logInheritedFencedReporters warns at open that fenced backends may hold
// positives the pending sweep never projected. Once interrupted-sweep recovery
// clears without them they are recorded as unprojected reporters, and new-lease
// admission stays withheld until each answers both inventories or is retired.
func (s *Store) logInheritedFencedReporters() {
	if len(s.inheritedFencedReporters) == 0 {
		return
	}
	slog.Warn("placement: fenced backends may hold leases an interrupted sweep never projected; "+
		"recovery records them as unprojected reporters and withholds new-lease admission "+
		"until each answers both inventories or is retired",
		"sweep_id", s.pendingInventorySweepID,
		"fenced_reporters", slices.Sorted(maps.Keys(s.inheritedFencedReporters)))
}

// publishUnprojectedFencedReporters exports the durable record per active
// backend, so the record is visible while providerd holds the database.
func (s *Store) publishUnprojectedFencedReporters() {
	for _, backendName := range s.backendTopology {
		recorded := 0.0
		if _, ok := s.unprojectedFencedReporters[backendName]; ok {
			recorded = 1
		}
		metrics.PlacementUnprojectedFencedReporter.WithLabelValues(backendName).Set(recorded)
	}
}

// validateFencedBackends holds the fenced set to the durable active topology
// and refuses fencing all of it, before any sweep can consult the set.
func (s *Store) validateFencedBackends() error {
	if len(s.fencedBackends) == 0 {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, backendName := range slices.Sorted(maps.Keys(s.fencedBackends)) {
		if _, active := s.backendTopologySet[backendName]; !active {
			return fmt.Errorf("%w: fenced backend %q is not in the active topology %q",
				ErrInvalidBackendTopology, backendName, s.backendTopology)
		}
	}
	if len(s.fencedBackends) >= len(s.backendTopology) {
		return fmt.Errorf("%w: every backend is fenced", ErrInvalidBackendTopology)
	}
	return nil
}

// pairedTopologyObservationLocked binds full endpoint coverage to every
// existing physical storage identity. Partial sweeps cannot adopt an unbound
// identity, even when the endpoint headers agree with each other.
// Caller holds s.mu.
func (s *Store) pairedTopologyObservationLocked(snapshot inventory.Snapshot) inventory.PairedTopologyObservation {
	identities := snapshot.StorageIdentities(s.inventoryEvidence)
	for _, backendName := range s.backendTopology {
		expected, bound := s.backendStorageIDs[backendName]
		if !bound || !expected.Valid() || identities[backendName] != expected {
			return inventory.PairedTopologyObservation{}
		}
	}
	return snapshot.PairedTopology(s.inventoryEvidence)
}

func (s *Store) singleReporterObservationLocked(
	snapshot inventory.Snapshot,
	leaseUUID string,
) inventory.SingleReporterObservation {
	return s.pairedTopologyObservationLocked(snapshot).SingleReporter(leaseUUID)
}

// canResolveInventoryQuarantineLocked consumes only a historical sole-reporter
// rejected-observation quarantine. New partial evidence cannot erase a genuine
// multi-owner conflict or create previously unknown retained-data affinity.
// Caller holds s.mu; projectInventory has already enforced revision and claims.
func (s *Store) canResolveInventoryQuarantineLocked(
	projection inventoryProjection,
	leaseUUID string,
	existing Placement,
	backendName string,
) bool {
	if !existing.CanResolveUntrustedPositive(backendName) {
		return false
	}
	if projection.complete {
		return true
	}
	observation := s.singleReporterObservationLocked(projection.AbsenceEvidence, leaseUUID)
	if !observation.Matches(s.inventoryEvidence, leaseUUID, backendName) {
		return false
	}
	_, provisioned := projection.AbsenceEvidence.Provision(s.inventoryEvidence, backendName, leaseUUID)
	return provisioned || existing.Backend == backendName
}

func projectUntrustedPositive(
	existing Placement,
	exists bool,
	backendNames []string,
	now time.Time,
) Placement {
	candidate := projectConflict(existing, exists, backendNames, now)
	// The candidate names are complete for this rejected observation, unlike a
	// legacy conflict. A later complete, identity-valid inventory may therefore
	// resolve a sole matching reporter, while multiple candidates and inherited
	// unknown-owner records remain operator-only quarantines.
	// A rejected read cannot downgrade an existing ownership dispute.
	candidate.untrustedPositive = !candidate.ConflictOwnersUnknown && (!existing.Conflict || existing.untrustedPositive)
	return candidate
}

func projectPositivePlacement(
	existing Placement,
	exists bool,
	backendName string,
	now time.Time,
) Placement {
	p := existing
	if !exists || p.unusable {
		p = Placement{SetAt: now}
	}
	p.Backend = backendName
	if p.Attempt == backendName {
		p.Attempt = ""
		// The attempt was promoted by exact paired-generation evidence. Preserve
		// its complete metadata for callback recovery after process restart.
	}
	p.Conflict = false
	p.ConflictBackends = nil
	p.ConflictOwnersUnknown = false
	p.untrustedPositive = false
	p.unusable = false
	return p
}

// Healthy checks that every bbolt bucket carrying placement authority is
// accessible and that the durable topology/storage-identity metadata remains
// structurally valid. Admission depends on that metadata just as directly as
// it depends on the placement and lifecycle rows, so silently ignoring a
// missing or malformed metadata record would report a dangerously incomplete
// store as healthy.
func (s *Store) Healthy() error {
	return s.viewRuntimeAuthority(verifyAuthorityBuckets)
}

// Close closes the bbolt database and retained inode identity. It is safe to
// call multiple times.
func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		s.runtimeAuthorityMu.Lock()
		s.runtimeAuthorityClosed = true
		identityFile := s.runtimeAuthorityFile
		s.runtimeAuthorityMu.Unlock()
		dbErr := s.db.Close()
		var identityErr error
		if identityFile != nil {
			identityErr = identityFile.Close()
		}
		s.closeErr = errors.Join(dbErr, identityErr)
	})
	return s.closeErr
}

func validateIDs(leaseUUID, backendName string) error {
	if leaseUUID == "" {
		return fmt.Errorf("%w: lease UUID is required", ErrInvalidPlacement)
	}
	if backendName == "" {
		return fmt.Errorf("%w: backend name is required", ErrInvalidPlacement)
	}
	return nil
}

func (s *Store) nextRevision() (uint64, error) {
	if s.revision == math.MaxUint64 {
		return 0, fmt.Errorf("placement revision exhausted")
	}
	return s.revision + 1, nil
}

// mutationRevisionLocked returns the newest change an inventory must
// respect, including retirement while the placement remains attached.
// Caller holds at least s.mu.RLock.
func (s *Store) mutationRevisionLocked(leaseUUID string) uint64 {
	return max(s.cache[leaseUUID].revision, s.inventoryRevisions[leaseUUID])
}

func verifyAuthorityBuckets(tx *bolt.Tx) error {
	if err := verifyExactAuthorityBucketSet(tx); err != nil {
		return err
	}
	metadata, err := loadTopologyMetadata(tx)
	if err != nil {
		return fmt.Errorf("placement topology metadata: %w", err)
	}
	placements := tx.Bucket(bucketName)
	if err := placements.ForEach(func(key, value []byte) error {
		if value == nil {
			return fmt.Errorf("placement record %q is a nested bucket", key)
		}
		current, _, err := decodeCurrentPlacementRecord(value)
		if err != nil {
			return fmt.Errorf("placement record %q is not current schema: %w", key, err)
		}
		if current.LostBackend != "" {
			if _, retired := metadata.RetiredBackends[current.LostBackend]; !retired {
				return fmt.Errorf("placement record %q is lost to backend %q, which was never retired",
					key, current.LostBackend)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	lifecycles := tx.Bucket(lifecycleCapabilityBucketName)
	if err := lifecycles.ForEach(func(key, value []byte) error {
		if value == nil {
			return fmt.Errorf("placement lifecycle capability %q is a nested bucket", key)
		}
		if _, err := decodeLifecycleCapability(value); err != nil {
			return fmt.Errorf("placement lifecycle capability %q is invalid: %w", key, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := verifyMaintenanceCommandJournal(tx); err != nil {
		return err
	}
	return nil
}

// deleteLocked durably removes one key and retains its deletion revision only
// while a registered inventory snapshot could otherwise recreate it.
// Caller holds s.mu.
func (s *Store) deleteLocked(leaseUUID, operation string) error {
	revision, err := s.nextRevision()
	if err != nil {
		return err
	}
	if err := s.deleteDurable(leaseUUID, operation); err != nil {
		return err
	}
	delete(s.cache, leaseUUID)
	s.recordInventoryRevisionLocked(leaseUUID, revision)
	return nil
}

// recordInventoryRevisionLocked fences a committed change that does not
// issue a placement revision. Leave existing attempt tokens and unrelated
// leases alone. Caller holds s.mu and has committed the durable change.
func (s *Store) recordInventoryRevisionLocked(leaseUUID string, revision uint64) {
	if len(s.activeSnapshots) > 0 {
		s.inventoryRevisions[leaseUUID] = revision
	}
	s.revision = revision
}

// pruneInventoryRevisionsLocked forgets changes already included in
// the cutoff of every active inventory.
// Caller holds s.mu.
func (s *Store) pruneInventoryRevisionsLocked() {
	if len(s.activeSnapshots) == 0 {
		clear(s.inventoryRevisions)
		return
	}
	oldest := uint64(math.MaxUint64)
	for revision := range s.activeSnapshots {
		if revision < oldest {
			oldest = revision
		}
	}
	for leaseUUID, revision := range s.inventoryRevisions {
		if revision <= oldest {
			delete(s.inventoryRevisions, leaseUUID)
		}
	}
}

// deleteDurable removes placement while retaining its current lifecycle
// capability for delayed teardown callbacks. Any unresolved attempt marker is
// cleared in the same transaction. Caller holds s.mu and performs the placement
// cache delete after this succeeds.
func (s *Store) deleteDurable(leaseUUID, operation string) error {
	capability, capabilityExists := s.lifecycleCache[leaseUUID]
	capability, retainCapability := lifecycleAfterPlacementDelete(
		capability, s.cache[leaseUUID],
	)
	var capabilityEncoded []byte
	var err error
	if capabilityExists && retainCapability {
		capabilityEncoded, err = encodeLifecycleCapability(capability)
		if err != nil {
			return mutationFailure("encode lifecycle capability for "+operation, err)
		}
	}
	if err := s.updateRuntimeAuthority(func(tx *bolt.Tx) error {
		if err := rejectPendingMaintenanceTx(tx, leaseUUID); err != nil {
			return err
		}
		placements := tx.Bucket(bucketName)
		capabilities := tx.Bucket(lifecycleCapabilityBucketName)
		if placements == nil || capabilities == nil {
			return errors.New("placement lifecycle buckets missing")
		}
		if err := placements.Delete([]byte(leaseUUID)); err != nil {
			return err
		}
		if capabilityExists && retainCapability {
			if err := capabilities.Put([]byte(leaseUUID), capabilityEncoded); err != nil {
				return err
			}
		} else if err := capabilities.Delete([]byte(leaseUUID)); err != nil {
			return err
		}
		return reclaimDetachedMaintenanceCommandsForLeaseTx(tx, leaseUUID)
	}); err != nil {
		return mutationFailure(operation, err)
	}
	if capabilityExists && retainCapability {
		s.cacheWrittenLifecycleLocked(leaseUUID, capability)
	} else {
		delete(s.lifecycleCache, leaseUUID)
	}
	return nil
}

func mutationFailure(operation string, err error) error {
	metrics.PlacementWriteFailuresTotal.Inc()
	return fmt.Errorf("failed to %s: %w", operation, err)
}
