package shared

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
)

var migrationDestinationsBucket = []byte("migration_destinations_v1")

type destinationPhase string

const (
	destinationHeld     destinationPhase = "held"
	destinationWaiting  destinationPhase = "waiting"
	destinationBound    destinationPhase = "bound"
	destinationCanceled destinationPhase = "canceled"
)

// The two origins have independent command types. On disk exactly one
// must be present, including in an abort-before-reserve tombstone.
// Keeping source first preserves the original retained encoding byte for byte.
type destinationOrigin struct {
	Source  *migration.RetainedSource `json:"source,omitempty"`
	Running *migration.RunningOrigin  `json:"running,omitempty"`
}

func (o destinationOrigin) intent() (migration.Intent, error) {
	switch {
	case o.Source != nil && o.Running == nil:
		return o.Source.Intent, o.Source.Validate()
	case o.Running != nil && o.Source == nil:
		return o.Running.Source.Intent, o.Running.Validate()
	default:
		return migration.Intent{}, errors.New("expected one migration destination origin")
	}
}

// Both records have already been validated. The canonical intent digest
// covers every target field, including their order.
func (o destinationOrigin) matches(other destinationOrigin) bool {
	if o.Source != nil {
		return other.Source != nil && *o.Source == *other.Source
	}
	return o.Running != nil && other.Running != nil && *o.Running == *other.Running
}

// Terminal records retain the complete source identity and intent digest.
// Dropping the active payload always shrinks the record, so cancellation
// needs no additional inspection space or new replay slot.
type destinationRecord struct {
	importCheckpoint epochCheckpoint
	sealing          sealTransition
	snapshotting     PrivateImportSeal
	destinationOrigin
	Fence        uint64              `json:"fence"`
	Phase        destinationPhase    `json:"phase"`
	Booking      *destinationPayload `json:"booking,omitempty"`
	Received     *receivedPrefix     `json:"received,omitempty"`
	FrozenLayout *transferLayoutV2   `json:"snapshot,omitempty"`
}

type destinationPayload struct {
	Target    migration.Target  `json:"target"`
	Quote     DestinationQuote  `json:"quote"`
	Stopped   *stoppedExtension `json:"stopped,omitempty"`
	ImportSet *importSetBinding `json:"import_set,omitempty"`
}

// Only the suffix is new. Derive the signed prefix and B's fence from
// the original immutable booking so that the journal cannot disagree
// with itself about either identity.
type stoppedExtension struct {
	TransactionSHA256 string `json:"transaction_sha256"`
	CloseIntentID     string `json:"close_intent_id"`
	RetentionFence    uint64 `json:"retention_fence"`
	Generation        int    `json:"generation"`
	RowSHA256         string `json:"row_sha256"`
}

func (r destinationRecord) stopped() (migration.StoppedSource, error) {
	if r.Phase != destinationBound || r.Running == nil || r.Booking == nil || r.Booking.Stopped == nil {
		return migration.StoppedSource{}, errors.New("destination has no stopped binding")
	}
	x := r.Booking.Stopped
	stop := migration.StoppedSource{
		Close: migration.CloseBinding{
			Source: r.Running.Source, SourceFence: r.Running.SourceFence,
			DestinationFence: r.Fence, TransactionSHA256: x.TransactionSHA256,
		},
		CloseIntentID: x.CloseIntentID, RetentionFence: x.RetentionFence,
		Generation: x.Generation, RowSHA256: x.RowSHA256,
	}
	return stop, stop.Validate()
}

func (r destinationRecord) active() bool {
	return r.Phase == destinationHeld || r.Phase == destinationWaiting || r.Phase == destinationBound || r.hasPrivateSeal()
}

func (r destinationRecord) validate(tx *bolt.Tx, key string) (destinationCharge, error) {
	var none destinationCharge
	intent, err := r.intent()
	if err != nil {
		return none, err
	}
	journal := tx.Bucket(migrationDestinationsBucket)
	identity := tx.Bucket(storeIdentityBucketName)
	if journal == nil || identity == nil || string(identity.Get(storeIdentityStorageIDKey)) != intent.Destination.StorageID ||
		key != intent.Key() || r.Fence == 0 || r.Fence > journal.Sequence() {
		return none, errors.New("migration destination identity or fence mismatch")
	}
	if (r.Phase == destinationFrozen) != (r.FrozenLayout != nil) {
		return none, errInvalidCheckpoint
	}
	if err := r.validateReceived(); err != nil {
		return none, err
	}
	if r.Phase == destinationCanceled && r.Booking == nil {
		return none, nil
	}
	if r.Booking == nil {
		return none, errors.New("missing destination booking")
	}
	if r.hasPrivateSeal() {
		r.Phase, err = r.validatedSealOrigin()
		if err != nil {
			return none, err
		}
	}
	target := r.Booking.Target
	switch {
	case r.Phase == destinationHeld && r.Source != nil && r.Booking.Stopped == nil:
		err = (migration.DestinationRequest{Source: *r.Source, Target: target}).Validate()
	case r.Phase == destinationWaiting && r.Running != nil && r.Booking.Stopped == nil:
		err = (migration.RunningDestinationRequest{Origin: *r.Running, Target: target}).Validate()
	case r.Phase == destinationBound && r.Running != nil:
		if _, err = r.stopped(); err != nil {
			return none, err
		}
		err = (migration.RunningDestinationRequest{Origin: *r.Running, Target: target}).Validate()
	default:
		return none, errors.New("incompatible destination phase and origin")
	}
	if err != nil {
		return none, err
	}
	if err := r.validateImportSet(); err != nil {
		return none, err
	}
	if r.FrozenLayout != nil {
		if err := r.validateSnapshot(); err != nil {
			return none, err
		}
	}
	q := r.Booking.Quote
	hash, err := q.Digest()
	if err != nil || hash != target.DestinationQuoteSHA256 || q.PolicyRevision != target.PolicyRevision {
		return none, errors.New("destination pricing differs from the migration intent")
	}
	return q.charge(target.Items)
}

// The maximum extension contains two 64-byte hex digests, one canonical
// UUID, two nonnegative decimal integers and the fixed JSON keys. A test
// encodes the maximum values to keep this bound live across schema changes.
const stoppedExtensionAllowance = 512

// An accepted instance must still fit the owner journal even when a
// different booking consumes the last unreserved byte during the copy.
// Prepay one protected source and layout description, then one short
// epoch, project, inode and comparison record per possible volume. The
// layout can have fewer volumes than the requested instance count.
const (
	importSetAllowance    = 384
	importMemberAllowance = 320
)

func (r destinationRecord) growth() (int, error) {
	if r.Phase == destinationCanceled && r.Booking == nil {
		return 0, nil
	}
	if !r.active() || r.Booking == nil {
		return 0, errors.New("invalid destination journal reservation")
	}
	count, err := backend.ValidateOperationQuantities(r.Booking.Target.Items)
	if err != nil {
		return 0, err
	}
	// count is in [1, MaxOperationQuantity].
	extra := importSetAllowance + count*importMemberAllowance
	if set := r.Booking.ImportSet; set != nil {
		data, err := json.Marshal(set)
		if err != nil || len(data)+len(`,"import_set":`) > extra {
			return 0, errors.New("destination import record exceeds reservation")
		}
		extra -= len(data) + len(`,"import_set":`)
	}
	used, err := r.Received.encodedSize()
	if err != nil || used > extra {
		return 0, errors.New("received prefix exceeds destination journal reservation")
	}
	extra -= used
	if r.Phase == destinationWaiting {
		extra += stoppedExtensionAllowance
	}
	// Reserve the complete field separately from the per-member
	// allowance. Unused member slots cannot pay for a larger layout.
	limit := r.Booking.Target.LayoutBytes
	if limit < 0 || limit > maxAuthoritativeRecordBytes {
		return 0, errors.New("invalid destination layout reservation")
	}
	if r.FrozenLayout != nil {
		body, err := json.Marshal(r.FrozenLayout)
		if err != nil || len(body) > limit {
			return 0, errInvalidCheckpoint
		}
		extra += limit - len(body)
	} else if limit > 0 {
		extra += len(`,"snapshot":`) + limit
	}
	return extra, nil
}

func (r destinationRecord) chargeGrowth(budget *authoritativeInspectionBudget, size int) error {
	extra, err := r.growth()
	if err != nil {
		return err
	}
	if extra > budget.limits.maxRecordBytes-size || int64(extra) > budget.limits.maxTotalBytes-budget.bytes {
		return errors.New("insufficient destination journal space for migration progress")
	}
	budget.bytes += int64(extra)
	return nil
}

func readDestination(tx *bolt.Tx, key string) (*destinationRecord, heldBooking, error) {
	var none heldBooking
	journal := tx.Bucket(migrationDestinationsBucket)
	if journal == nil {
		return nil, none, nil
	}
	raw := journal.Get([]byte(key))
	if raw == nil {
		if journal.Bucket([]byte(key)) != nil {
			return nil, none, errors.New("nested migration destination bucket")
		}
		return nil, none, nil
	}
	var record destinationRecord
	if err := decodeStrictAuthoritativeObject(raw, maxAuthoritativeRecordBytes, &record); err != nil {
		return nil, none, err
	}
	canonical, err := json.Marshal(record)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, none, errors.New("noncanonical destination record")
	}
	if err := record.decodeImportEpoch(tx, key, raw); err != nil {
		return nil, none, err
	}
	cost, err := record.validate(tx, key)
	if err != nil {
		return nil, none, err
	}
	if record.Phase == destinationCanceled {
		return &record, none, nil
	}
	intent, err := record.intent()
	if err != nil {
		return nil, none, err
	}
	extra, err := record.growth()
	if err != nil {
		return nil, none, err
	}
	return &record, heldBooking{growth: extra, sourceLease: intent.SourceLease, tenant: intent.Tenant, charge: cost, digest: sourceDigest(raw), epochChecksum: record.importCheckpoint.Checksum}, nil
}

// Every sequence number is permanent, including abort-before-reserve.
// A missing fence on startup is an integrity failure, never a free slot.
func inspectDestinations(tx *bolt.Tx, backendName string) (destinationLedger, error) {
	if err := importEpochs.requireEpochOwners(tx, migrationDestinationsBucket); err != nil {
		return destinationLedger{}, err
	}
	l := destinationLedger{budget: newStoppedAuthoritativeInspectionBudget(), held: make(map[string]heldBooking)}
	journal := tx.Bucket(migrationDestinationsBucket)
	if journal == nil {
		return l, nil
	}
	seen := make(map[uint64]struct{})
	err := journal.ForEach(func(k, raw []byte) error {
		if err := l.budget.observe(k, raw); err != nil {
			return err
		}
		key := string(k)
		record, held, err := readDestination(tx, key)
		if err != nil {
			return err
		}
		if record == nil {
			return errors.New("missing migration destination record")
		}
		if err := record.chargeGrowth(&l.budget, len(raw)); err != nil {
			return err
		}
		intent, err := record.intent()
		if err != nil || (backendName != "" && backendName != intent.Destination.Backend) {
			return errors.New("missing or foreign migration destination record")
		}
		if _, ok := seen[record.Fence]; ok {
			return errors.New("repeated destination reservation fence")
		}
		seen[record.Fence] = struct{}{}
		if record.active() {
			l.held[key] = held
		}
		return nil
	})
	if err != nil {
		return destinationLedger{}, err
	}
	if uint64(len(seen)) != journal.Sequence() {
		return destinationLedger{}, errors.New("missing destination reservation fence")
	}
	if err := l.rebuild(); err != nil {
		return destinationLedger{}, err
	}
	return l, nil
}

// Attach to exactly one fresh projection before publishing the opened
// store. With new admissions disabled, existing charges must still be
// recoverable even if their SKUs are no longer configured.
func (s *RetentionStore) recoverDestinations() error {
	p := s.destinationConfig.Pool
	if p != nil {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.destinations.owner != nil {
			return errors.New("pool already has a destination ledger")
		}
	}
	var projection destinationLedger
	if err := s.view(func(tx *bolt.Tx) error {
		var err error
		projection, err = inspectDestinations(tx, s.binding.backendName)
		return err
	}); err != nil {
		return err
	}
	if p == nil {
		if len(projection.held) != 0 {
			return errors.New("destination obligations require their resource pool")
		}
		return nil
	}
	if err := projection.checkLive(p.allocatedCPU, p.allocatedMemory, p.allocatedDisk); err != nil {
		return err
	}
	projection.owner = s
	p.destinations = projection
	return nil
}

// The old projection remains in force until the identity-bound transaction
// returns success. A commit error latches the storage authority gate, also
// consulted by every pool admission and routing snapshot.
func (p *ResourcePool) writeDestination(tx *bolt.Tx, record destinationRecord) (destinationLedger, error) {
	var none destinationLedger
	journal := tx.Bucket(migrationDestinationsBucket)
	intent, err := record.intent()
	if err != nil {
		return none, err
	}
	key := intent.Key()
	body, err := record.encodeImportEpoch(tx, key)
	if err != nil {
		return none, err
	}
	next := p.destinations
	if previous := journal.Get([]byte(key)); previous != nil {
		next.budget.rows--
		next.budget.bytes -= int64(len(key) + len(previous) + next.held[key].growth)
	}
	if err := next.budget.observe([]byte(key), body); err != nil {
		return none, err
	}
	if err := record.chargeGrowth(&next.budget, len(body)); err != nil {
		return none, err
	}
	if err := journal.Put([]byte(key), body); err != nil {
		return none, err
	}
	stored, held, err := readDestination(tx, key)
	if err != nil {
		return none, err
	}
	if stored == nil || uint64(next.budget.rows) != journal.Sequence() {
		return none, errors.New("migration destination journal diverged")
	}
	next.held = maps.Clone(next.held)
	if record.Phase == destinationCanceled {
		delete(next.held, key)
	} else {
		next.held[key] = held
	}
	if err := next.rebuild(); err != nil {
		return none, err
	}
	if err := next.checkLive(p.allocatedCPU, p.allocatedMemory, p.allocatedDisk); err != nil {
		return none, err
	}
	return next, nil
}
