// Package migration defines the authenticated commands shared by providerd
// and the two backends of a cross-node restore. Storage and placement journals
// own the transitions. A signed request alone cannot transfer custody.
package migration

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/backendname"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/strictjson"
	"github.com/manifest-network/fred/internal/uuidv4"
)

const (
	Version               = 1
	PinPath               = "/migrations/source/pin"
	AbortSourcePath       = "/migrations/source/abort"
	commandLifetime       = 5 * time.Minute
	maxSourceCommandBytes = 16 << 10
)

// ID is a tenant-chosen migration UUID, distinct from the eventual restore
// operation ID. The tenant and provider scope it in every journal.
type ID struct{ value uuidv4.Value }

var errID = errors.New("migration ID must be a canonical UUIDv4")

func ParseID(text string) (ID, error) {
	v, err := uuidv4.Parse(text, errID)
	return ID{value: v}, err
}

func (id ID) String() string               { return id.value.String() }
func (id ID) MarshalJSON() ([]byte, error) { return id.value.EncodeJSON(errID) }
func (id *ID) UnmarshalJSON(data []byte) error {
	v, err := uuidv4.ParseJSON(data, errID)
	if err != nil {
		return err
	}
	*id = ID{value: v}
	return nil
}

// Peer binds the configured name to one immutable storage identity.
// The latter crosses durable boundaries in its canonical textual form.
type Peer struct {
	Backend   string `json:"backend"`
	StorageID string `json:"storage_id"`
}

func (p Peer) Validate() error {
	_, err := p.identity()
	return err
}

func (p Peer) identity() (backendidentity.ID, error) {
	if err := backendname.Validate(p.Backend); err != nil {
		return backendidentity.ID{}, err
	}
	return backendidentity.Parse(p.StorageID)
}

// Intent identifies the immutable placement decision prefix. IntentSHA256
// covers the ordered target items, both frozen resource snapshots and policy
// revision. It is fixed before the first command to either host.
type Intent struct {
	Version           uint8  `json:"version"`
	MigrationID       ID     `json:"migration_id"`
	Tenant            string `json:"tenant"`
	ProviderUUID      string `json:"provider_uuid"`
	SourceLease       string `json:"source_lease"`
	PlacementRevision uint64 `json:"placement_revision"`
	Source            Peer   `json:"source"`
	Destination       Peer   `json:"destination"`
	IntentSHA256      string `json:"intent_sha256"`
}

// DecodeDigest accepts the canonical nonzero SHA-256 representation
// used by migration commands and local observations. Invalid inputs
// never return partially decoded bytes.
func DecodeDigest(value string) ([sha256.Size]byte, bool) {
	var digest [sha256.Size]byte
	if len(value) != hex.EncodedLen(len(digest)) {
		return digest, false
	}
	_, err := hex.Decode(digest[:], []byte(value))
	if err != nil || digest == ([sha256.Size]byte{}) || value != hex.EncodeToString(digest[:]) {
		return [sha256.Size]byte{}, false
	}
	return digest, true
}

func validDigest(value string) bool {
	_, ok := DecodeDigest(value)
	return ok
}

func (i Intent) Validate() error {
	if i.Version != Version || !i.MigrationID.value.Valid() ||
		i.Tenant == "" || !utf8.ValidString(i.Tenant) || strings.TrimSpace(i.Tenant) != i.Tenant ||
		!backend.IsCanonicalLeaseUUID(i.ProviderUUID) || !backend.IsCanonicalLeaseUUID(i.SourceLease) ||
		i.PlacementRevision == 0 || !validDigest(i.IntentSHA256) {
		return errors.New("invalid migration intent")
	}
	a, err := i.Source.identity()
	if err != nil {
		return err
	}
	b, err := i.Destination.identity()
	if err != nil {
		return err
	}
	if a == b || i.Source.Backend == i.Destination.Backend {
		return errors.New("cross-node migration requires distinct backend and storage identities")
	}
	return nil
}

// Key excludes mutable request contents. A different destination or target
// under the same customer request must collide and fail the full comparison.
func (i Intent) Key() string {
	// A fixed-size string array always has a JSON encoding.
	data, _ := json.Marshal([3]string{i.ProviderUUID, i.Tenant, i.MigrationID.String()})
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

// RetainedSource names an exact inspected row. The hash also covers the
// manifest and volume names. A close retry can edit both at the same
// generation. This DTO has no mutation methods.
type RetainedSource struct {
	Intent     Intent `json:"intent"`
	Generation int    `json:"generation"`
	RowSHA256  string `json:"row_sha256"`
}

func (s RetainedSource) Validate() error {
	if s.Generation < 0 || !validDigest(s.RowSHA256) {
		return errors.New("invalid retained migration source")
	}
	return s.Intent.Validate()
}

// Distinct allocations must have distinct addresses, even with no payload.
type issuer struct{ _ byte }

// Verifier stays at the request boundary. The matching Authority is bound to
// one opened journal by the composition root and holds no signing material.
type Verifier struct {
	issuer *issuer
	keys   hmacauth.VerifyKeys
}
type Authority struct{ issuer *issuer }

func (a Authority) Valid() bool { return a.issuer != nil }

func NewBoundary(keys hmacauth.VerifyKeys) (Verifier, Authority, error) {
	if !keys.Valid() {
		return Verifier{}, Authority{}, errors.New("migration requires request verification keys")
	}
	identity := &issuer{}
	return Verifier{issuer: identity, keys: keys}, Authority{issuer: identity}, nil
}

type authenticatedSource struct {
	issuer  *issuer
	source  RetainedSource
	expires time.Time
}

// PinRetained and AbortSource are deliberately different command types.
// Each is authenticated over its own storage-bound path.
type PinRetained struct{ pin authenticatedSource }
type AbortSource struct{ abort authenticatedSource }

func (v Verifier) VerifyPin(r *http.Request, body []byte) (PinRetained, error) {
	request, err := v.verifySource(r, body, PinPath)
	if err != nil {
		return PinRetained{}, err
	}
	return PinRetained{pin: request}, nil
}

func (v Verifier) VerifyAbortSource(r *http.Request, body []byte) (AbortSource, error) {
	request, err := v.verifySource(r, body, AbortSourcePath)
	if err != nil {
		return AbortSource{}, err
	}
	return AbortSource{abort: request}, nil
}

func (v Verifier) verifySource(r *http.Request, body []byte, path string) (authenticatedSource, error) {
	var source RetainedSource
	expires, err := v.verifyEnvelope(r, body, maxSourceCommandBytes, &source)
	if err != nil {
		return authenticatedSource{}, err
	}
	if err := source.Validate(); err != nil {
		return authenticatedSource{}, err
	}
	if err := source.Intent.Source.checkPath(r, path); err != nil {
		return authenticatedSource{}, err
	}
	return authenticatedSource{issuer: v.issuer, source: source, expires: expires}, nil
}

// verifyEnvelope authenticates the exact wire image. Each command verifier
// still has to validate its domain and bind the right participant and verb.
func (v Verifier) verifyEnvelope(r *http.Request, body []byte, limit int, target any) (time.Time, error) {
	if v.issuer == nil || r == nil || r.URL == nil || r.Method != http.MethodPost ||
		len(body) > limit || len(r.Header.Values(hmacauth.SignatureHeader)) != 1 {
		return time.Time{}, errors.New("invalid migration request")
	}
	signature := r.Header.Get(hmacauth.SignatureHeader)
	if _, err := hmacauth.VerifyRequestKeys(v.keys, r, body, signature, commandLifetime); err != nil {
		return time.Time{}, err
	}
	stamp, _, ok := hmacauth.ParseSignature(signature)
	if !ok {
		return time.Time{}, errors.New("invalid migration signature")
	}
	if err := strictjson.DecodeObject(body, limit, target); err != nil {
		return time.Time{}, err
	}
	canonical, err := json.Marshal(target)
	if err != nil || !bytes.Equal(canonical, body) {
		return time.Time{}, errors.New("noncanonical migration command")
	}
	return time.Unix(stamp, 0).Add(commandLifetime), nil
}

func (p Peer) checkPath(r *http.Request, path string) error {
	id, err := p.identity()
	if err != nil {
		return err
	}
	expected, err := backendidentity.BoundPath(id, path)
	if err != nil || r.URL.RequestURI() != expected {
		return errors.New("wrong migration action or storage path")
	}
	return nil
}

func (a Authority) Pin(command PinRetained) (RetainedSource, error)   { return a.accept(command.pin) }
func (a Authority) Abort(command AbortSource) (RetainedSource, error) { return a.accept(command.abort) }

func (a Authority) accept(c authenticatedSource) (RetainedSource, error) {
	if a.issuer == nil || a.issuer != c.issuer || !time.Now().Before(c.expires) {
		return RetainedSource{}, errors.New("missing, foreign or expired migration command")
	}
	return c.source, nil
}
