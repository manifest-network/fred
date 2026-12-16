package migration

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"time"

	"github.com/manifest-network/fred/internal/backend"
)

const (
	ExportPath = "/migrations/source/export"
	ImportPath = "/migrations/destination/import"
	// MaxTransferCommandBytes bounds the canonical signed body in either direction.
	MaxTransferCommandBytes = 32 << 10
)

// ProtectedSource is a portable description of A's current pin. The
// origin digest identifies the exact earlier retained observation or the
// complete armed close and stopped extension. The row digest identifies
// the protected row, which may differ from the observed retained row.
// Neither a description nor its hash grants access to a volume.
type ProtectedSource struct {
	Intent       Intent `json:"intent"`
	OriginSHA256 string `json:"origin_sha256"`
	SourceFence  uint64 `json:"source_fence"`
	Generation   int    `json:"generation"`
	RowSHA256    string `json:"row_sha256"`
}

func (s ProtectedSource) Validate() error {
	if s.SourceFence == 0 || s.Generation < 0 || !validDigest(s.RowSHA256) || !validDigest(s.OriginSHA256) {
		return errors.New("incomplete protected migration source")
	}
	return s.Intent.Validate()
}

func sourceOriginHash(domain string, value any) (string, error) {
	body, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(append([]byte(domain+"\x00"), body...))
	return hex.EncodeToString(sum[:]), nil
}

// Protecting a retained row advances its generation exactly once.
func (s RetainedSource) Protected(fence uint64, rowSHA256 string) (ProtectedSource, error) {
	if err := s.Validate(); err != nil {
		return ProtectedSource{}, err
	}
	if s.Generation == math.MaxInt || rowSHA256 == s.RowSHA256 {
		return ProtectedSource{}, errors.New("retained pin must advance to a new row")
	}
	origin, err := sourceOriginHash("fred/retained/v1", s)
	if err != nil {
		return ProtectedSource{}, err
	}
	protected := ProtectedSource{Intent: s.Intent, OriginSHA256: origin, SourceFence: fence, Generation: s.Generation + 1, RowSHA256: rowSHA256}
	if err := protected.Validate(); err != nil {
		return ProtectedSource{}, err
	}
	return protected, nil
}

// A protected close already created the final migrating generation.
func (s StoppedSource) Protected() (ProtectedSource, error) {
	if err := s.Validate(); err != nil {
		return ProtectedSource{}, err
	}
	origin, err := sourceOriginHash("fred/stopped/v1", s)
	if err != nil {
		return ProtectedSource{}, err
	}
	return ProtectedSource{
		Intent: s.Close.Source.Intent, OriginSHA256: origin,
		SourceFence: s.RetentionFence, Generation: s.Generation, RowSHA256: s.RowSHA256,
	}, nil
}

// Transfer names one attempt for one 1-based ordinal in the agreed
// ordered layout. Every retry and every new volume needs a fresh epoch.
// There are no paths, project IDs, network addresses or process options.
type Transfer struct {
	Source           ProtectedSource `json:"source"`
	DestinationFence uint64          `json:"destination_fence"`
	LayoutSHA256     string          `json:"layout_sha256"`
	Volume           int             `json:"volume"`
	Epoch            uint64          `json:"epoch"`
}

func (t Transfer) Validate() error {
	if t.Epoch == 0 || t.DestinationFence == 0 || t.Volume < 1 || t.Volume > backend.MaxOperationQuantity || !validDigest(t.LayoutSHA256) {
		return errors.New("invalid migration transfer scope")
	}
	return t.Source.Validate()
}

// Digest is the only request identity exchanged on the peer stream.
// Both endpoints derive it independently from their own signed command.
func (t Transfer) Digest() ([sha256.Size]byte, error) {
	if err := t.Validate(); err != nil {
		return [sha256.Size]byte{}, err
	}
	body, err := json.Marshal(t)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(append([]byte("fred/transfer/v1\x00"), body...)), nil
}

type authenticatedTransfer struct {
	issuer  *issuer
	scope   Transfer
	expires time.Time
}

// Grants are signed control-plane requests. The local owner must still
// consume the epoch and revalidate custody at worker admission.
type ExportGrant struct{ authorizeExport authenticatedTransfer }
type ImportGrant struct{ authorizeImport authenticatedTransfer }

func (v Verifier) VerifyExport(r *http.Request, body []byte) (ExportGrant, error) {
	c, err := v.verifyTransfer(r, body)
	if err != nil {
		return ExportGrant{}, err
	}
	if err := c.scope.Source.Intent.Source.checkPath(r, ExportPath); err != nil {
		return ExportGrant{}, err
	}
	return ExportGrant{authorizeExport: c}, nil
}

func (v Verifier) VerifyImport(r *http.Request, body []byte) (ImportGrant, error) {
	c, err := v.verifyTransfer(r, body)
	if err != nil {
		return ImportGrant{}, err
	}
	if err := c.scope.Source.Intent.Destination.checkPath(r, ImportPath); err != nil {
		return ImportGrant{}, err
	}
	return ImportGrant{authorizeImport: c}, nil
}

func (v Verifier) verifyTransfer(r *http.Request, body []byte) (authenticatedTransfer, error) {
	var scope Transfer
	expires, err := v.verifyEnvelope(r, body, MaxTransferCommandBytes, &scope)
	if err != nil {
		return authenticatedTransfer{}, err
	}
	if err := scope.Validate(); err != nil {
		return authenticatedTransfer{}, err
	}
	return authenticatedTransfer{issuer: v.issuer, scope: scope, expires: expires}, nil
}

func (a Authority) Export(c ExportGrant) (Transfer, error) {
	return a.acceptTransfer(c.authorizeExport)
}

func (a Authority) Import(c ImportGrant) (Transfer, error) {
	return a.acceptTransfer(c.authorizeImport)
}

func (a Authority) acceptTransfer(c authenticatedTransfer) (Transfer, error) {
	if a.issuer == nil || a.issuer != c.issuer || !time.Now().Before(c.expires) {
		return Transfer{}, errors.New("missing, foreign or expired migration transfer grant")
	}
	return c.scope, nil
}
