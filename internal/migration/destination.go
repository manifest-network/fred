package migration

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/manifest-network/fred/internal/backend"
)

const (
	ReservePath                = "/migrations/destination/reserve"
	AbortDestinationPath       = "/migrations/destination/abort"
	maxDestinationCommandBytes = 256 << 10
)

// Target fixes the desired stack before a new lease exists. The provider
// obtains both digests from the owning hosts. B must resolve its own cost
// again when it books the capacity. A quote supplies no sizing authority.
type Target struct {
	Items                  []backend.LeaseItem `json:"items"`
	SourceProfilesSHA256   string              `json:"source_profiles_sha256"`
	DestinationQuoteSHA256 string              `json:"destination_quote_sha256"`
	PolicyRevision         uint64              `json:"policy_revision"`
	// LayoutBytes reserves the encoded v2 layout on B before disruption.
	// Zero preserves earlier transfer-only intents byte for byte.
	LayoutBytes int `json:"layout_bytes,omitempty"`
}

func (t Target) Digest() (string, error) {
	if t.LayoutBytes < 0 || t.LayoutBytes > backend.MaxStoredReleaseHistoryBytes {
		return "", errors.New("invalid migration layout reservation")
	}
	if _, err := backend.ValidateOperationQuantities(t.Items); err != nil {
		return "", err
	}
	if !validDigest(t.SourceProfilesSHA256) || !validDigest(t.DestinationQuoteSHA256) || t.PolicyRevision == 0 {
		return "", errors.New("incomplete migration target")
	}
	seen := make(map[string]struct{}, len(t.Items))
	for _, item := range t.Items {
		if _, duplicate := seen[item.ServiceName]; duplicate || item.ServiceName == "" || item.SKU == "" {
			return "", errors.New("missing SKU or invalid migration service set")
		}
		for _, field := range []string{item.SKU, item.ServiceName, item.CustomDomain} {
			if strings.TrimSpace(field) != field || !utf8.ValidString(field) {
				return "", errors.New("invalid migration item encoding")
			}
		}
		seen[item.ServiceName] = struct{}{}
	}
	body, err := json.Marshal(t)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:]), nil
}

// DestinationRequest is the immutable reservation prefix for a retained
// source. It deliberately contains neither a destination lease ID nor a
// caller-supplied CPU, memory, disk or inode amount.
type DestinationRequest struct {
	Source RetainedSource `json:"source"`
	Target Target         `json:"target"`
}

func (r DestinationRequest) Validate() error {
	if err := r.Source.Validate(); err != nil {
		return err
	}
	return r.Target.validateFor(r.Source.Intent)
}

func (t Target) validateFor(intent Intent) error {
	digest, err := t.Digest()
	if err != nil {
		return err
	}
	if intent.IntentSHA256 != digest {
		return errors.New("migration target differs from intent")
	}
	return nil
}

func (r DestinationRequest) Clone() DestinationRequest {
	r.Target.Items = slices.Clone(r.Target.Items)
	return r
}

type authenticatedDestination struct {
	issuer  *issuer
	request DestinationRequest
	expires time.Time
}

type ReserveDestination struct{ reserve authenticatedDestination }
type AbortDestination struct{ cancelBooking authenticatedDestination }

func (v Verifier) VerifyReserve(r *http.Request, body []byte) (ReserveDestination, error) {
	c, err := v.verifyDestination(r, body, ReservePath)
	if err != nil {
		return ReserveDestination{}, err
	}
	return ReserveDestination{reserve: c}, nil
}

func (v Verifier) VerifyAbortDestination(r *http.Request, body []byte) (AbortDestination, error) {
	c, err := v.verifyDestination(r, body, AbortDestinationPath)
	if err != nil {
		return AbortDestination{}, err
	}
	return AbortDestination{cancelBooking: c}, nil
}

func (v Verifier) verifyDestination(r *http.Request, body []byte, path string) (authenticatedDestination, error) {
	var request DestinationRequest
	expires, err := v.verifyEnvelope(r, body, maxDestinationCommandBytes, &request)
	if err != nil {
		return authenticatedDestination{}, err
	}
	if err := request.Validate(); err != nil {
		return authenticatedDestination{}, err
	}
	if err := request.Source.Intent.Destination.checkPath(r, path); err != nil {
		return authenticatedDestination{}, err
	}
	return authenticatedDestination{issuer: v.issuer, request: request, expires: expires}, nil
}

func (a Authority) Reserve(c ReserveDestination) (DestinationRequest, error) {
	return a.acceptDestination(c.reserve)
}

func (a Authority) AbortDestination(c AbortDestination) (DestinationRequest, error) {
	return a.acceptDestination(c.cancelBooking)
}

func (a Authority) acceptDestination(c authenticatedDestination) (DestinationRequest, error) {
	if a.issuer == nil || a.issuer != c.issuer || !time.Now().Before(c.expires) {
		return DestinationRequest{}, errors.New("missing, foreign or expired migration destination command")
	}
	return c.request.Clone(), nil
}
