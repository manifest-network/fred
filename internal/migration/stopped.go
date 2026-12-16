package migration

import (
	"errors"
	"net/http"
	"time"

	"github.com/manifest-network/fred/internal/backend"
)

const BindStoppedPath = "/migrations/source/running/bind-stopped"

// StoppedSource joins the pre-close permission to one exact protected
// post-close cohort. SourceFence and RetentionFence are independent
// sequences in separate journals, even if their numeric values coincide.
type StoppedSource struct {
	Close          CloseBinding `json:"close"`
	CloseIntentID  string       `json:"close_intent_id"`
	RetentionFence uint64       `json:"retention_fence"`
	Generation     int          `json:"generation"`
	RowSHA256      string       `json:"row_sha256"`
}

func (s StoppedSource) Validate() error {
	if err := s.Close.Validate(); err != nil {
		return err
	}
	if !backend.IsCanonicalLeaseUUID(s.CloseIntentID) || s.RetentionFence == 0 || s.Generation < 0 || !validDigest(s.RowSHA256) {
		return errors.New("invalid stopped source binding")
	}
	return nil
}

// BindStopped authorizes only the transition to a stopped reservation.
// It does not authorize transfer, cleanup or a change of destination.
type BindStopped struct {
	bindStoppedIssuer *issuer
	stoppedSource     StoppedSource
	bindStoppedExpiry time.Time
}

func (v Verifier) VerifyBindStopped(r *http.Request, body []byte) (BindStopped, error) {
	var s StoppedSource
	expires, err := v.verifyEnvelope(r, body, maxSourceCommandBytes, &s)
	if err != nil {
		return BindStopped{}, err
	}
	if err := s.Validate(); err != nil {
		return BindStopped{}, err
	}
	if err := s.Close.Source.Intent.Source.checkPath(r, BindStoppedPath); err != nil {
		return BindStopped{}, err
	}
	return BindStopped{bindStoppedIssuer: v.issuer, stoppedSource: s, bindStoppedExpiry: expires}, nil
}

func (a Authority) BindStopped(c BindStopped) (StoppedSource, error) {
	if a.issuer == nil || a.issuer != c.bindStoppedIssuer || !time.Now().Before(c.bindStoppedExpiry) {
		return StoppedSource{}, errors.New("missing, foreign or expired stopped source command")
	}
	return c.stoppedSource, nil
}
