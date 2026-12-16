package migration

import (
	"errors"
	"net/http"
	"time"
)

const (
	PinRunningPath   = "/migrations/source/running/pin"
	ArmClosePath     = "/migrations/source/running/arm"
	AbortRunningPath = "/migrations/source/running/abort"
	ExcludeClosePath = "/migrations/source/running/exclude"
)

// RunningSource is an observation, never evidence of a stopped volume set.
// The release digest covers the complete release including runtime identity.
// The head digest covers the exact settled callback head or canonical absence.
// Neither the callback capability nor an operation ID goes on the wire.
type RunningSource struct {
	Intent         Intent `json:"intent"`
	ReleaseVersion int    `json:"release_version"`
	ReleaseSHA256  string `json:"release_sha256"`
	HeadSHA256     string `json:"head_sha256"`
}

func (s RunningSource) Validate() error {
	if s.ReleaseVersion <= 0 || !validDigest(s.ReleaseSHA256) || !validDigest(s.HeadSHA256) {
		return errors.New("invalid running migration source")
	}
	return s.Intent.Validate()
}

// CloseBinding extends an exact running observation with both host fences
// and the digest of the client's signed close transaction. The coordinator
// must establish both reservations before asking A to arm this one close.
// No transaction bytes are transferred to either backend.
type CloseBinding struct {
	Source            RunningSource `json:"source"`
	SourceFence       uint64        `json:"source_fence"`
	DestinationFence  uint64        `json:"destination_fence"`
	TransactionSHA256 string        `json:"transaction_sha256"`
}

func (b CloseBinding) Validate() error {
	if b.SourceFence == 0 || b.DestinationFence == 0 || !validDigest(b.TransactionSHA256) {
		return errors.New("incomplete migration close binding")
	}
	return b.Source.Validate()
}

type authenticatedRunning struct {
	issuer  *issuer
	source  RunningSource
	expires time.Time
}

type authenticatedClose struct {
	issuer  *issuer
	binding CloseBinding
	expires time.Time
}

// Different private field names also forbid explicit conversion between
// commands with otherwise identical underlying representations.
type PinRunning struct{ protectRunning authenticatedRunning }
type AbortRunning struct{ cancelRunning authenticatedRunning }
type ArmClose struct{ armClose authenticatedClose }

// ExcludeClose is the coordinator's explicit assertion that this exact
// transaction cannot land and no retries remain possible. A cancellation,
// timeout or ACTIVE lease observation cannot substitute for this command.
// The coordinator is responsible for verifying the external evidence.
type ExcludeClose struct{ excludeClose authenticatedClose }

func (v Verifier) VerifyPinRunning(r *http.Request, body []byte) (PinRunning, error) {
	c, err := v.verifyRunning(r, body, PinRunningPath)
	if err != nil {
		return PinRunning{}, err
	}
	return PinRunning{protectRunning: c}, nil
}

func (v Verifier) VerifyAbortRunning(r *http.Request, body []byte) (AbortRunning, error) {
	c, err := v.verifyRunning(r, body, AbortRunningPath)
	if err != nil {
		return AbortRunning{}, err
	}
	return AbortRunning{cancelRunning: c}, nil
}

func (v Verifier) VerifyArmClose(r *http.Request, body []byte) (ArmClose, error) {
	c, err := v.verifyClose(r, body, ArmClosePath)
	if err != nil {
		return ArmClose{}, err
	}
	return ArmClose{armClose: c}, nil
}

func (v Verifier) VerifyExcludeClose(r *http.Request, body []byte) (ExcludeClose, error) {
	c, err := v.verifyClose(r, body, ExcludeClosePath)
	if err != nil {
		return ExcludeClose{}, err
	}
	return ExcludeClose{excludeClose: c}, nil
}

func (v Verifier) verifyRunning(r *http.Request, body []byte, path string) (authenticatedRunning, error) {
	var source RunningSource
	expires, err := v.verifyEnvelope(r, body, maxSourceCommandBytes, &source)
	if err != nil {
		return authenticatedRunning{}, err
	}
	if err := source.Validate(); err != nil {
		return authenticatedRunning{}, err
	}
	if err := source.Intent.Source.checkPath(r, path); err != nil {
		return authenticatedRunning{}, err
	}
	return authenticatedRunning{issuer: v.issuer, source: source, expires: expires}, nil
}

func (v Verifier) verifyClose(r *http.Request, body []byte, path string) (authenticatedClose, error) {
	var binding CloseBinding
	expires, err := v.verifyEnvelope(r, body, maxSourceCommandBytes, &binding)
	if err != nil {
		return authenticatedClose{}, err
	}
	if err := binding.Validate(); err != nil {
		return authenticatedClose{}, err
	}
	if err := binding.Source.Intent.Source.checkPath(r, path); err != nil {
		return authenticatedClose{}, err
	}
	return authenticatedClose{issuer: v.issuer, binding: binding, expires: expires}, nil
}

func (a Authority) PinRunning(c PinRunning) (RunningSource, error) {
	return a.acceptRunning(c.protectRunning)
}

func (a Authority) AbortRunning(c AbortRunning) (RunningSource, error) {
	return a.acceptRunning(c.cancelRunning)
}

func (a Authority) ArmClose(c ArmClose) (CloseBinding, error) {
	return a.acceptClose(c.armClose)
}

func (a Authority) ExcludeClose(c ExcludeClose) (CloseBinding, error) {
	return a.acceptClose(c.excludeClose)
}

func (a Authority) acceptRunning(c authenticatedRunning) (RunningSource, error) {
	if a.issuer == nil || a.issuer != c.issuer || !time.Now().Before(c.expires) {
		return RunningSource{}, errors.New("missing, foreign or expired running source command")
	}
	return c.source, nil
}

func (a Authority) acceptClose(c authenticatedClose) (CloseBinding, error) {
	if a.issuer == nil || a.issuer != c.issuer || !time.Now().Before(c.expires) {
		return CloseBinding{}, errors.New("missing, foreign or expired migration close command")
	}
	return c.binding, nil
}
