package migration

import (
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"
)

const (
	ReserveRunningDestinationPath = "/migrations/destination/running/reserve"
	AbortRunningDestinationPath   = "/migrations/destination/running/abort"
	BindDestinationPath           = "/migrations/destination/running/bind-stopped"
)

// RunningOrigin commits to the release pinned by A before B allocates
// its own fence. It cannot identify a stopped generation.
type RunningOrigin struct {
	Source      RunningSource `json:"source"`
	SourceFence uint64        `json:"source_fence"`
}

func (o RunningOrigin) Validate() error {
	if o.SourceFence == 0 {
		return errors.New("missing running source fence")
	}
	return o.Source.Validate()
}

func (b CloseBinding) Origin() RunningOrigin {
	return RunningOrigin{Source: b.Source, SourceFence: b.SourceFence}
}

type RunningDestinationRequest struct {
	Origin RunningOrigin `json:"origin"`
	Target Target        `json:"target"`
}

func (r RunningDestinationRequest) Validate() error {
	if err := r.Origin.Validate(); err != nil {
		return err
	}
	if err := r.Target.validateFor(r.Origin.Source.Intent); err != nil {
		return err
	}
	// A reservation command carries the target and has a larger wire
	// budget. Even the widest valid post-close statement must fit the
	// smaller source command envelope before we invite a client to close.
	digest := strings.Repeat("a", 64)
	body, err := json.Marshal(StoppedSource{
		Close: CloseBinding{
			Source: r.Origin.Source, SourceFence: r.Origin.SourceFence,
			DestinationFence: math.MaxUint64, TransactionSHA256: digest,
		},
		CloseIntentID: r.Origin.Source.Intent.SourceLease, RetentionFence: math.MaxUint64,
		Generation: math.MaxInt, RowSHA256: digest,
	})
	if err != nil || len(body) > maxSourceCommandBytes {
		return errors.New("running destination cannot fit stopped source command")
	}
	return nil
}

type authenticatedRunningDestination struct {
	issuer  *issuer
	request RunningDestinationRequest
	expires time.Time
}

type ReserveRunningDestination struct {
	reserveLive authenticatedRunningDestination
}
type AbortRunningDestination struct {
	cancelLive authenticatedRunningDestination
}

func (v Verifier) VerifyReserveRunningDestination(r *http.Request, body []byte) (ReserveRunningDestination, error) {
	c, err := v.verifyRunningDestination(r, body, ReserveRunningDestinationPath)
	if err != nil {
		return ReserveRunningDestination{}, err
	}
	return ReserveRunningDestination{reserveLive: c}, nil
}

func (v Verifier) VerifyAbortRunningDestination(r *http.Request, body []byte) (AbortRunningDestination, error) {
	c, err := v.verifyRunningDestination(r, body, AbortRunningDestinationPath)
	if err != nil {
		return AbortRunningDestination{}, err
	}
	return AbortRunningDestination{cancelLive: c}, nil
}

func (v Verifier) verifyRunningDestination(r *http.Request, body []byte, path string) (authenticatedRunningDestination, error) {
	var request RunningDestinationRequest
	expires, err := v.verifyEnvelope(r, body, maxDestinationCommandBytes, &request)
	if err != nil {
		return authenticatedRunningDestination{}, err
	}
	if err := request.Validate(); err != nil {
		return authenticatedRunningDestination{}, err
	}
	if err := request.Origin.Source.Intent.Destination.checkPath(r, path); err != nil {
		return authenticatedRunningDestination{}, err
	}
	return authenticatedRunningDestination{issuer: v.issuer, request: request, expires: expires}, nil
}

func (a Authority) ReserveRunningDestination(c ReserveRunningDestination) (RunningDestinationRequest, error) {
	return a.acceptRunningDestination(c.reserveLive)
}

func (a Authority) AbortRunningDestination(c AbortRunningDestination) (RunningDestinationRequest, error) {
	return a.acceptRunningDestination(c.cancelLive)
}

func (a Authority) acceptRunningDestination(c authenticatedRunningDestination) (RunningDestinationRequest, error) {
	if a.issuer == nil || a.issuer != c.issuer || !time.Now().Before(c.expires) {
		return RunningDestinationRequest{}, errors.New("missing, foreign or expired running destination command")
	}
	r := c.request
	r.Target.Items = slices.Clone(r.Target.Items)
	return r, nil
}

// BindDestination carries the coordinator's assertion of A's exact
// stopped receipt to B. A's BindStopped command cannot be used on B.
type BindDestination struct {
	bindDestinationIssuer *issuer
	destinationStop       StoppedSource
	bindDestinationExpiry time.Time
}

func (v Verifier) VerifyBindDestination(r *http.Request, body []byte) (BindDestination, error) {
	var s StoppedSource
	expires, err := v.verifyEnvelope(r, body, maxSourceCommandBytes, &s)
	if err != nil {
		return BindDestination{}, err
	}
	if err := s.Validate(); err != nil {
		return BindDestination{}, err
	}
	if err := s.Close.Source.Intent.Destination.checkPath(r, BindDestinationPath); err != nil {
		return BindDestination{}, err
	}
	return BindDestination{bindDestinationIssuer: v.issuer, destinationStop: s, bindDestinationExpiry: expires}, nil
}

func (a Authority) BindDestination(c BindDestination) (StoppedSource, error) {
	if a.issuer == nil || a.issuer != c.bindDestinationIssuer || !time.Now().Before(c.bindDestinationExpiry) {
		return StoppedSource{}, errors.New("missing, foreign or expired destination binding")
	}
	return c.destinationStop, nil
}
