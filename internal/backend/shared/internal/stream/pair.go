package stream

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/manifest-network/fred/internal/migration"
)

// ErrPair indicates a missing, duplicate or failed peer exchange.
var ErrPair = errors.New("migration peer readiness not established")

// These opaque links exist only after both hosts have exchanged distinct
// post-admission messages on this connection. A successful initial
// handshake or a different connection for the same grant is insufficient.
type SenderLink struct{ readySender *session }
type ReceiverLink struct{ readyReceiver *session }

func (p SenderLink) Matches(c ExportSession) bool {
	return p.readySender != nil && p.readySender == c.outbound
}
func (p ReceiverLink) Matches(c ImportSession) bool {
	return p.readyReceiver != nil && p.readyReceiver == c.inbound
}

type readiness struct {
	request, reply []byte
	by             time.Time
	detach         func() bool
}

func (s *session) startPair(ctx context.Context) (readiness, error) {
	if ctx == nil || ctx.Err() != nil || !s.pairing.CompareAndSwap(false, true) {
		return readiness{}, ErrPair
	}
	end, ok := s.lease.ctx.Deadline()
	if !ok {
		_ = s.close()
		return readiness{}, ErrPair
	}
	by := time.Now().Add(s.lease.endpoint.limits.Handshake)
	if end.Before(by) {
		by = end
	}
	if d, ok := ctx.Deadline(); ok && d.Before(by) {
		by = d
	}
	if s.link.SetDeadline(by) != nil {
		_ = s.close()
		return readiness{}, ErrPair
	}
	state := s.link.ConnectionState()
	digest, err := s.scope.Digest()
	if err != nil {
		_ = s.close()
		return readiness{}, ErrPair
	}
	key, err := state.ExportKeyingMaterial("EXPORTER-Fred-Migration-Ready-v1", digest[:], sha256.Size)
	if err != nil {
		_ = s.close()
		return readiness{}, ErrPair
	}
	defer clear(key)
	return readiness{
		by: by, detach: context.AfterFunc(ctx, func() { _ = s.close() }),
		request: confirmation(key, "ready-import"), reply: confirmation(key, "ready-export"),
	}, nil
}

// Bound both the exchange and the interruption path. No local journal
// lock remains held across the network wait. Losing a reply cannot free
// a committed attempt, even if no worker has started on this side.
func (s *session) finishPair(ctx context.Context, p readiness) bool {
	if !p.detach() || ctx.Err() != nil || s.lease.ctx.Err() != nil || !time.Now().Before(p.by) {
		return false
	}
	end, ok := s.lease.ctx.Deadline()
	return ok && s.link.SetDeadline(end) == nil
}

func PairExport(ctx context.Context, c ExportSession, a migration.Authority) (SenderLink, error) {
	var none SenderLink
	if _, err := ConfirmExport(c, a); err != nil {
		return none, err
	}
	s := c.outbound
	p, err := s.startPair(ctx)
	if err != nil {
		return none, err
	}
	defer p.detach()
	if !receiveConfirmation(s.link, p.request) {
		_ = s.close()
		return none, ErrPair
	}
	if _, err := ConfirmExport(c, a); err != nil || ctx.Err() != nil || !sendConfirmation(s.link, p.reply) || !s.finishPair(ctx, p) {
		_ = s.close()
		return none, ErrPair
	}
	if _, err := ConfirmExport(c, a); err != nil {
		_ = s.close()
		return none, err
	}
	return SenderLink{readySender: s}, nil
}

func PairImport(ctx context.Context, c ImportSession, a migration.Authority) (ReceiverLink, error) {
	var none ReceiverLink
	if _, err := ConfirmImport(c, a); err != nil {
		return none, err
	}
	s := c.inbound
	p, err := s.startPair(ctx)
	if err != nil {
		return none, err
	}
	defer p.detach()
	if _, err := ConfirmImport(c, a); err != nil || ctx.Err() != nil || !sendConfirmation(s.link, p.request) || !receiveConfirmation(s.link, p.reply) || !s.finishPair(ctx, p) {
		_ = s.close()
		return none, ErrPair
	}
	if _, err := ConfirmImport(c, a); err != nil {
		_ = s.close()
		return none, err
	}
	return ReceiverLink{readyReceiver: s}, nil
}
