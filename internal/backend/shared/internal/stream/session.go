package stream

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/manifest-network/fred/internal/migration"
)

var (
	ErrBusy      = errors.New("migration stream capacity exhausted")
	ErrPeer      = errors.New("migration stream does not match local peer policy")
	ErrHandshake = errors.New("migration stream authentication failed")
)

// Sessions deliberately expose no Read, Write, raw connection or start
// method. The data adapter must independently establish local custody and
// consume a one-use worker grant before it can use this channel.
type ExportSession struct {
	outbound      *session
	outboundGrant migration.ExportGrant
}
type ImportSession struct {
	inbound      *session
	inboundGrant migration.ImportGrant
}

func (c ExportSession) Close() error { return c.outbound.close() }
func (c ImportSession) Close() error { return c.inbound.close() }

type session struct {
	pairing       atomic.Bool
	processMu     sync.Mutex
	pipesPrepared *processPipes
	pipesTaken    bool
	runBound      atomic.Bool
	terminalSpent atomic.Bool
	link          *tls.Conn
	scope         migration.Transfer
	lease         *admission
	stop          sync.Once
	detachExpiry  func() bool
	err           error
}

type admission struct {
	endpoint *endpoint
	ctx      context.Context
	cancel   context.CancelFunc
	by       time.Time
}

func (e *endpoint) acquire(parent context.Context) (*admission, error) {
	if e == nil || parent == nil {
		return nil, ErrPeer
	}
	if err := parent.Err(); err != nil {
		return nil, err
	}
	select {
	case e.slots <- struct{}{}:
	default:
		return nil, ErrBusy
	}
	life, cancel := context.WithTimeout(parent, e.limits.Lifetime)
	end, _ := life.Deadline()
	by := time.Now().Add(e.limits.Handshake)
	if end.Before(by) {
		by = end
	}
	return &admission{endpoint: e, ctx: life, cancel: cancel, by: by}, nil
}

func (a *admission) release() {
	a.cancel()
	<-a.endpoint.slots
}

func (a *admission) attach(conn *tls.Conn, scope migration.Transfer) *session {
	s := &session{link: conn, scope: scope, lease: a}
	// Cancellation may run the callback before AfterFunc returns.
	// Only explicit Close reads detachExpiry, after attach returns.
	s.detachExpiry = context.AfterFunc(a.ctx, func() { _ = s.shutdown() })
	return s
}

func (s *session) close() error {
	if s == nil {
		return nil
	}
	s.detachExpiry()
	return s.shutdown()
}

func (s *session) shutdown() error {
	s.stop.Do(func() {
		// Never let a non-reading peer delay cancellation with a close
		// notification. Truncation always needs separate worker reconciliation.
		s.err = s.link.NetConn().Close()
		s.lease.release()
	})
	return s.err
}

// Accept takes ownership of a connection accepted by the private listener,
// including on refusal. The caller selects an existing provider grant.
// The network peer cannot choose or deliver a new control-plane command.
func (s Source) Accept(ctx context.Context, raw *net.TCPConn, grant migration.ExportGrant) (ExportSession, error) {
	var none ExportSession
	e := s.exporter
	if raw == nil {
		return none, ErrPeer
	}
	if e == nil {
		_ = raw.Close()
		return none, ErrPeer
	}
	scope, err := e.authority.Export(grant)
	local, ok := raw.LocalAddr().(*net.TCPAddr)
	if err != nil || !e.route.matches(scope) || !ok || local.AddrPort() != e.route.SourceAddress {
		_ = raw.Close()
		return none, ErrPeer
	}
	a, err := e.acquire(ctx)
	if err != nil {
		_ = raw.Close()
		return none, err
	}
	c := a.attach(tls.Server(raw, e.config), scope)
	proof, err := c.authenticate()
	if err != nil || !receiveConfirmation(c.link, proof.pull) {
		_ = c.close()
		return none, ErrHandshake
	}
	// A peer can stall after TLS. Check expiry before acknowledging.
	if _, err = e.authority.Export(grant); err != nil {
		_ = c.close()
		return none, ErrPeer
	}
	if !sendConfirmation(c.link, proof.offer) || !c.ready() {
		_ = c.close()
		return none, ErrHandshake
	}
	if _, err = e.authority.Export(grant); err != nil {
		_ = c.close()
		return none, ErrPeer
	}
	return ExportSession{outbound: c, outboundGrant: grant}, nil
}

// Pull connects only to the literal source address configured at startup.
// Authenticate the local import grant before acquiring a socket.
func (d Destination) Pull(ctx context.Context, grant migration.ImportGrant) (ImportSession, error) {
	var none ImportSession
	e := d.importer
	if e == nil {
		return none, ErrPeer
	}
	scope, err := e.authority.Import(grant)
	if err != nil || !e.route.matches(scope) {
		return none, ErrPeer
	}
	a, err := e.acquire(ctx)
	if err != nil {
		return none, err
	}
	dialer := net.Dialer{Deadline: a.by}
	raw, err := dialer.DialContext(a.ctx, "tcp", e.route.SourceAddress.String())
	if err != nil {
		a.release()
		return none, ErrHandshake
	}
	c := a.attach(tls.Client(raw, e.config), scope)
	proof, err := c.authenticate()
	if err != nil {
		_ = c.close()
		return none, ErrHandshake
	}
	if _, err = e.authority.Import(grant); err != nil {
		_ = c.close()
		return none, ErrPeer
	}
	if !sendConfirmation(c.link, proof.pull) || !receiveConfirmation(c.link, proof.offer) || !c.ready() {
		_ = c.close()
		return none, ErrHandshake
	}
	if _, err = e.authority.Import(grant); err != nil {
		_ = c.close()
		return none, ErrPeer
	}
	return ImportSession{inbound: c, inboundGrant: grant}, nil
}

type confirmations struct{ pull, offer []byte }

// Each side proves it has the same command on this TLS session.
// Direction-specific confirmations prevent reflection. No signature,
// tenant ID or volume path appears in these fixed-size messages.
func (s *session) authenticate() (confirmations, error) {
	if err := s.link.SetDeadline(s.lease.by); err != nil {
		return confirmations{}, ErrHandshake
	}
	if err := s.link.HandshakeContext(s.lease.ctx); err != nil {
		return confirmations{}, ErrHandshake
	}
	state := s.link.ConnectionState()
	if state.ServerName != s.lease.endpoint.route.serverName() {
		return confirmations{}, ErrPeer
	}
	digest, err := s.scope.Digest()
	if err != nil {
		return confirmations{}, ErrPeer
	}
	key, err := state.ExportKeyingMaterial("EXPORTER-Fred-Migration-v1", digest[:], sha256.Size)
	if err != nil {
		return confirmations{}, ErrHandshake
	}
	defer clear(key)
	return confirmations{pull: confirmation(key, "pull"), offer: confirmation(key, "offer")}, nil
}

func (s *session) ready() bool {
	end, ok := s.lease.ctx.Deadline()
	return ok && s.lease.ctx.Err() == nil && time.Now().Before(s.lease.by) && s.link.SetDeadline(end) == nil
}

func confirmation(key []byte, role string) []byte {
	proof := hmac.New(sha256.New, key)
	proof.Write([]byte(role))
	return proof.Sum(nil)
}

func sendConfirmation(conn *tls.Conn, proof []byte) bool {
	n, err := conn.Write(proof)
	return n == sha256.Size && err == nil
}

func receiveConfirmation(conn *tls.Conn, expected []byte) bool {
	var got [sha256.Size]byte
	_, err := io.ReadFull(conn, got[:])
	return err == nil && hmac.Equal(got[:], expected)
}
