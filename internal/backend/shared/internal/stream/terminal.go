package stream

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"os"
	"os/exec"
	"time"

	"github.com/manifest-network/fred/internal/util"
)

// One terminal record after the two protocol streams. The independent
// 2 MiB envelope fits the maximum sparse description. The worker owns
// its syntax and must still verify the received tree and storage.
const (
	noticeTag     = 0x13
	noticeHeader  = 1 + 8 + 8 + 4
	maxNoticeBody = 2 << 20
)

// A single supervisor must join the process and both pumps on this
// connection. Neither output EOF nor a successful wait alone can do so.
// No public constructor or caller-supplied success flag.
type relayExit struct {
	exitChannel   *session
	exitSent      sentEnd
	exitDelivered deliveredEnd
	exitStatus    *os.ProcessState
}

// Channel evidence only. Never interpret these bytes as a local walk,
// project observation, drain, or permission to adopt a stage.
type terminalNotice struct {
	noticeChannel *session
	noticeBody    []byte
}

func (r relayExit) completed(s *session, cmd *exec.Cmd, out, in relayDirection) bool {
	if !s.runLive() || s != r.exitChannel || cmd == nil || cmd.Process == nil || r.exitStatus == nil ||
		cmd.ProcessState != r.exitStatus || cmd.Process.Pid != r.exitStatus.Pid() || r.exitStatus.Pid() <= 0 ||
		!r.exitStatus.Exited() || !r.exitStatus.Success() ||
		r.exitSent.sentDirection != out || r.exitDelivered.deliveredDirection != in || out == in {
		return false
	}
	l := s.lease.endpoint.limits
	return l.hasTrafficBudget() && r.exitSent.sentPayload > uint64(len(rsyncVersion)) && r.exitSent.sentPayload <= l.PayloadBytes &&
		r.exitDelivered.deliveredPayload > uint64(len(rsyncVersion)) && r.exitDelivered.deliveredPayload <= l.PayloadBytes
}

// The exporter binds this exact channel and command. The MAC also binds
// both independently observed lengths, sender first, and all tree bytes.
func (s *session) noticeMAC(header [noticeHeader]byte, body []byte) ([]byte, error) {
	digest, err := s.scope.Digest()
	if err != nil {
		return nil, errRelay
	}
	state := s.link.ConnectionState()
	key, err := state.ExportKeyingMaterial("EXPORTER-Fred-Migration-Terminal-v1", digest[:], sha256.Size)
	if err != nil {
		return nil, errRelay
	}
	defer clear(key)
	m := hmac.New(sha256.New, key)
	_, _ = m.Write(header[:])
	_, _ = m.Write(body)
	return m.Sum(nil), nil
}

// A deadline can elapse before the caller's timer runs.
func noticeCallerLive(ctx context.Context) bool {
	if util.IsNilInterface(ctx) || ctx.Err() != nil {
		return false
	}
	by, ok := ctx.Deadline()
	return !ok || time.Now().Before(by)
}

// A copied link shares its spend bit. Either deadline or cancellation
// must interrupt both TLS I/O and a blocked traffic reservation. Once
// spent, a failed exchange destroys the channel.
func (s *session) withNotice(ctx context.Context, exchange func(context.Context) error) error {
	if !noticeCallerLive(ctx) || !s.runLive() || !s.terminalSpent.CompareAndSwap(false, true) {
		return errRelay
	}
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	detach := context.AfterFunc(s.lease.ctx, cancel)
	defer detach()
	// Registration and the exchange can outlast the original caller.
	// Its cancellation need not have reached work yet.
	if !noticeCallerLive(ctx) || work.Err() != nil || !s.runLive() {
		_ = s.close()
		return errRelay
	}
	interrupt := context.AfterFunc(work, func() { _ = s.close() })
	err := exchange(work)
	if !interrupt() || err != nil || !noticeCallerLive(ctx) || work.Err() != nil || !s.runLive() {
		_ = s.close()
		return errRelay
	}
	return nil
}

// Require the end of the peer's application stream after its explicit
// final record. Bare EOF is never a substitute for a record or MAC.
func (s *session) noSuffix() bool {
	var probe [1]byte
	n, err := s.link.Read(probe[:])
	return n == 0 && err == io.EOF
}

func (p senderRun) sendNotice(ctx context.Context, r relayExit, raw []byte) error {
	s := p.senderSession
	if len(raw) == 0 || len(raw) > maxNoticeBody || !r.completed(s, p.senderCommand, senderData, receiverData) {
		return errRelay
	}
	return s.withNotice(ctx, func(work context.Context) error {
		if !s.noSuffix() {
			return errRelay
		}
		var header [noticeHeader]byte
		header[0] = noticeTag
		binary.BigEndian.PutUint64(header[1:9], r.exitSent.sentPayload)
		binary.BigEndian.PutUint64(header[9:17], r.exitDelivered.deliveredPayload)
		binary.BigEndian.PutUint32(header[17:], uint32(len(raw)))
		mac, err := s.noticeMAC(header, raw)
		if err != nil {
			return errRelay
		}
		defer clear(mac)
		meter := s.lease.endpoint.limits.Traffic
		for _, data := range [][]byte{header[:], raw, mac} {
			for len(data) > 0 {
				n := min(len(data), relayChunk)
				if meter.chargeRelay(work, n) != nil {
					return errRelay
				}
				// Recheck the original session after every potentially long
				// wait, including before releasing the authenticator.
				if !s.runLive() || work.Err() != nil {
					return errRelay
				}
				if wrote, err := s.link.Write(data[:n]); err != nil || wrote != n {
					return errRelay
				}
				data = data[n:]
			}
		}
		return s.link.CloseWrite()
	})
}

func (p receiverRun) receiveNotice(ctx context.Context, r relayExit) (terminalNotice, error) {
	var none terminalNotice
	s := p.receiverSession
	if !r.completed(s, p.receiverCommand, receiverData, senderData) {
		return none, errRelay
	}
	var body []byte
	err := s.withNotice(ctx, func(work context.Context) error {
		// No more receiver records. This also lets A detect a suffix after
		// the reverse end without waiting for the whole TLS session to close.
		if s.link.CloseWrite() != nil {
			return errRelay
		}
		meter := s.lease.endpoint.limits.Traffic
		read := func(data []byte) bool {
			for len(data) > 0 {
				n := min(len(data), relayChunk)
				if meter.chargeRelay(work, n) != nil || !readRelayBytes(work, s.link, data[:n]) {
					return false
				}
				data = data[n:]
			}
			return true
		}
		var header [noticeHeader]byte
		if !read(header[:]) || header[0] != noticeTag ||
			binary.BigEndian.Uint64(header[1:9]) != r.exitDelivered.deliveredPayload ||
			binary.BigEndian.Uint64(header[9:17]) != r.exitSent.sentPayload {
			return errRelay
		}
		size := binary.BigEndian.Uint32(header[17:])
		if size == 0 || size > maxNoticeBody {
			return errRelay
		}
		body = make([]byte, size)
		var mac [sha256.Size]byte
		if !read(body) || !read(mac[:]) {
			return errRelay
		}
		expected, err := s.noticeMAC(header, body)
		if err != nil {
			return errRelay
		}
		defer clear(expected)
		if !hmac.Equal(expected, mac[:]) || !s.noSuffix() {
			return errRelay
		}
		return nil
	})
	if err != nil {
		clear(body)
		return none, errRelay
	}
	if !s.runLive() || ctx.Err() != nil {
		clear(body)
		_ = s.close()
		return none, errRelay
	}
	return terminalNotice{noticeChannel: s, noticeBody: body}, nil
}
