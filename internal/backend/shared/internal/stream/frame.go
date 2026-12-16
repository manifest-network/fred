package stream

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"

	"golang.org/x/time/rate"

	"github.com/manifest-network/fred/internal/util"
)

// A record has a direction-specific tag and one big-endian uint64.
// Data records give their length. The final record gives the total
// payload in this direction and has no body. Process success is separate.
const (
	// The client and server each write one little-endian protocol
	// version before negotiating. Require 31 in its own first record.
	// --protocol alone allows a peer to negotiate an older version.
	rsyncVersion = "\x1f\x00\x00\x00"
	relayHeader  = 9
	relayChunk   = 32 << 10
	relayBurst   = relayHeader + relayChunk
)

type relayDirection byte

const (
	senderData   relayDirection = 0x11
	receiverData relayDirection = 0x21
)

func (d relayDirection) dataTag() byte { return byte(d) }
func (d relayDirection) endTag() byte  { return byte(d) + 1 }
func (d relayDirection) valid() bool   { return d == senderData || d == receiverData }

var errRelay = errors.New("incomplete migration relay")

// TrafficBudget is a shared token bucket for application bytes in both
// directions, including record headers. Copying it cannot mint a burst.
// TLS and network overhead are outside this limit.
type TrafficBudget struct{ relayMeter *rate.Limiter }

func NewTrafficBudget(bytesPerSecond uint64) (TrafficBudget, error) {
	// rate.Limit uses float64. Do not round an integer ceiling up.
	if bytesPerSecond == 0 || bytesPerSecond > 1<<53 {
		return TrafficBudget{}, errRelay
	}
	return TrafficBudget{relayMeter: rate.NewLimiter(rate.Limit(bytesPerSecond), relayBurst)}, nil
}

func (l Limits) hasTrafficBudget() bool {
	return l.PayloadBytes > uint64(len(rsyncVersion)) && l.PayloadBytes <= math.MaxInt64 && l.Traffic.relayMeter != nil
}

func (b TrafficBudget) chargeRelay(ctx context.Context, amount int) error {
	if b.relayMeter == nil || util.IsNilInterface(ctx) || amount < 1 || amount > relayBurst || ctx.Err() != nil ||
		b.relayMeter.WaitN(ctx, amount) != nil || ctx.Err() != nil {
		return errRelay
	}
	return nil
}

// These describe one pipe each. Neither can certify the other direction,
// a child exit, a verified tree or permission to retire a worker.
type sentEnd struct {
	sentDirection relayDirection
	sentPayload   uint64
}
type deliveredEnd struct {
	deliveredDirection relayDirection
	deliveredPayload   uint64
}

// Only the adapter owns both pipes and the session. It must arrange to
// interrupt blocked I/O on cancellation and tear down both sides on any
// error. No worker-controlled error or payload is returned to callers.
func (l Limits) sendFrames(ctx context.Context, d relayDirection, output io.Reader, wire io.Writer) (sentEnd, error) {
	var none sentEnd
	if util.IsNilInterface(ctx) || !d.valid() || !l.hasTrafficBudget() || util.IsNilInterface(output) || util.IsNilInterface(wire) {
		return none, errRelay
	}
	packet := make([]byte, relayBurst)
	defer clear(packet)
	// Read this word to completion across short pipe reads. No part of
	// an unqualified version may reach the peer, even on a later error.
	version := packet[relayHeader : relayHeader+len(rsyncVersion)]
	if ctx.Err() != nil || !readRelayBytes(ctx, output, version) || string(version) != rsyncVersion {
		return none, errRelay
	}
	sent := uint64(len(version))
	packet[0] = d.dataTag()
	binary.BigEndian.PutUint64(packet[1:relayHeader], sent)
	if err := l.Traffic.sendRecord(ctx, wire, packet[:relayHeader+len(version)]); err != nil {
		return none, err
	}
	for {
		if ctx.Err() != nil {
			return none, errRelay
		}
		// Read at most one excess byte to distinguish exact fit from
		// truncation. A short read alone is not EOF.
		want := int(min(uint64(relayChunk), l.PayloadBytes-sent+1))
		n, err := output.Read(packet[relayHeader : relayHeader+want])
		if n < 0 || n > want || uint64(n) > l.PayloadBytes-sent || (err != nil && err != io.EOF) || (err == nil && n == 0) {
			return none, errRelay
		}
		if n > 0 {
			binary.BigEndian.PutUint64(packet[1:relayHeader], uint64(n))
			if err := l.Traffic.sendRecord(ctx, wire, packet[:relayHeader+n]); err != nil {
				return none, err
			}
			sent += uint64(n)
		}
		if err == io.EOF {
			break
		}
	}
	if sent == uint64(len(rsyncVersion)) {
		return none, errRelay
	}
	packet[0] = d.endTag()
	binary.BigEndian.PutUint64(packet[1:relayHeader], sent)
	if err := l.Traffic.sendRecord(ctx, wire, packet[:relayHeader]); err != nil {
		return none, err
	}
	return sentEnd{sentDirection: d, sentPayload: sent}, nil
}

func (b TrafficBudget) sendRecord(ctx context.Context, wire io.Writer, packet []byte) error {
	if err := b.chargeRelay(ctx, len(packet)); err != nil {
		return err
	}
	n, err := wire.Write(packet)
	if err != nil || n != len(packet) || ctx.Err() != nil {
		return errRelay
	}
	return nil
}

// The peer cannot select an allocation size. Reject an unpayable body
// before reading it. A delivered end requires a successful close of the
// worker input after every write succeeded in full.
func (l Limits) receiveFrames(ctx context.Context, d relayDirection, wire io.Reader, input io.WriteCloser) (deliveredEnd, error) {
	var none deliveredEnd
	if util.IsNilInterface(ctx) || !d.valid() || !l.hasTrafficBudget() || util.IsNilInterface(input) || util.IsNilInterface(wire) {
		return none, errRelay
	}
	body := make([]byte, relayChunk)
	defer clear(body)
	var header [relayHeader]byte
	var written uint64
	for {
		if err := l.Traffic.chargeRelay(ctx, relayHeader); err != nil {
			return none, err
		}
		if !readRelayBytes(ctx, wire, header[:]) {
			return none, errRelay
		}
		value := binary.BigEndian.Uint64(header[1:])
		if header[0] == d.endTag() {
			if written <= uint64(len(rsyncVersion)) || value != written || input.Close() != nil || ctx.Err() != nil {
				return none, errRelay
			}
			return deliveredEnd{deliveredDirection: d, deliveredPayload: written}, nil
		}
		if header[0] != d.dataTag() || value == 0 || value > relayChunk || value > l.PayloadBytes-written {
			return none, errRelay
		}
		if written == 0 && value != uint64(len(rsyncVersion)) {
			return none, errRelay
		}
		if err := l.Traffic.chargeRelay(ctx, int(value)); err != nil {
			return none, err
		}
		data := body[:value]
		if !readRelayBytes(ctx, wire, data) || (written == 0 && string(data) != rsyncVersion) {
			return none, errRelay
		}
		if n, err := input.Write(data); err != nil || n != len(data) || ctx.Err() != nil {
			return none, errRelay
		}
		written += value
	}
}

// Unlike io.ReadFull, preserve an explicit transport failure arriving
// with the last requested byte. Refuse a reader that makes no progress.
func readRelayBytes(ctx context.Context, wire io.Reader, dst []byte) bool {
	for len(dst) > 0 {
		n, err := wire.Read(dst)
		if n <= 0 || n > len(dst) || ctx.Err() != nil || (err != nil && (err != io.EOF || n != len(dst))) {
			return false
		}
		dst = dst[n:]
	}
	return true
}
