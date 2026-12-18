package stream

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

type relaySink struct {
	bytes.Buffer
	closes   int
	closeErr error
}

func (w *relaySink) Close() error { w.closes++; return w.closeErr }

func frameLimits(t *testing.T, maximum uint64) Limits {
	t.Helper()
	b, err := NewTrafficBudget(1 << 30)
	require.NoError(t, err)
	return Limits{PayloadBytes: maximum, Traffic: b}
}

func TestRelayRejectsMissingLimits(t *testing.T) {
	f := newPair(t)
	for _, n := range []uint64{0, 1<<53 + 1, math.MaxUint64} {
		meter, err := NewTrafficBudget(n)
		require.ErrorIs(t, err, errRelay)
		require.Zero(t, meter)
	}
	for _, change := range []func(*Limits){
		func(l *Limits) { l.Traffic = TrafficBudget{} },
		func(l *Limits) { l.PayloadBytes = 0 },
		func(l *Limits) { l.PayloadBytes = 4 },
		func(l *Limits) { l.PayloadBytes = math.MaxUint64 },
	} {
		l := f.limits
		change(&l)
		_, err := NewDestination(f.b, f.route, f.client, l)
		require.Error(t, err)
		wire := new(bytes.Buffer)
		end, err := l.sendFrames(t.Context(), senderData, bytes.NewReader([]byte("x")), wire)
		require.ErrorIs(t, err, errRelay)
		require.Zero(t, end)
		require.Zero(t, wire.Len())
		sink := new(relaySink)
		got, err := l.receiveFrames(t.Context(), senderData, bytes.NewReader([]byte("x")), sink)
		require.ErrorIs(t, err, errRelay)
		require.Zero(t, got)
		require.Zero(t, sink.closes)
		require.Zero(t, sink.Len())
	}
}

func TestRelaySharedTrafficMeter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Consume the one initial burst. Copies and competing streams share
		// the rate even when they originate on different goroutines.
		b, err := NewTrafficBudget(100)
		require.NoError(t, err)
		ctx := t.Context()
		require.ErrorIs(t, b.chargeRelay(ctx, relayBurst+1), errRelay)
		require.NoError(t, b.chargeRelay(ctx, relayBurst))
		copied := b
		start := time.Now()
		var wg sync.WaitGroup
		results := make(chan error, 2)
		wg.Go(func() { results <- b.chargeRelay(ctx, 100) })
		wg.Go(func() { results <- copied.chargeRelay(ctx, 100) })
		wg.Wait()
		require.NoError(t, <-results)
		require.NoError(t, <-results)
		require.Equal(t, 2*time.Second, time.Since(start))

		short, cancel := context.WithTimeout(ctx, time.Millisecond)
		defer cancel()
		require.ErrorIs(t, b.chargeRelay(short, 100), errRelay)
		stop, now := context.WithCancel(ctx)
		wg.Go(func() { results <- b.chargeRelay(stop, 100) })
		synctest.Wait()
		now()
		require.ErrorIs(t, <-results, errRelay)
		wg.Wait()
		require.Equal(t, 2*time.Second, time.Since(start))
	})
}

func relayHeaderBytes(tag byte, n uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{tag}, n)
}

func TestRelayFramingAndExactBudget(t *testing.T) {
	for _, d := range []relayDirection{senderData, receiverData} {
		for _, n := range []int{1, relayChunk - 1, relayChunk, relayChunk + 1, 2*relayChunk + 5} {
			data := append([]byte(rsyncVersion), bytes.Repeat([]byte{0xff}, n)...)
			l := frameLimits(t, uint64(len(data)))
			var wire bytes.Buffer
			sent, err := l.sendFrames(t.Context(), d, iotest.DataErrReader(bytes.NewReader(data)), &wire)
			require.NoError(t, err)
			require.Equal(t, sentEnd{d, uint64(len(data))}, sent)
			extra := []byte("next record")
			wire.Write(extra)
			sink := new(relaySink)
			got, err := l.receiveFrames(t.Context(), d, iotest.OneByteReader(&wire), sink)
			require.NoError(t, err)
			require.Equal(t, deliveredEnd{d, uint64(len(data))}, got)
			require.Equal(t, data, sink.Bytes())
			require.Equal(t, 1, sink.closes)
			require.Equal(t, extra, wire.Bytes(), "leave the terminal notice to its separate decoder")
		}
	}
	l := frameLimits(t, 7)
	var wire bytes.Buffer
	_, err := l.sendFrames(t.Context(), senderData, bytes.NewReader([]byte(rsyncVersion+"abc")), &wire)
	require.NoError(t, err)
	exact := append(relayHeaderBytes(0x11, 4), 31, 0, 0, 0)
	exact = append(exact, relayHeaderBytes(0x11, 3)...)
	exact = append(exact, "abc"...)
	exact = append(exact, relayHeaderBytes(0x12, 7)...)
	require.Equal(t, exact, wire.Bytes())
	_, err = l.sendFrames(t.Context(), senderData, bytes.NewReader([]byte(rsyncVersion+"abcd")), new(bytes.Buffer))
	require.ErrorIs(t, err, errRelay)
}

func TestRelayRejectsTruncationAndUnpayableLengths(t *testing.T) {
	l := frameLimits(t, 7)
	version := append(relayHeaderBytes(0x21, 4), 31, 0, 0, 0)
	a := append(relayHeaderBytes(0x21, 2), 'a', 'b')
	b := append(relayHeaderBytes(0x21, 1), 'c')
	msg := bytes.Join([][]byte{version, a, b, relayHeaderBytes(0x22, 7)}, nil)
	refuse := func(d relayDirection, raw []byte) *relaySink {
		t.Helper()
		sink := new(relaySink)
		end, err := l.receiveFrames(t.Context(), d, bytes.NewReader(raw), sink)
		require.ErrorIs(t, err, errRelay)
		require.Zero(t, end)
		require.Zero(t, sink.closes)
		return sink
	}
	for i := 0; i < len(msg); i++ {
		refuse(receiverData, msg[:i])
	}
	for _, d := range []relayDirection{senderData, 0, 0x22, 0xff} {
		require.Zero(t, refuse(d, msg).Len())
	}
	for _, bad := range [][]byte{
		relayHeaderBytes(0x22, 0), relayHeaderBytes(0, 2), relayHeaderBytes(0x21, 0),
		relayHeaderBytes(0x21, 4), // valid version length with a missing body
		relayHeaderBytes(0x21, l.PayloadBytes+1), relayHeaderBytes(0x21, relayChunk+1), relayHeaderBytes(0x21, math.MaxUint64),
	} {
		require.Zero(t, refuse(receiverData, bad).Len())
	}
	for _, tag := range []byte{0x22, 0x12, 0x21} {
		bad := bytes.Join([][]byte{version, a, b, relayHeaderBytes(tag, 6)}, nil)
		require.Equal(t, rsyncVersion+"abc", refuse(receiverData, bad).String())
	}
	// Refuse the excess before consuming any of its body.
	excess := bytes.NewBuffer(bytes.Join([][]byte{version, a, a}, nil))
	sink := new(relaySink)
	_, err := l.receiveFrames(t.Context(), receiverData, excess, sink)
	require.ErrorIs(t, err, errRelay)
	require.Equal(t, "ab", excess.String())
	require.Equal(t, rsyncVersion+"ab", sink.String())
	require.Zero(t, sink.closes)
}

type relayBadWrite struct {
	err   error
	short bool
}

func (w relayBadWrite) Write(b []byte) (int, error) {
	if w.short {
		return len(b) - 1, w.err
	}
	return len(b), w.err
}
func (w relayBadWrite) Close() error { return nil }

type relayReadFunc func([]byte) (int, error)

func (f relayReadFunc) Read(p []byte) (int, error) { return f(p) }

func TestRelayFailedIOCannotIssueEnd(t *testing.T) {
	ctx := t.Context()
	l := frameLimits(t, 6)
	failure := errors.New("private diagnostic")
	var wire bytes.Buffer
	_, err := l.sendFrames(ctx, senderData, bytes.NewBufferString(rsyncVersion+"ab"), &wire)
	require.NoError(t, err)
	raw := wire.Bytes()
	for _, bad := range []relayBadWrite{{short: true}, {err: failure}, {short: true, err: failure}} {
		sent, err := l.sendFrames(ctx, senderData, bytes.NewBufferString(rsyncVersion+"ab"), bad)
		require.ErrorIs(t, err, errRelay)
		require.NotErrorIs(t, err, failure)
		require.Zero(t, sent)
		got, err := l.receiveFrames(ctx, senderData, bytes.NewReader(raw), bad)
		require.ErrorIs(t, err, errRelay)
		require.Zero(t, got)
	}
	var typedNil *bytes.Reader
	for _, r := range []io.Reader{nil, typedNil, bytes.NewReader(nil), iotest.ErrReader(failure),
		relayReadFunc(func([]byte) (int, error) { return 0, nil }),
		relayReadFunc(func(p []byte) (int, error) { return len(p) + 1, nil }),
		relayReadFunc(func([]byte) (int, error) { return -1, nil }),
		relayReadFunc(func(p []byte) (int, error) { return copy(p, raw), failure }),
		io.MultiReader(bytes.NewReader(raw[:len(raw)-relayHeader]), relayReadFunc(func(p []byte) (int, error) {
			return copy(p, raw[len(raw)-relayHeader:]), failure
		})),
	} {
		sink := new(relaySink)
		end, err := l.receiveFrames(ctx, senderData, r, sink)
		require.ErrorIs(t, err, errRelay)
		require.Zero(t, end)
		require.Zero(t, sink.closes)
	}
	version := append(relayHeaderBytes(0x11, 4), rsyncVersion...)
	data := bytes.Join([][]byte{version, relayHeaderBytes(0x11, 2), []byte("ab")}, nil)
	for _, tc := range []struct {
		input io.Reader
		want  []byte
	}{
		{typedNil, nil},
		{bytes.NewReader(nil), nil},
		{iotest.ErrReader(failure), nil},
		{relayReadFunc(func([]byte) (int, error) { return 0, nil }), nil},
		{relayReadFunc(func(p []byte) (int, error) { return copy(p, rsyncVersion), failure }), nil},
		{io.MultiReader(bytes.NewBufferString(rsyncVersion), relayReadFunc(func(p []byte) (int, error) {
			return copy(p, "ab"), failure
		})), version},
		{io.MultiReader(bytes.NewBufferString(rsyncVersion+"ab"), iotest.ErrReader(failure)), data},
		{io.MultiReader(bytes.NewBufferString(rsyncVersion+"ab"), bytes.NewBufferString("c")), data},
	} {
		var out bytes.Buffer
		sent, err := l.sendFrames(ctx, senderData, tc.input, &out)
		require.ErrorIs(t, err, errRelay)
		require.Zero(t, sent)
		require.Equal(t, tc.want, out.Bytes(), "only complete reads and no terminal record on failure")
	}
	sink := &relaySink{closeErr: failure}
	got, err := l.receiveFrames(ctx, senderData, bytes.NewReader(raw), sink)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, got)
	require.Equal(t, 1, sink.closes)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	sent, err := l.sendFrames(canceled, senderData, bytes.NewBufferString(rsyncVersion+"ab"), io.Discard)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, sent)
	untouched := bytes.NewReader(raw)
	_, err = l.receiveFrames(canceled, senderData, untouched, sink)
	require.ErrorIs(t, err, errRelay)
	require.Equal(t, len(raw), untouched.Len())
}

func TestRelayChargesBothDirectionsAndHeaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		b, err := NewTrafficBudget(1000)
		require.NoError(t, err)
		l := Limits{PayloadBytes: 6, Traffic: b}
		require.NoError(t, b.chargeRelay(ctx, relayBurst))
		start := time.Now()
		for _, d := range []relayDirection{senderData, receiverData} {
			wire := new(bytes.Buffer)
			_, err = l.sendFrames(ctx, d, bytes.NewBufferString(rsyncVersion+"ab"), wire)
			require.NoError(t, err)
			_, err = l.receiveFrames(ctx, d, wire, new(relaySink))
			require.NoError(t, err)
		}
		require.Equal(t, 4*(6+3*relayHeader)*time.Millisecond, time.Since(start))
	})
}

func TestRelayFrameLimitIndependentOfTransferCap(t *testing.T) {
	l := frameLimits(t, math.MaxInt64)
	wire := bytes.NewBuffer(relayHeaderBytes(0x11, 4))
	wire.WriteString(rsyncVersion)
	wire.Write(relayHeaderBytes(0x11, relayChunk+1))
	wire.WriteByte('x')
	sink := new(relaySink)
	end, err := l.receiveFrames(t.Context(), senderData, wire, sink)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, end)
	require.Equal(t, "x", wire.String())
	require.Equal(t, rsyncVersion, sink.String())
	require.Zero(t, sink.closes)
}

func TestRelayProtocolWordBeforeAnyForwarding(t *testing.T) {
	const version = "\x1f\x00\x00\x00"
	l := frameLimits(t, 32)
	for _, d := range []relayDirection{senderData, receiverData} {
		var wire bytes.Buffer
		want := version + "x"
		// Both local pipe reads and wire reads may split the word.
		sent, err := l.sendFrames(t.Context(), d, iotest.OneByteReader(bytes.NewBufferString(want)), &wire)
		require.NoError(t, err)
		require.Equal(t, sentEnd{d, 5}, sent)
		require.Equal(t, append(relayHeaderBytes(d.dataTag(), 4), version...), wire.Bytes()[:relayHeader+4])
		sink := new(relaySink)
		got, err := l.receiveFrames(t.Context(), d, iotest.OneByteReader(&wire), sink)
		require.NoError(t, err)
		require.Equal(t, deliveredEnd{d, 5}, got)
		require.Equal(t, want, sink.String())

		for _, word := range []string{"", version[:1], version[:2], version[:3], "\x1e\x00\x00\x00",
			"\x20\x00\x00\x00", "\x00\x00\x00\x1f", "\x1f\x00\x00\x01", "\xff\xff\xff\xff"} {
			var out bytes.Buffer
			input := word
			if len(word) == 4 {
				input += "x"
			}
			invalid, err := l.sendFrames(t.Context(), d, iotest.OneByteReader(bytes.NewBufferString(input)), &out)
			require.ErrorIs(t, err, errRelay)
			require.Zero(t, invalid)
			require.Zero(t, out.Len())
		}
		for _, first := range []string{"", version[:1], version[:2], version[:3], version + "x",
			"\x1e\x00\x00\x00", "\x20\x00\x00\x00", "\x00\x00\x00\x1f", "\x1f\x00\x00\x01", "\xff\xff\xff\xff"} {
			// A noncanonical split across records must fail even when
			// the concatenated payload starts with the correct version.
			suffix := "x"
			if len(first) < 4 {
				suffix = version[len(first):] + suffix
			}
			data := append(relayHeaderBytes(d.dataTag(), uint64(len(first))), first...)
			data = append(data, relayHeaderBytes(d.dataTag(), uint64(len(suffix)))...)
			data = append(data, suffix...)
			data = append(data, relayHeaderBytes(d.endTag(), uint64(len(first)+len(suffix)))...)
			blocked := new(relaySink)
			end, err := l.receiveFrames(t.Context(), d, bytes.NewReader(data), blocked)
			require.ErrorIs(t, err, errRelay)
			require.Zero(t, end)
			require.Zero(t, blocked.Len())
			require.Zero(t, blocked.closes)
		}
	}
}

func TestRelayProtocolWordAloneCannotFinish(t *testing.T) {
	l := frameLimits(t, 32)
	var wire bytes.Buffer
	sent, err := l.sendFrames(t.Context(), senderData, bytes.NewBufferString(rsyncVersion), &wire)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, sent)
	require.Equal(t, relayHeader+4, wire.Len())
	wire.Write(relayHeaderBytes(senderData.endTag(), 4))
	sink := new(relaySink)
	got, err := l.receiveFrames(t.Context(), senderData, &wire, sink)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, got)
	require.Zero(t, sink.closes)
}
