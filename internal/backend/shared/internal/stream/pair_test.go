package stream

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPairRejectsForeignIssuerAndMissingChannels(t *testing.T) {
	f := newPair(t)
	ctx := t.Context()
	a, b := f.connect(t, ctx)
	for _, session := range []ExportSession{a, {}} {
		v, err := PairExport(ctx, session, f.b)
		require.ErrorIs(t, err, ErrPeer)
		require.Zero(t, v)
	}
	for _, session := range []ImportSession{b, {}} {
		v, err := PairImport(ctx, session, f.a)
		require.ErrorIs(t, err, ErrPeer)
		require.Zero(t, v)
	}
	require.False(t, a.outbound.pairing.Load())
	require.False(t, b.inbound.pairing.Load())
	require.False(t, SenderLink{}.Matches(ExportSession{}))
	require.False(t, ReceiverLink{}.Matches(ImportSession{}))
}

func pairProof(t *testing.T, s *session, label, role string) []byte {
	t.Helper()
	state := s.link.ConnectionState()
	digest, err := s.scope.Digest()
	require.NoError(t, err)
	key, err := state.ExportKeyingMaterial(label, digest[:], sha256.Size)
	require.NoError(t, err)
	defer clear(key)
	return confirmation(key, role)
}

func TestPairRejectsReplayAndReflection(t *testing.T) {
	const ready = "EXPORTER-Fred-Migration-Ready-v1"
	const initial = "EXPORTER-Fred-Migration-v1"
	for _, kind := range []string{"replay", "reflected", "handshake"} {
		t.Run(kind, func(t *testing.T) {
			f := newPair(t)
			ctx := t.Context()
			oldA, oldB := f.connect(t, ctx)
			request := pairProof(t, oldB.inbound, ready, "ready-import")
			reply := pairProof(t, oldA.outbound, ready, "ready-export")
			require.NoError(t, oldA.Close())
			require.NoError(t, oldB.Close())
			a, b := f.connect(t, ctx)
			switch kind {
			case "reflected":
				request = pairProof(t, b.inbound, ready, "ready-export")
			case "handshake":
				request = pairProof(t, b.inbound, initial, "pull")
			}
			require.True(t, sendConfirmation(b.inbound.link, request))
			x, err := PairExport(ctx, a, f.a)
			require.ErrorIs(t, err, ErrPair)
			require.Zero(t, x)
			require.Empty(t, f.offer.exporter.slots)
			require.NoError(t, b.Close())
			a, b = f.connect(t, ctx)
			expected := pairProof(t, a.outbound, ready, "ready-import")
			switch kind {
			case "reflected":
				reply = expected
			case "handshake":
				reply = pairProof(t, a.outbound, initial, "offer")
			}
			done := make(chan bool, 1)
			go func() {
				done <- receiveConfirmation(a.outbound.link, expected) && sendConfirmation(a.outbound.link, reply)
			}()
			y, err := PairImport(ctx, b, f.b)
			require.True(t, <-done)
			require.ErrorIs(t, err, ErrPair)
			require.Zero(t, y)
			require.Empty(t, f.pull.importer.slots)
		})
	}
}

func TestPairCancelInterruptsBothWaits(t *testing.T) {
	f := newPair(t)
	a, _ := f.connect(t, t.Context())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := PairExport(ctx, a, f.a); done <- err }()
	require.Eventually(t, a.outbound.pairing.Load, time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrPair)
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt the source wait")
	}
	require.Empty(t, f.offer.exporter.slots)

	f = newPair(t)
	a, b := f.connect(t, t.Context())
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	go func() { _, err := PairImport(ctx, b, f.b); done <- err }()
	require.True(t, receiveConfirmation(a.outbound.link, pairProof(t, a.outbound, "EXPORTER-Fred-Migration-Ready-v1", "ready-import")))
	stop()
	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrPair)
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt the destination wait")
	}
	require.Empty(t, f.pull.importer.slots)
}
