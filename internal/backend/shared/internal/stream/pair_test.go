package stream

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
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

// net.Pipe lets synctest advance through a blocked TLS read without
// sleeping on a real socket. Use the same identities, grants, admission,
// TLS handshake and exporter keys as the TCP tests.
func (f *fixture) pairPipe(t *testing.T, expiry string) (ExportSession, ImportSession) {
	t.Helper()
	exp, imp := f.grants(t, f.transfer)
	if expiry != "" {
		// Only the side under test expires after one second.
		stamp := time.Now().Add(-5*time.Minute + time.Second)
		if expiry == "export" {
			req, body := signed(t, f.transfer, f.route.Source, migration.ExportPath)
			req.Header.Set(hmacauth.SignatureHeader, hmacauth.SignWithTime(signingKey, req.Method, req.URL.RequestURI(), body, stamp))
			var err error
			exp, err = f.signerA.VerifyExport(req, body)
			require.NoError(t, err)
		} else {
			req, body := signed(t, f.transfer, f.route.Destination, migration.ImportPath)
			req.Header.Set(hmacauth.SignatureHeader, hmacauth.SignWithTime(signingKey, req.Method, req.URL.RequestURI(), body, stamp))
			var err error
			imp, err = f.signerB.VerifyImport(req, body)
			require.NoError(t, err)
		}
	}
	left, right := net.Pipe()
	from, err := f.offer.exporter.acquire(t.Context())
	require.NoError(t, err)
	to, err := f.pull.importer.acquire(t.Context())
	require.NoError(t, err)
	a := from.attach(tls.Server(left, f.offer.exporter.config), f.transfer)
	b := to.attach(tls.Client(right, f.pull.importer.config), f.transfer)
	t.Cleanup(func() { _ = a.close(); _ = b.close() })
	done := make(chan bool, 1)
	go func() {
		proof, err := a.authenticate()
		done <- err == nil && receiveConfirmation(a.link, proof.pull) && sendConfirmation(a.link, proof.offer) && a.ready()
	}()
	proof, err := b.authenticate()
	require.NoError(t, err)
	require.True(t, sendConfirmation(b.link, proof.pull))
	require.True(t, receiveConfirmation(b.link, proof.offer))
	require.True(t, b.ready())
	require.True(t, <-done)
	return ExportSession{outbound: a, outboundGrant: exp}, ImportSession{inbound: b, inboundGrant: imp}
}

func TestPairWaitExpires(t *testing.T) {
	for _, role := range []string{"export", "import"} {
		for _, why := range []string{"handshake", "grant"} {
			t.Run(role+"/"+why, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := newPair(t)
					var expiry string
					if why == "grant" {
						expiry = role
					}
					a, b := f.pairPipe(t, expiry)
					const label = "EXPORTER-Fred-Migration-Ready-v1"
					request := pairProof(t, b.inbound, label, "ready-import")
					reply := pairProof(t, a.outbound, label, "ready-export")
					type response struct {
						valid bool
						err   error
					}
					result := make(chan response, 1)
					start := time.Now()
					waiter := a.outbound
					if role == "export" {
						go func() { link, err := PairExport(t.Context(), a, f.a); result <- response{link.Matches(a), err} }()
					} else {
						waiter = b.inbound
						go func() { link, err := PairImport(t.Context(), b, f.b); result <- response{link.Matches(b), err} }()
						require.True(t, receiveConfirmation(a.outbound.link, request))
					}
					synctest.Wait()
					require.True(t, waiter.pairing.Load())
					time.Sleep(2 * time.Second)
					require.NoError(t, waiter.lease.ctx.Err())
					select {
					case <-result:
						t.Fatal("exchange ended before the peer replied or the budget elapsed")
					default:
					}
					if why == "grant" {
						if role == "export" {
							require.True(t, sendConfirmation(b.inbound.link, request))
						} else {
							require.True(t, sendConfirmation(a.outbound.link, reply))
						}
						got := <-result
						require.False(t, got.valid)
						err := got.err
						require.True(t, errors.Is(err, ErrPair) || errors.Is(err, ErrPeer))
						require.Equal(t, 2*time.Second, time.Since(start))
					} else {
						got := <-result
						require.False(t, got.valid)
						require.ErrorIs(t, got.err, ErrPair)
						require.Equal(t, f.limits.Handshake, time.Since(start))
					}
					require.Empty(t, waiter.lease.endpoint.slots)
				})
			})
		}
	}
}

func TestPairRestoresSessionDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newPair(t)
		a, b := f.pairPipe(t, "")
		result := make(chan error, 1)
		go func() { _, err := PairExport(t.Context(), a, f.a); result <- err }()
		_, err := PairImport(t.Context(), b, f.b)
		require.NoError(t, err)
		require.NoError(t, <-result)
		time.Sleep(f.limits.Handshake + time.Second)
		for _, side := range [][2]*session{{a.outbound, b.inbound}, {b.inbound, a.outbound}} {
			data := make([]byte, sha256.Size)
			done := make(chan bool, 1)
			go func() { done <- sendConfirmation(side[0].link, data) }()
			require.True(t, receiveConfirmation(side[1].link, data))
			require.True(t, <-done)
		}
	})
}
