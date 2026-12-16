package stream

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
)

type issuerFixture struct {
	root  *x509.Certificate
	key   ed25519.PrivateKey
	roots []byte
}

func newIssuer(t *testing.T) issuerFixture {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	root := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: uuid.NewString()},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(2 * time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, root, root, pub, key)
	require.NoError(t, err)
	root, err = x509.ParseCertificate(der)
	require.NoError(t, err)
	return issuerFixture{root: root, key: key, roots: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

func (ca issuerFixture) issue(t *testing.T, name string, usage x509.ExtKeyUsage, changes ...func(*x509.Certificate)) Credentials {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 126))
	require.NoError(t, err)
	leaf := &x509.Certificate{
		SerialNumber: n, Subject: pkix.Name{CommonName: name}, DNSNames: []string{name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage},
	}
	for _, change := range changes {
		change(leaf)
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca.root, pub, ca.key)
	require.NoError(t, err)
	pk, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	return Credentials{
		RootsPEM:       bytes.Clone(ca.roots),
		CertificatePEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		PrivateKeyPEM:  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pk}),
	}
}

const signingKey = "migration-stream-test-signing-key"

type fixture struct {
	signerA, signerB migration.Verifier
	a, b             migration.Authority
	offer            Source
	pull             Destination
	route            Route
	limits           Limits
	ca               issuerFixture
	server, client   Credentials
	listener         *net.TCPListener
	transfer         migration.Transfer
}

func newPair(t *testing.T) *fixture {
	t.Helper()
	f := new(fixture)
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	f.listener = ln
	f.route = Route{
		Source:        migration.Peer{Backend: "source", StorageID: uuid.NewString()},
		Destination:   migration.Peer{Backend: "destination", StorageID: uuid.NewString()},
		SourceAddress: ln.Addr().(*net.TCPAddr).AddrPort(),
	}
	f.ca = newIssuer(t)
	f.server = f.ca.issue(t, f.route.serverName(), x509.ExtKeyUsageServerAuth)
	f.client = f.ca.issue(t, f.route.clientName(), x509.ExtKeyUsageClientAuth)
	keys, err := hmacauth.NewVerifyKeys(signingKey, "")
	require.NoError(t, err)
	f.signerA, f.a, err = migration.NewBoundary(keys)
	require.NoError(t, err)
	f.signerB, f.b, err = migration.NewBoundary(keys)
	require.NoError(t, err)
	traffic, err := NewTrafficBudget(1 << 20)
	require.NoError(t, err)
	f.limits = Limits{Concurrent: 1, Handshake: 3 * time.Second, Lifetime: 15 * time.Second, PayloadBytes: 1 << 20, Traffic: traffic}
	f.offer, err = NewSource(f.a, f.route, f.server, f.limits)
	require.NoError(t, err)
	f.pull, err = NewDestination(f.b, f.route, f.client, f.limits)
	require.NoError(t, err)
	id, err := migration.ParseID(uuid.NewString())
	require.NoError(t, err)
	f.transfer = migration.Transfer{
		Source: migration.ProtectedSource{
			Intent: migration.Intent{Version: migration.Version, MigrationID: id, Tenant: "tenant", ProviderUUID: uuid.NewString(), SourceLease: uuid.NewString(), PlacementRevision: 4,
				Source: f.route.Source, Destination: f.route.Destination, IntentSHA256: strings.Repeat("1", 64)},
			OriginSHA256: strings.Repeat("2", 64), SourceFence: 3, Generation: 2, RowSHA256: strings.Repeat("3", 64),
		}, DestinationFence: 12, LayoutSHA256: strings.Repeat("4", 64), Volume: 1, Epoch: 1,
	}
	return f
}

func signed(t *testing.T, scope migration.Transfer, p migration.Peer, action string) (*http.Request, []byte) {
	t.Helper()
	body, err := json.Marshal(scope)
	require.NoError(t, err)
	id, err := backendidentity.Parse(p.StorageID)
	require.NoError(t, err)
	path, err := backendidentity.BoundPath(id, action)
	require.NoError(t, err)
	r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	r.Header.Set(hmacauth.SignatureHeader, hmacauth.SignRequest(signingKey, r, body))
	return r, body
}

func (f *fixture) grants(t *testing.T, scope migration.Transfer) (migration.ExportGrant, migration.ImportGrant) {
	t.Helper()
	a, err := f.signerA.VerifyExport(signed(t, scope, scope.Source.Intent.Source, migration.ExportPath))
	require.NoError(t, err)
	b, err := f.signerB.VerifyImport(signed(t, scope, scope.Source.Intent.Destination, migration.ImportPath))
	require.NoError(t, err)
	return a, b
}

type offered struct {
	c   ExportSession
	err error
}

func (f *fixture) accept(ctx context.Context, grant migration.ExportGrant) <-chan offered {
	result := make(chan offered, 1)
	go func() {
		raw, err := f.listener.AcceptTCP()
		if err != nil {
			result <- offered{err: err}
			return
		}
		session, err := f.offer.Accept(ctx, raw, grant)
		result <- offered{session, err}
	}()
	return result
}

func (f *fixture) connect(t *testing.T, ctx context.Context) (ExportSession, ImportSession) {
	t.Helper()
	exp, imp := f.grants(t, f.transfer)
	pending := f.accept(ctx, exp)
	receiver, err := f.pull.Pull(ctx, imp)
	require.NoError(t, err)
	sender := <-pending
	require.NoError(t, sender.err)
	t.Cleanup(func() { _ = sender.c.Close(); _ = receiver.Close() })
	return sender.c, receiver
}

func TestChannelUsesMatchingGrantsAndDedicatedIdentities(t *testing.T) {
	f := newPair(t)
	clear(f.client.CertificatePEM)
	clear(f.server.RootsPEM)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a, b := f.connect(t, ctx)
	require.Equal(t, f.transfer, a.outbound.scope)
	require.Equal(t, f.transfer, b.inbound.scope)
	for _, s := range []*session{a.outbound, b.inbound} {
		state := s.link.ConnectionState()
		require.Equal(t, uint16(tls.VersionTLS13), state.Version)
		require.Equal(t, protocol, state.NegotiatedProtocol)
		require.NotEmpty(t, state.VerifiedChains)
		require.False(t, state.DidResume)
	}
	body := []byte("bounded private payload")
	n, err := a.outbound.link.Write(body)
	require.NoError(t, err)
	require.Equal(t, len(body), n)
	got := make([]byte, len(body))
	_, err = io.ReadFull(b.inbound.link, got)
	require.NoError(t, err)
	require.Equal(t, body, got)
	_, imp := f.grants(t, f.transfer)
	_, err = f.pull.Pull(ctx, imp)
	require.ErrorIs(t, err, ErrBusy)
	require.Len(t, f.offer.exporter.slots, 1)
	cancel()
	require.Eventually(t, func() bool { return len(f.offer.exporter.slots) == 0 && len(f.pull.importer.slots) == 0 }, 3*time.Second, time.Millisecond)
	_, err = b.inbound.link.Write(body)
	require.Error(t, err)

	// Copied handles release the original two slots only once.
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() { _ = a.Close(); _ = b.Close() })
	}
	wg.Wait()
	f.transfer.Epoch++
	a2, b2 := f.connect(t, t.Context())
	require.NoError(t, a.Close())
	require.NoError(t, b.Close())
	require.Len(t, f.offer.exporter.slots, 1)
	require.Len(t, f.pull.importer.slots, 1)
	require.NoError(t, a2.Close())
	require.NoError(t, b2.Close())
}

func TestChannelRefusesMismatchedStreamWithoutExposingSession(t *testing.T) {
	f := newPair(t)
	for _, change := range []func(*migration.Transfer){
		func(s *migration.Transfer) { s.Epoch++ },
		func(s *migration.Transfer) { s.Volume++ },
		func(s *migration.Transfer) { s.Source.Generation++ },
		func(s *migration.Transfer) { s.Source.SourceFence++ },
		func(s *migration.Transfer) { s.DestinationFence++ },
		func(s *migration.Transfer) { s.LayoutSHA256 = strings.Repeat("c", 64) },
	} {
		bad := f.transfer
		change(&bad)
		grant, _ := f.grants(t, f.transfer)
		_, other := f.grants(t, bad)
		result := f.accept(t.Context(), grant)
		receiver, err := f.pull.Pull(t.Context(), other)
		require.ErrorIs(t, err, ErrHandshake)
		require.Zero(t, receiver)
		sender := <-result
		require.ErrorIs(t, sender.err, ErrHandshake)
		require.Zero(t, sender.c)
		require.Empty(t, f.offer.exporter.slots)
		require.Empty(t, f.pull.importer.slots)
	}
}

func TestChannelRejectsBeforeDial(t *testing.T) {
	f := newPair(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, imp := f.grants(t, f.transfer)
	_, err := f.pull.Pull(ctx, imp)
	require.ErrorIs(t, err, context.Canceled)
	other := f.transfer
	other.Source.Intent.Source.StorageID = uuid.NewString()
	_, wrong := f.grants(t, other)
	foreign, err := f.signerA.VerifyImport(signed(t, f.transfer, f.route.Destination, migration.ImportPath))
	require.NoError(t, err)
	for _, bad := range []migration.ImportGrant{{}, wrong, foreign} {
		session, err := f.pull.Pull(t.Context(), bad)
		require.ErrorIs(t, err, ErrPeer)
		require.Zero(t, session)
	}
	require.NoError(t, f.listener.SetDeadline(time.Now().Add(50*time.Millisecond)))
	raw, err := f.listener.AcceptTCP()
	require.Nil(t, raw)
	require.Error(t, err)
	var timeout net.Error
	require.True(t, errors.As(err, &timeout) && timeout.Timeout())
	require.Empty(t, f.pull.importer.slots)
	require.False(t, reflect.TypeOf(ExportSession{}).ConvertibleTo(reflect.TypeOf(ImportSession{})))
	require.False(t, reflect.TypeOf(Source{}).ConvertibleTo(reflect.TypeOf(Destination{})))
	for _, c := range []any{ExportSession{}, ImportSession{}} {
		_, exposed := c.(io.ReadWriter)
		require.False(t, exposed)
	}
}

func TestChannelRejectsInvalidRouteLimitsAndKeys(t *testing.T) {
	f := newPair(t)
	for _, addr := range []string{"0.0.0.0:9000", "192.0.2.1:22", "[fe80::1%lo]:9000", "127.0.0.1:0"} {
		route := f.route
		route.SourceAddress = netip.MustParseAddrPort(addr)
		_, err := NewDestination(f.b, route, f.client, f.limits)
		require.Error(t, err)
	}
	for _, invalidate := range []func(*Limits){
		func(l *Limits) { l.Concurrent = 0 },
		func(l *Limits) { l.Handshake = 0 },
		func(l *Limits) { l.Lifetime = l.Handshake - time.Nanosecond },
	} {
		bad := f.limits
		invalidate(&bad)
		_, err := NewSource(f.a, f.route, f.server, bad)
		require.Error(t, err)
	}
	_, err := NewSource(migration.Authority{}, f.route, f.server, f.limits)
	require.Error(t, err)
	_, err = NewSource(f.a, f.route, f.client, f.limits)
	require.Error(t, err)
	_, err = NewDestination(f.b, f.route, f.server, f.limits)
	require.Error(t, err)
	for _, change := range []func(*x509.Certificate){
		func(c *x509.Certificate) { c.DNSNames = nil },
		func(c *x509.Certificate) { c.DNSNames = []string{"*.import.transfer.fred.internal"} },
		func(c *x509.Certificate) { c.DNSNames = append(c.DNSNames, "other") },
		func(c *x509.Certificate) { c.ExtKeyUsage = append(c.ExtKeyUsage, x509.ExtKeyUsageServerAuth) },
		func(c *x509.Certificate) { c.NotAfter = time.Now().Add(-time.Minute) },
	} {
		key := f.ca.issue(t, f.route.clientName(), x509.ExtKeyUsageClientAuth, change)
		_, err = NewDestination(f.b, f.route, key, f.limits)
		require.Error(t, err)
	}
	for _, roots := range [][]byte{nil, []byte("invalid"), f.client.CertificatePEM, newIssuer(t).roots} {
		key := f.client
		key.RootsPEM = roots
		_, err = NewDestination(f.b, f.route, key, f.limits)
		require.Error(t, err)
	}
}

func TestPeerRejectsAnotherTrustedIdentityAndWrongProtocol(t *testing.T) {
	for _, kind := range []string{"other receiver", "wildcard client", "no client", "other issuer", "other sender", "no protocol", "wrong protocol", "wrong direction"} {
		t.Run(kind, func(t *testing.T) {
			f := newPair(t)
			replace := func(cfg *tls.Config, key Credentials) {
				cert, err := tls.X509KeyPair(key.CertificatePEM, key.PrivateKeyPEM)
				require.NoError(t, err)
				cfg.Certificates = []tls.Certificate{cert}
			}
			client, server := f.pull.importer.config, f.offer.exporter.config
			switch kind {
			case "other receiver":
				replace(client, f.ca.issue(t, uuid.NewString()+".import.transfer.fred.internal", x509.ExtKeyUsageClientAuth))
			case "wildcard client":
				replace(client, f.ca.issue(t, "*.import.transfer.fred.internal", x509.ExtKeyUsageClientAuth))
			case "no client":
				client.Certificates = nil
			case "other issuer":
				replace(client, newIssuer(t).issue(t, f.route.clientName(), x509.ExtKeyUsageClientAuth))
			case "other sender":
				replace(server, f.ca.issue(t, "*.export.transfer.fred.internal", x509.ExtKeyUsageServerAuth))
			case "no protocol":
				client.NextProtos = nil
			case "wrong protocol":
				client.NextProtos = []string{"http/1.1"}
			case "wrong direction":
				replace(client, f.ca.issue(t, f.route.clientName(), x509.ExtKeyUsageServerAuth))
			}
			exp, imp := f.grants(t, f.transfer)
			pending := f.accept(t.Context(), exp)
			clientSession, err := f.pull.Pull(t.Context(), imp)
			require.ErrorIs(t, err, ErrHandshake)
			require.Zero(t, clientSession)
			serverResult := <-pending
			require.ErrorIs(t, serverResult.err, ErrHandshake)
			require.Zero(t, serverResult.c)
			require.Empty(t, f.pull.importer.slots)
			require.Empty(t, f.offer.exporter.slots)
		})
	}
}

func TestPeerRotationRequiresCurrentTrustBundle(t *testing.T) {
	f := newPair(t)
	next := newIssuer(t)
	bundle := append(bytes.Clone(f.ca.roots), next.roots...)
	nextClient := next.issue(t, f.route.clientName(), x509.ExtKeyUsageClientAuth)
	nextClient.RootsPEM = bundle
	f.server.RootsPEM = bundle
	var err error
	f.pull, err = NewDestination(f.b, f.route, nextClient, f.limits)
	require.NoError(t, err)
	f.offer, err = NewSource(f.a, f.route, f.server, f.limits)
	require.NoError(t, err)
	a, b := f.connect(t, t.Context())
	require.NoError(t, b.Close())
	require.NoError(t, a.Close())
	f.transfer.Epoch++
	nextClient.RootsPEM = next.roots
	f.pull, err = NewDestination(f.b, f.route, nextClient, f.limits)
	require.NoError(t, err)
	exp, imp := f.grants(t, f.transfer)
	pending := f.accept(t.Context(), exp)
	_, err = f.pull.Pull(t.Context(), imp)
	require.ErrorIs(t, err, ErrHandshake)
	require.ErrorIs(t, (<-pending).err, ErrHandshake)
	f.server = next.issue(t, f.route.serverName(), x509.ExtKeyUsageServerAuth)
	f.offer, err = NewSource(f.a, f.route, f.server, f.limits)
	require.NoError(t, err)
	f.transfer.Epoch++
	f.connect(t, t.Context())
}

func TestPeerConfirmationBelongsToOneSessionAndDirection(t *testing.T) {
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	first := b.inbound.link.ConnectionState()
	digest, err := f.transfer.Digest()
	require.NoError(t, err)
	key, err := first.ExportKeyingMaterial("EXPORTER-Fred-Migration-v1", digest[:], 32)
	require.NoError(t, err)
	previous := confirmation(key, "pull")
	require.NoError(t, b.Close())
	require.NoError(t, a.Close())
	for _, kind := range []string{"replay", "reflection"} {
		t.Run(kind, func(t *testing.T) {
			exp, _ := f.grants(t, f.transfer)
			offered := f.accept(t.Context(), exp)
			d := tls.Dialer{Config: f.pull.importer.config}
			conn, err := d.DialContext(t.Context(), "tcp", f.route.SourceAddress.String())
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			proof := previous
			if kind == "reflection" {
				state := conn.(*tls.Conn).ConnectionState()
				secret, err := state.ExportKeyingMaterial("EXPORTER-Fred-Migration-v1", digest[:], 32)
				require.NoError(t, err)
				proof = confirmation(secret, "offer")
			}
			_, err = conn.Write(proof)
			require.NoError(t, err)
			got := <-offered
			require.ErrorIs(t, got.err, ErrHandshake)
			require.Zero(t, got.c)
			require.Empty(t, f.offer.exporter.slots)
		})
	}
}

func TestPeerHandshakeBudgetAndCancellation(t *testing.T) {
	for _, kind := range []string{"timeout", "cancel", "bad grant"} {
		t.Run(kind, func(t *testing.T) {
			f := newPair(t)
			if kind == "timeout" {
				f.limits.Handshake = 100 * time.Millisecond
				var err error
				f.offer, err = NewSource(f.a, f.route, f.server, f.limits)
				require.NoError(t, err)
			}
			grant, _ := f.grants(t, f.transfer)
			if kind == "bad grant" {
				grant = migration.ExportGrant{}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			pending := f.accept(ctx, grant)
			d := net.Dialer{}
			raw, err := d.DialContext(ctx, "tcp", f.route.SourceAddress.String())
			require.NoError(t, err)
			defer func() { _ = raw.Close() }()
			if kind == "cancel" {
				require.Eventually(t, func() bool { return len(f.offer.exporter.slots) == 1 }, time.Second, time.Millisecond)
				// This peer has no room for a second unfinished handshake.
				another := f.accept(ctx, grant)
				second, err := d.DialContext(ctx, "tcp", f.route.SourceAddress.String())
				require.NoError(t, err)
				defer func() { _ = second.Close() }()
				require.ErrorIs(t, (<-another).err, ErrBusy)
				requirePeerEOF(t, second)
				cancel()
			}
			select {
			case result := <-pending:
				require.Error(t, result.err)
				require.Zero(t, result.c)
				requirePeerEOF(t, raw)
				require.Empty(t, f.offer.exporter.slots)
			case <-time.After(2 * time.Second):
				t.Fatal("handshake did not release its slot")
			}
		})
	}
}

func requirePeerEOF(t *testing.T, conn net.Conn) {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	var b [1]byte
	n, err := conn.Read(b[:])
	require.Zero(t, n)
	require.ErrorIs(t, err, io.EOF)
}

func TestSourceRefusalClosesPeer(t *testing.T) {
	f := newPair(t)
	other := newPair(t)
	grant, _ := f.grants(t, f.transfer)
	for _, tc := range []struct {
		name     string
		source   Source
		listener *net.TCPListener
	}{
		{"zero", Source{}, f.listener},
		{"different listener", f.offer, other.listener},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := net.Dialer{}
			client, err := d.DialContext(t.Context(), "tcp", tc.listener.Addr().String())
			require.NoError(t, err)
			defer func() { _ = client.Close() }()
			server, err := tc.listener.AcceptTCP()
			require.NoError(t, err)
			got, err := tc.source.Accept(t.Context(), server, grant)
			require.ErrorIs(t, err, ErrPeer)
			require.Zero(t, got)
			requirePeerEOF(t, client)
			require.Empty(t, f.offer.exporter.slots)
		})
	}
}

func TestChannelLifetimeReleasesEstablishedSessions(t *testing.T) {
	f := newPair(t)
	f.limits.Lifetime = time.Second
	f.limits.Handshake = time.Second
	var err error
	f.offer, err = NewSource(f.a, f.route, f.server, f.limits)
	require.NoError(t, err)
	f.pull, err = NewDestination(f.b, f.route, f.client, f.limits)
	require.NoError(t, err)
	a, b := f.connect(t, t.Context())
	for _, s := range []*session{a.outbound, b.inbound} {
		require.Eventually(t, func() bool { return len(s.lease.endpoint.slots) == 0 }, 3*time.Second, time.Millisecond)
		require.ErrorIs(t, s.lease.ctx.Err(), context.DeadlineExceeded)
		_, err := s.link.Write([]byte("expired"))
		require.Error(t, err)
	}
	require.NoError(t, a.Close())
	require.NoError(t, b.Close())
}

func TestChannelRequiresCompleteIntermediateChain(t *testing.T) {
	f := newPair(t)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: uuid.NewString()},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, f.ca.root, pub, f.ca.key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	intermediate := issuerFixture{root: cert, key: key, roots: f.ca.roots}
	server := intermediate.issue(t, f.route.serverName(), x509.ExtKeyUsageServerAuth)
	client := intermediate.issue(t, f.route.clientName(), x509.ExtKeyUsageClientAuth)
	_, err = NewSource(f.a, f.route, server, f.limits)
	require.Error(t, err)
	_, err = NewDestination(f.b, f.route, client, f.limits)
	require.Error(t, err)
	chain := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	server.CertificatePEM = append(server.CertificatePEM, chain...)
	client.CertificatePEM = append(client.CertificatePEM, chain...)
	f.offer, err = NewSource(f.a, f.route, server, f.limits)
	require.NoError(t, err)
	f.pull, err = NewDestination(f.b, f.route, client, f.limits)
	require.NoError(t, err)
	a, b := f.connect(t, t.Context())
	for _, s := range []*session{a.outbound, b.inbound} {
		state := s.link.ConnectionState()
		require.Len(t, state.VerifiedChains, 1)
		require.Len(t, state.VerifiedChains[0], 3)
		require.Equal(t, cert.Raw, state.VerifiedChains[0][1].Raw)
	}
}
