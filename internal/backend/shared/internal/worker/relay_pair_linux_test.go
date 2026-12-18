package worker

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
)

// Exercise the public peer boundary on loopback. Never construct a
// linked session, bound process or authenticated notice in a fixture.
func relayCredentials(t *testing.T, route stream.Route) (stream.Credentials, stream.Credentials) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test issuer"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	root, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	require.NoError(t, err)
	issue := func(name string, role x509.ExtKeyUsage) stream.Credentials {
		t.Helper()
		p, k, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		cert, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
			SerialNumber: big.NewInt(int64(role) + 2), DNSNames: []string{name},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{role},
		}, ca, p, key)
		require.NoError(t, err)
		raw, err := x509.MarshalPKCS8PrivateKey(k)
		require.NoError(t, err)
		return stream.Credentials{
			RootsPEM:       pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: root}),
			CertificatePEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}),
			PrivateKeyPEM:  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: raw}),
		}
	}
	return issue(route.Source.StorageID+".export.transfer.fred.internal", x509.ExtKeyUsageServerAuth), issue(route.Destination.StorageID+".import.transfer.fred.internal", x509.ExtKeyUsageClientAuth)
}

type relayChannel struct {
	a  stream.Source
	b  stream.Destination
	ln *net.TCPListener
}

func linkRelay(t *testing.T, intent migration.Intent, a, b migration.Authority) relayChannel {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	route := stream.Route{Source: intent.Source, Destination: intent.Destination, SourceAddress: ln.Addr().(*net.TCPAddr).AddrPort()}
	server, client := relayCredentials(t, route)
	traffic, err := stream.NewTrafficBudget(16 << 20)
	require.NoError(t, err)
	limits := stream.Limits{Concurrent: 1, Handshake: 5 * time.Second, Lifetime: time.Minute, PayloadBytes: 32 << 20, Traffic: traffic}
	source, err := stream.NewSource(a, route, server, limits)
	require.NoError(t, err)
	dest, err := stream.NewDestination(b, route, client, limits)
	require.NoError(t, err)
	return relayChannel{a: source, b: dest, ln: ln}
}

func (p relayChannel) connect(t *testing.T, ctx context.Context, out migration.ExportGrant, in migration.ImportGrant) (stream.ExportSession, stream.ImportSession) {
	t.Helper()
	type answer struct {
		c   stream.ExportSession
		err error
	}
	accepted := make(chan answer, 1)
	go func() {
		raw, err := p.ln.AcceptTCP()
		if err != nil {
			accepted <- answer{err: err}
			return
		}
		c, err := p.a.Accept(ctx, raw, out)
		accepted <- answer{c, err}
	}()
	b, err := p.b.Pull(ctx, in)
	require.NoError(t, err)
	a := <-accepted
	require.NoError(t, a.err)
	t.Cleanup(func() { _ = a.c.Close(); _ = b.Close() })
	return a.c, b
}

const relayTestKey = "migration-worker-test-signing-key"

func relaySignature(t *testing.T, scope migration.Transfer, p migration.Peer, action string) (*http.Request, []byte) {
	t.Helper()
	body, err := json.Marshal(scope)
	require.NoError(t, err)
	id, err := backendidentity.Parse(p.StorageID)
	require.NoError(t, err)
	path, err := backendidentity.BoundPath(id, action)
	require.NoError(t, err)
	r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	r.Header.Set(hmacauth.SignatureHeader, hmacauth.SignRequest(relayTestKey, r, body))
	return r, body
}

type relayPair struct {
	a, b     migration.Authority
	source   stream.ExportSession
	target   stream.ImportSession
	sender   stream.SenderLink
	receiver stream.ReceiverLink
}

func pairWorkers(t *testing.T, scope migration.Transfer) relayPair {
	t.Helper()
	p, _ := pairWorkersAt(t, scope, time.Now())
	return p
}

func pairWorkersAt(t *testing.T, scope migration.Transfer, importSigned time.Time) (relayPair, migration.ImportGrant) {
	t.Helper()
	keys, err := hmacauth.NewVerifyKeys(relayTestKey, "")
	require.NoError(t, err)
	left, a, err := migration.NewBoundary(keys)
	require.NoError(t, err)
	right, b, err := migration.NewBoundary(keys)
	require.NoError(t, err)
	x, err := left.VerifyExport(relaySignature(t, scope, scope.Source.Intent.Source, migration.ExportPath))
	require.NoError(t, err)
	req, body := relaySignature(t, scope, scope.Source.Intent.Destination, migration.ImportPath)
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.SignWithTime(relayTestKey, req.Method, req.URL.RequestURI(), body, importSigned))
	y, err := right.VerifyImport(req, body)
	require.NoError(t, err)
	peers := linkRelay(t, scope.Source.Intent, a, b)
	ctx := t.Context()
	source, target := peers.connect(t, ctx, x, y)
	type answer struct {
		link stream.SenderLink
		err  error
	}
	got := make(chan answer, 1)
	go func() {
		link, err := stream.PairExport(ctx, source, a)
		got <- answer{link, err}
	}()
	receiver, err := stream.PairImport(ctx, target, b)
	require.NoError(t, err)
	result := <-got
	require.NoError(t, result.err)
	return relayPair{a, b, source, target, result.link, receiver}, y
}
