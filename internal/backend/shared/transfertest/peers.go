// Package transfertest builds local peers for the journal and XFS
// integration tests. No deployment credentials or running services.
package transfertest

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
)

// Credentials issues dedicated, short-lived loopback identities with no deployment
// credentials. Tests must complete the real peer handshake on both hosts.
func Credentials(t *testing.T, route stream.Route) (stream.Credentials, stream.Credentials) {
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

type Peers struct {
	Source      stream.Source
	Destination stream.Destination
	Listener    *net.TCPListener
}

func Link(t *testing.T, intent migration.Intent, a, b migration.Authority) Peers {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	route := stream.Route{Source: intent.Source, Destination: intent.Destination, SourceAddress: ln.Addr().(*net.TCPAddr).AddrPort()}
	server, client := Credentials(t, route)
	traffic, err := stream.NewTrafficBudget(1 << 20)
	require.NoError(t, err)
	limits := stream.Limits{Concurrent: 8, Handshake: 5 * time.Second, Lifetime: time.Minute, PayloadBytes: 1 << 20, Traffic: traffic}
	source, err := stream.NewSource(a, route, server, limits)
	require.NoError(t, err)
	dest, err := stream.NewDestination(b, route, client, limits)
	require.NoError(t, err)
	return Peers{Source: source, Destination: dest, Listener: ln}
}

func (p Peers) Connect(t *testing.T, ctx context.Context, out migration.ExportGrant, in migration.ImportGrant) (stream.ExportSession, stream.ImportSession) {
	t.Helper()
	type answer struct {
		c   stream.ExportSession
		err error
	}
	work, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	accepted := make(chan answer, 1)
	go func() {
		raw, err := p.Listener.AcceptTCP()
		if err != nil {
			accepted <- answer{err: err}
			return
		}
		c, err := p.Source.Accept(work, raw, out)
		accepted <- answer{c, err}
	}()
	b, err := p.Destination.Pull(work, in)
	if err == nil {
		t.Cleanup(func() { _ = b.Close() })
	} else {
		// Pull can fail before dialing. Wake the acceptor as well
		// as any handshake already in progress, then join it.
		cancel()
		_ = p.Listener.SetDeadline(time.Now())
	}
	a := <-accepted
	if a.err == nil {
		t.Cleanup(func() { _ = a.c.Close() })
	}
	if err != nil {
		_ = p.Listener.SetDeadline(time.Time{})
	}
	require.NoError(t, err)
	require.NoError(t, a.err)
	return a.c, b
}
