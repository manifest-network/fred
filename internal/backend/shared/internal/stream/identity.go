// Package stream authenticates a private, single-transfer channel.
// A channel alone cannot launch a worker or read a volume. This protocol
// has no HTTP routes, remote shell or configurable subprocess arguments.
package stream

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/netip"
	"time"

	"github.com/manifest-network/fred/internal/migration"
)

const protocol = "fred-migration/1"

// Route comes from the host's static peer configuration. The destination
// dials this literal private address. A grant cannot supply a URL, hostname
// or alternate port. Loopback supports an isolated two-endpoint fixture.
type Route struct {
	Source, Destination migration.Peer
	SourceAddress       netip.AddrPort
}

// Limits are local policy, independent of the network peer and the grant.
// The handshake shares the session's lifetime and concurrency budget.
type Limits struct {
	Concurrent int
	Handshake  time.Duration
	Lifetime   time.Duration
	// One cap per direction. Share the same traffic budget across all
	// sessions and routes competing for a local bandwidth allocation.
	PayloadBytes uint64
	Traffic      TrafficBudget
}

// Credentials are parsed at construction. Use a dedicated transfer CA.
// CertificatePEM includes the local leaf followed by its intermediates.
type Credentials struct {
	CertificatePEM, PrivateKeyPEM, RootsPEM []byte
}

type Source struct{ exporter *endpoint }
type Destination struct{ importer *endpoint }

type endpoint struct {
	route     Route
	authority migration.Authority
	config    *tls.Config
	limits    Limits
	slots     chan struct{}
}

func (r Route) validate() error {
	a := r.SourceAddress.Addr()
	if r.Source.Validate() != nil || r.Destination.Validate() != nil || r.Source.Backend == r.Destination.Backend ||
		r.Source.StorageID == r.Destination.StorageID || r.SourceAddress.Port() == 0 ||
		!a.IsValid() || a.Zone() != "" || a.Is4In6() || (!a.IsPrivate() && !a.IsLoopback()) {
		return errors.New("invalid private migration peer route")
	}
	return nil
}

func (r Route) matches(scope migration.Transfer) bool {
	i := scope.Source.Intent
	return i.Source == r.Source && i.Destination == r.Destination
}

func (r Route) serverName() string {
	return r.Source.StorageID + ".export.transfer.fred.internal"
}

func (r Route) clientName() string {
	return r.Destination.StorageID + ".import.transfer.fred.internal"
}

func rootsFromPEM(bundle []byte) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	count := 0
	for rest := bytes.TrimSpace(bundle); len(rest) > 0; {
		if !bytes.HasPrefix(rest, []byte("-----BEGIN CERTIFICATE-----")) {
			return nil, errors.New("invalid migration trust bundle")
		}
		block, next := pem.Decode(rest)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, errors.New("invalid migration trust certificate")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !cert.IsCA || cert.KeyUsage&x509.KeyUsageCertSign == 0 {
			return nil, errors.New("expected a migration certificate authority")
		}
		pool.AddCert(cert)
		count++
		rest = bytes.TrimSpace(next)
	}
	if count == 0 {
		return nil, errors.New("missing migration trust roots")
	}
	return pool, nil
}

// Each role has a dedicated leaf with exactly one DNS identity. A wildcard,
// an API client, a CA certificate and a certificate for another generation
// are never interchangeable, even if issued under the same trust root.
func exactLeaf(leaf *x509.Certificate, name string, role x509.ExtKeyUsage) bool {
	return leaf != nil && !leaf.IsCA && len(leaf.DNSNames) == 1 && leaf.DNSNames[0] == name &&
		len(leaf.IPAddresses) == 0 && len(leaf.URIs) == 0 && len(leaf.EmailAddresses) == 0 &&
		len(leaf.ExtKeyUsage) == 1 && leaf.ExtKeyUsage[0] == role && len(leaf.UnknownExtKeyUsage) == 0
}

func peerCheck(expected string, role x509.ExtKeyUsage) func(tls.ConnectionState) error {
	return func(cs tls.ConnectionState) error {
		if cs.Version != tls.VersionTLS13 || cs.NegotiatedProtocol != protocol || cs.DidResume ||
			len(cs.VerifiedChains) == 0 || len(cs.PeerCertificates) == 0 || !exactLeaf(cs.PeerCertificates[0], expected, role) {
			return errors.New("migration peer identity or protocol mismatch")
		}
		return nil
	}
}

func newEndpoint(a migration.Authority, route Route, material Credentials, limits Limits, usage x509.ExtKeyUsage) (*endpoint, error) {
	if !a.Valid() || limits.Concurrent <= 0 || limits.Handshake <= 0 || limits.Lifetime < limits.Handshake || !limits.hasTrafficBudget() {
		return nil, errors.New("missing migration authority or stream limits")
	}
	if err := route.validate(); err != nil {
		return nil, err
	}
	roots, err := rootsFromPEM(material.RootsPEM)
	if err != nil {
		return nil, err
	}
	pair, err := tls.X509KeyPair(material.CertificatePEM, material.PrivateKeyPEM)
	if err != nil {
		return nil, errors.New("invalid migration key pair")
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, errors.New("invalid migration certificate")
	}
	intermediates := x509.NewCertPool()
	for _, raw := range pair.Certificate[1:] {
		c, err := x509.ParseCertificate(raw)
		if err != nil || !c.IsCA {
			return nil, errors.New("invalid migration issuer")
		}
		intermediates.AddCert(c)
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13,
		NextProtos: []string{protocol}, Certificates: []tls.Certificate{pair},
		SessionTicketsDisabled: true,
	}
	var local string
	switch usage {
	case x509.ExtKeyUsageServerAuth:
		local = route.serverName()
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		cfg.ClientCAs = roots
		cfg.VerifyConnection = peerCheck(route.clientName(), x509.ExtKeyUsageClientAuth)
	case x509.ExtKeyUsageClientAuth:
		local = route.clientName()
		cfg.ServerName = route.serverName()
		cfg.RootCAs = roots
		cfg.VerifyConnection = peerCheck(route.serverName(), x509.ExtKeyUsageServerAuth)
	default:
		return nil, errors.New("unknown migration endpoint role")
	}
	if !exactLeaf(leaf, local, usage) {
		return nil, errors.New("wrong local migration identity")
	}
	if _, err = leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates, DNSName: local, KeyUsages: []x509.ExtKeyUsage{usage}}); err != nil {
		return nil, errors.New("untrusted local migration certificate")
	}
	return &endpoint{route: route, authority: a, config: cfg, limits: limits, slots: make(chan struct{}, limits.Concurrent)}, nil
}

func NewSource(a migration.Authority, route Route, material Credentials, limits Limits) (Source, error) {
	e, err := newEndpoint(a, route, material, limits, x509.ExtKeyUsageServerAuth)
	if err != nil {
		return Source{}, err
	}
	return Source{exporter: e}, nil
}

func NewDestination(a migration.Authority, route Route, material Credentials, limits Limits) (Destination, error) {
	e, err := newEndpoint(a, route, material, limits, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return Destination{}, err
	}
	return Destination{importer: e}, nil
}
