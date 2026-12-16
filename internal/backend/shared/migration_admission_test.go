package shared

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"reflect"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
)

// Issue dedicated, short-lived loopback identities with no deployment
// credentials. Tests must complete the real peer handshake on both hosts.
func epochTestCredentials(t *testing.T, route stream.Route) (stream.Credentials, stream.Credentials) {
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

type peerChannel struct {
	a  stream.Source
	b  stream.Destination
	ln *net.TCPListener
}

func linkTestPeers(t *testing.T, intent migration.Intent, a, b migration.Authority) peerChannel {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	route := stream.Route{Source: intent.Source, Destination: intent.Destination, SourceAddress: ln.Addr().(*net.TCPAddr).AddrPort()}
	server, client := epochTestCredentials(t, route)
	traffic, err := stream.NewTrafficBudget(1 << 20)
	require.NoError(t, err)
	limits := stream.Limits{Concurrent: 8, Handshake: 5 * time.Second, Lifetime: time.Minute, PayloadBytes: 1 << 20, Traffic: traffic}
	source, err := stream.NewSource(a, route, server, limits)
	require.NoError(t, err)
	dest, err := stream.NewDestination(b, route, client, limits)
	require.NoError(t, err)
	return peerChannel{a: source, b: dest, ln: ln}
}

func (p peerChannel) connect(t *testing.T, ctx context.Context, out migration.ExportGrant, in migration.ImportGrant) (stream.ExportSession, stream.ImportSession) {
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

type admissionPair struct {
	a           *sourceFixture
	b           *destinationFixture
	cfg         DestinationConfig
	pin         RetainedSourcePin
	reservation DestinationReservation
	booking     migration.DestinationRequest
	scope       migration.Transfer
	peers       peerChannel
}

func newAdmissionPair(t *testing.T) admissionPair {
	t.Helper()
	a := sourceFixtureForTest(t, true)
	cfg := testDestinationConfig()
	cfg.Resolve = func([]backend.LeaseItem) (DestinationSizing, error) {
		return DestinationSizing{
			Profiles:     []SKUResourceSnapshot{{SKU: "larger", CPUCores: 2, MemoryMB: 1024, DiskMB: 2048}},
			InodesPerSKU: []int64{100},
		}, nil
	}
	b := newDestinationFixture(t, cfg)
	row, err := a.stores.retentions.Get(a.snapshot.Intent.SourceLease)
	require.NoError(t, err)
	require.NotNil(t, row)
	target := testEpochTarget(t, row.ResourceProfiles)
	quote, err := b.store.QuoteDestination(target.Items)
	require.NoError(t, err)
	target.PolicyRevision = quote.PolicyRevision
	target.DestinationQuoteSHA256, err = quote.Digest()
	require.NoError(t, err)
	intent := a.snapshot.Intent
	intent.Destination.StorageID = b.stores.storage.ID().String()
	intent.IntentSHA256, err = target.Digest()
	require.NoError(t, err)
	a.snapshot, err = a.stores.retentions.ObserveRetainedSource(intent)
	require.NoError(t, err)
	pin, err := a.settlement.PinRetainedSource(a.pin(t, a.snapshot))
	require.NoError(t, err)
	booking := migration.DestinationRequest{Source: a.snapshot, Target: target}
	reserve, _ := b.commands(t, booking)
	receipt, err := b.store.ReserveDestination(reserve)
	require.NoError(t, err)
	source, err := a.settlement.ObserveExportSource(pin, target)
	require.NoError(t, err)
	return admissionPair{a: a, b: b, cfg: cfg, pin: pin, reservation: receipt, booking: booking,
		scope: transferExample(source, receipt.Fence()), peers: linkTestPeers(t, intent, a.stores.retentions.migrationAuthority, b.store.migrationAuthority)}
}

func (p admissionPair) signer() *runningFixture {
	return &runningFixture{stores: p.a.stores, verifier: p.a.verifier}
}

func (p admissionPair) connect(t *testing.T, scope migration.Transfer) (stream.ExportSession, stream.ImportSession) {
	t.Helper()
	return p.peers.connect(t, t.Context(), p.signer().export(t, scope), p.b.receive(t, scope))
}

func (p admissionPair) reopen(t *testing.T) admissionPair {
	t.Helper()
	p.a.reopen(t, time.Hour)
	p.cfg.Pool = testDestinationConfig().Pool
	p.b.reopen(t, p.cfg)
	var err error
	p.pin, err = p.a.settlement.PinRetainedSource(p.a.pin(t, p.a.snapshot))
	require.NoError(t, err)
	cmd, _ := p.b.commands(t, p.booking)
	p.reservation, err = p.b.store.ReserveDestination(cmd)
	require.NoError(t, err)
	p.peers = linkTestPeers(t, p.scope.Source.Intent, p.a.stores.retentions.migrationAuthority, p.b.store.migrationAuthority)
	return p
}

func TestTransferAdmissionRequiresCurrentPeerAndCustody(t *testing.T) {
	for _, x := range []any{ExportAttempt{}, ImportAttempt{}, stream.ExportSession{}, stream.ImportSession{}, migration.ExportGrant{}, migration.ImportGrant{}} {
		for _, y := range []any{ExportAttempt{}, ImportAttempt{}} {
			if reflect.TypeOf(x) != reflect.TypeOf(y) {
				require.False(t, reflect.TypeOf(x).ConvertibleTo(reflect.TypeOf(y)))
			}
		}
	}
	_, err := (ExportAttempt{}).Current()
	require.Error(t, err)
	_, err = (ImportAttempt{}).Current()
	require.Error(t, err)
	p := newAdmissionPair(t)
	staleA, staleB := p.connect(t, p.scope)
	q := p.reopen(t)
	pin, receipt := q.pin, q.reservation
	beforeA, beforeB := q.signer().stoppedBytes(t), q.b.snapshot(t)
	deny := func(out stream.ExportSession, in stream.ImportSession) {
		t.Helper()
		none, err := q.a.settlement.AdmitExport(pin, q.booking.Target, out)
		require.Error(t, err)
		require.Zero(t, none)
		noImport, err := q.b.store.AdmitRetainedImport(receipt, in)
		require.Error(t, err)
		require.Zero(t, noImport)
	}
	deny(stream.ExportSession{}, stream.ImportSession{})
	deny(staleA, staleB)
	for _, change := range []func(*migration.Transfer){
		func(v *migration.Transfer) { v.Epoch++ },
		func(v *migration.Transfer) { v.Volume++ },
		func(v *migration.Transfer) { v.Source.Intent.PlacementRevision++ },
		func(v *migration.Transfer) { v.Source.Generation++ },
	} {
		wrong := q.scope
		change(&wrong)
		out, in := q.connect(t, wrong)
		deny(out, in)
		require.NoError(t, out.Close())
		require.NoError(t, in.Close())
	}
	out, in := q.connect(t, q.scope)
	_, err = q.a.settlement.AdmitExport(p.pin, q.booking.Target, out)
	require.Error(t, err)
	_, err = q.b.store.AdmitRetainedImport(p.reservation, in)
	require.Error(t, err)
	_, err = q.b.store.AdmitBoundImport(BoundDestination{}, in)
	require.Error(t, err)
	require.NoError(t, out.Close())
	require.NoError(t, in.Close())
	deny(out, in)
	require.Equal(t, beforeA, q.signer().stoppedBytes(t))
	require.Equal(t, beforeB, q.b.snapshot(t))
	require.Empty(t, epochRows(t, q.a.stores.retentions, exportEpochs))
	require.Empty(t, epochRows(t, q.b.store, importEpochs))
}

func TestTransferAdmissionSpendsOnceAcrossHostsAndRestart(t *testing.T) {
	p := newAdmissionPair(t)
	retire := p.signer().retire(t, p.scope)
	cancel := p.a.abort(t, p.a.snapshot)
	_, refund := p.b.commands(t, p.booking)
	before := p.b.pool.destinations.total
	type pair struct {
		a stream.ExportSession
		b stream.ImportSession
	}
	var connections []pair
	exp, imp := p.signer().export(t, p.scope), p.b.receive(t, p.scope)
	for range 2 {
		a, b := p.peers.connect(t, t.Context(), exp, imp)
		connections = append(connections, pair{a, b})
	}
	start := make(chan struct{})
	type result struct {
		export     ExportAttempt
		imported   ImportAttempt
		errA, errB error
	}
	answers := make(chan result, 8)
	target := p.booking.Target
	target.Items = slices.Clone(target.Items)
	for i := range 8 {
		c := connections[i%2]
		go func() {
			<-start
			x, errA := p.a.settlement.AdmitExport(p.pin, target, c.a)
			y, errB := p.b.store.AdmitRetainedImport(p.reservation, c.b)
			answers <- result{x, y, errA, errB}
		}()
	}
	close(start)
	var sender ExportAttempt
	var receiver ImportAttempt
	for range 8 {
		got := <-answers
		if got.errA == nil {
			require.Zero(t, sender)
			require.NotZero(t, got.export)
			sender = got.export
		} else {
			require.ErrorIs(t, got.errA, ErrTransferBusy)
			require.Zero(t, got.export)
		}
		if got.errB == nil {
			require.Zero(t, receiver)
			require.NotZero(t, got.imported)
			receiver = got.imported
		} else {
			require.ErrorIs(t, got.errB, ErrTransferBusy)
			require.Zero(t, got.imported)
		}
	}
	require.Equal(t, before, p.b.pool.destinations.total)
	clear(target.Items)
	for _, v := range []any{sender, receiver} {
		raw, err := json.Marshal(v)
		require.NoError(t, err)
		require.Equal(t, "{}", string(raw))
	}
	for range 2 {
		got, err := sender.Current()
		require.NoError(t, err)
		require.Equal(t, p.scope, got)
		got, err = receiver.Current()
		require.NoError(t, err)
		require.Equal(t, p.scope, got)
	}
	for _, c := range connections {
		require.NoError(t, c.a.Close())
		require.NoError(t, c.b.Close())
	}
	_, err := sender.Current()
	require.Error(t, err)
	_, err = receiver.Current()
	require.Error(t, err)
	aRows := epochRows(t, p.a.stores.retentions, exportEpochs)
	bRows := epochRows(t, p.b.store, importEpochs)
	for pass := range 2 {
		if pass > 0 {
			p = p.reopen(t)
			retire = p.signer().retire(t, p.scope)
			cancel = p.a.abort(t, p.a.snapshot)
			_, refund = p.b.commands(t, p.booking)
		}
		savedA, savedB := p.signer().stoppedBytes(t), p.b.snapshot(t)
		require.ErrorIs(t, p.a.settlement.AbortRetainedSource(cancel), ErrTransferBusy)
		require.ErrorIs(t, p.b.store.AbortDestination(refund), ErrTransferBusy)
		require.ErrorIs(t, p.a.settlement.RetireExport(p.pin, p.booking.Target, retire), ErrTransferBusy)
		require.ErrorIs(t, p.b.store.RetireRetainedImport(p.reservation, p.b.retire(t, p.scope)), ErrTransferBusy)
		for _, epoch := range []uint64{1, 2} {
			scope := p.scope
			scope.Epoch = epoch
			out, in := p.connect(t, scope)
			_, err = p.a.settlement.AdmitExport(p.pin, p.booking.Target, out)
			require.ErrorIs(t, err, ErrTransferBusy)
			_, err = p.b.store.AdmitRetainedImport(p.reservation, in)
			require.ErrorIs(t, err, ErrTransferBusy)
			require.NoError(t, out.Close())
			require.NoError(t, in.Close())
		}
		require.NoError(t, p.a.stores.retentions.Healthy())
		require.NoError(t, p.b.store.Healthy())
		require.Equal(t, aRows, epochRows(t, p.a.stores.retentions, exportEpochs))
		require.Equal(t, bRows, epochRows(t, p.b.store, importEpochs))
		require.Equal(t, before, p.b.pool.destinations.total)
		require.Equal(t, savedA, p.signer().stoppedBytes(t))
		require.Equal(t, savedB, p.b.snapshot(t))
	}
}

func TestTransferAdmissionBoundAfterDowngrade(t *testing.T) {
	a := newRunningFixture(t, oneRunningSlot())
	bCfg := testDestinationConfig()
	bCfg.Resolve = func([]backend.LeaseItem) (DestinationSizing, error) {
		return DestinationSizing{Profiles: []SKUResourceSnapshot{{SKU: "micro", CPUCores: .5, MemoryMB: 256, DiskMB: 512}}, InodesPerSKU: []int64{100}}, nil
	}
	b := newDestinationFixture(t, bCfg)
	spec := seedCloseSettlementRelease(t, a.stores, "move")
	intent := a.observe(t, spec).Intent
	intent.Destination.StorageID = b.stores.storage.ID().String()
	target := testEpochTarget(t, spec.ResourceProfiles)
	target.Items[0].SKU = "micro"
	quote, err := b.store.QuoteDestination(target.Items)
	require.NoError(t, err)
	target.PolicyRevision = quote.PolicyRevision
	target.DestinationQuoteSHA256, err = quote.Digest()
	require.NoError(t, err)
	intent.IntentSHA256, err = target.Digest()
	require.NoError(t, err)
	live, err := a.settlement.ObserveRunningSource(intent)
	require.NoError(t, err)
	running, err := a.settlement.PinRunningSource(a.pin(t, live))
	require.NoError(t, err)
	r := migration.RunningDestinationRequest{Origin: migration.RunningOrigin{Source: live, SourceFence: running.Fence()}, Target: target}
	reserve, refund := b.liveCommands(t, r)
	waiting, err := b.store.ReserveRunningDestination(reserve)
	require.NoError(t, err)
	binding := runningBinding(live, running)
	binding.DestinationFence = waiting.Fence()
	a.finishRunningForTest(t, running, binding, true, false)
	stopped, err := a.settlement.ObserveStoppedSource(binding)
	require.NoError(t, err)
	pin, err := a.settlement.BindStoppedSource(a.bindStopped(t, stopped))
	require.NoError(t, err)
	source, err := stopped.Protected()
	require.NoError(t, err)
	scope := transferExample(source, waiting.Fence())
	peers := linkTestPeers(t, intent, a.stores.retentions.migrationAuthority, b.store.migrationAuthority)
	out, in := peers.connect(t, t.Context(), a.export(t, scope), b.receive(t, scope))
	held := b.pool.destinations.total
	// Even manufacturing the right stopped receipt in the test cannot
	// substitute for the still-missing recorded binding.
	guessed := BoundDestination{boundReservation: waiting, boundCohort: stopped}
	_, err = b.store.AdmitBoundImport(guessed, in)
	require.Error(t, err)
	require.Empty(t, epochRows(t, b.store, importEpochs))
	bound, err := b.store.BindRunningDestination(waiting, b.bind(t, stopped))
	require.NoError(t, err)
	sender, err := a.settlement.AdmitExport(pin, target, out)
	require.NoError(t, err)
	receiver, err := b.store.AdmitBoundImport(bound, in)
	require.NoError(t, err)
	observed, err := sender.Current()
	require.NoError(t, err)
	require.Equal(t, scope, observed)
	observed, err = receiver.Current()
	require.NoError(t, err)
	require.Equal(t, scope, observed)
	require.Equal(t, held, b.pool.destinations.total)
	require.ErrorIs(t, a.settlement.AbortRunningSource(a.abort(t, live)), ErrTransferBusy)
	require.ErrorIs(t, b.store.AbortRunningDestination(refund), ErrTransferBusy)
	require.ErrorIs(t, b.store.RetireBoundImport(bound, b.retire(t, scope)), ErrTransferBusy)
	a.reopen(t, RunningSourceConfig{})
	b.reopen(t, DestinationConfig{Pool: destinationPoolForTest(1, 1, 1, nil)})
	_, err = sender.Current()
	require.Error(t, err)
	_, err = receiver.Current()
	require.Error(t, err)
	_, refund = b.liveCommands(t, r)
	require.ErrorIs(t, a.settlement.AbortRunningSource(a.abort(t, live)), ErrTransferBusy)
	require.ErrorIs(t, b.store.AbortRunningDestination(refund), ErrTransferBusy)
	require.Equal(t, held, b.pool.destinations.total)
	require.NoError(t, b.store.Healthy())
	require.NoError(t, a.stores.retentions.Healthy())

	// Reconcile the original stopped pair despite the reduced pool on
	// restart. Both the current booking and exact stop are required.
	reserve, refund = b.liveCommands(t, r)
	restored, err := b.store.ReserveRunningDestination(reserve)
	require.NoError(t, err)
	current, err := b.store.BindRunningDestination(restored, b.bind(t, stopped))
	require.NoError(t, err)
	fresh, err := a.settlement.BindStoppedSource(a.bindStopped(t, stopped))
	require.NoError(t, err)
	send, receive := a.drain(t, scope), b.drain(t, scope)
	require.Error(t, a.settlement.DrainExport(pin, target, send))
	require.Error(t, b.store.DrainBoundImport(bound, receive))
	mismatch := current
	mismatch.boundCohort.Close.DestinationFence++
	require.Error(t, b.store.DrainBoundImport(mismatch, receive))
	require.Equal(t, held, b.pool.destinations.total)
	require.NoError(t, a.settlement.DrainExport(fresh, target, send))
	require.NoError(t, b.store.DrainBoundImport(current, receive))
	require.Equal(t, held, b.pool.destinations.total)
	require.NoError(t, b.store.AbortRunningDestination(refund))
	require.NoError(t, a.settlement.AbortRunningSource(a.abort(t, live)))
	require.Zero(t, b.pool.destinations.total)
	require.NoError(t, b.store.Healthy())
	require.NoError(t, a.stores.retentions.Healthy())
}

func TestTransferAdmissionSerializedWithRetirement(t *testing.T) {
	p := newAdmissionPair(t)
	out, in := p.connect(t, p.scope)
	a, b := p.signer().retire(t, p.scope), p.b.retire(t, p.scope)
	type race struct{ admit, retire func() error }
	for _, pair := range []race{
		{func() error { _, err := p.a.settlement.AdmitExport(p.pin, p.booking.Target, out); return err }, func() error { return p.a.settlement.RetireExport(p.pin, p.booking.Target, a) }},
		{func() error { _, err := p.b.store.AdmitRetainedImport(p.reservation, in); return err }, func() error { return p.b.store.RetireRetainedImport(p.reservation, b) }},
	} {
		start := make(chan struct{})
		launched, retired := make(chan error, 1), make(chan error, 1)
		go func() { <-start; launched <- pair.admit() }()
		go func() { <-start; retired <- pair.retire() }()
		close(start)
		launchErr, retireErr := <-launched, <-retired
		if launchErr == nil {
			require.ErrorIs(t, retireErr, ErrTransferBusy)
			require.ErrorIs(t, pair.retire(), ErrTransferBusy)
		} else {
			require.NoError(t, retireErr)
			require.ErrorIs(t, launchErr, ErrTransferConflict)
			require.NoError(t, pair.retire())
		}
		require.Error(t, pair.admit())
	}
	require.NoError(t, p.a.stores.retentions.Healthy())
	require.NoError(t, p.b.store.Healthy())
}

func TestTransferAdmissionRejectsDelayedFirstSession(t *testing.T) {
	p := newAdmissionPair(t)
	first, other := p.connect(t, p.scope)
	require.NoError(t, p.a.settlement.RetireExport(p.pin, p.booking.Target, p.signer().retire(t, p.scope)))
	require.NoError(t, p.b.store.RetireRetainedImport(p.reservation, p.b.retire(t, p.scope)))
	beforeA, beforeB := epochRows(t, p.a.stores.retentions, exportEpochs), epochRows(t, p.b.store, importEpochs)
	_, err := p.a.settlement.AdmitExport(p.pin, p.booking.Target, first)
	require.ErrorIs(t, err, ErrTransferConflict)
	_, err = p.b.store.AdmitRetainedImport(p.reservation, other)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Equal(t, beforeA, epochRows(t, p.a.stores.retentions, exportEpochs))
	require.Equal(t, beforeB, epochRows(t, p.b.store, importEpochs))
	previous := p.scope
	p.scope.Epoch++
	out, in := p.connect(t, p.scope)
	_, err = p.a.settlement.AdmitExport(p.pin, p.booking.Target, out)
	require.NoError(t, err)
	receiver, err := p.b.store.AdmitRetainedImport(p.reservation, in)
	require.NoError(t, err)
	currentA := epochRows(t, p.a.stores.retentions, exportEpochs)
	currentB := epochRows(t, p.b.store, importEpochs)
	require.ErrorIs(t, p.a.settlement.RetireExport(p.pin, p.booking.Target, p.signer().retire(t, previous)), ErrTransferBusy)
	require.ErrorIs(t, p.b.store.RetireRetainedImport(p.reservation, p.b.retire(t, previous)), ErrTransferBusy)
	require.Equal(t, currentA, epochRows(t, p.a.stores.retentions, exportEpochs))
	require.Equal(t, currentB, epochRows(t, p.b.store, importEpochs))
	got, err := receiver.Current()
	require.NoError(t, err)
	require.Equal(t, p.scope, got)
	require.NoError(t, p.a.stores.retentions.Healthy())
	require.NoError(t, p.b.store.Healthy())
}

func TestTransferAdmissionOlderCheckpointCannotReleaseSender(t *testing.T) {
	p := newAdmissionPair(t)
	s := p.a.stores.retentions
	key := p.scope.Source.Intent.Key()
	require.NoError(t, p.a.settlement.RetireExport(p.pin, p.booking.Target, p.signer().retire(t, p.scope)))
	earlier := epochRows(t, s, exportEpochs)[key]
	require.NotEmpty(t, earlier)
	p.scope.Epoch++
	out, _ := p.connect(t, p.scope)
	a, err := p.a.settlement.AdmitExport(p.pin, p.booking.Target, out)
	require.NoError(t, err)
	_, err = a.Current()
	require.NoError(t, err)
	require.NoError(t, s.Healthy())
	require.NoError(t, s.update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte(exportEpochs)).Put([]byte(key), []byte(earlier))
	}))
	before := p.signer().stoppedBytes(t)
	_, err = a.Current()
	require.ErrorIs(t, err, errInvalidCheckpoint)
	require.ErrorIs(t, p.a.settlement.AbortRetainedSource(p.a.abort(t, p.a.snapshot)), errInvalidCheckpoint)
	second, _ := p.connect(t, p.scope)
	retry, err := p.a.settlement.AdmitExport(p.pin, p.booking.Target, second)
	require.ErrorIs(t, err, errInvalidCheckpoint)
	require.Zero(t, retry)
	require.Equal(t, before, p.signer().stoppedBytes(t))
	require.Equal(t, earlier, epochRows(t, s, exportEpochs)[key])
	require.ErrorIs(t, s.Healthy(), errInvalidCheckpoint)
}

func TestTransferAdmissionRejectsInactiveSessions(t *testing.T) {
	for _, why := range []string{"expired grant", "canceled context", "deadline"} {
		for _, when := range []string{"before admission", "after admission"} {
			t.Run(why+"/"+when, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					p := newAdmissionPair(t)
					ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
					defer cancel()
					reqA, bodyA := p.signer().signed(t, p.scope, migration.ExportPath)
					reqB, bodyB := p.b.signed(t, p.scope, migration.ImportPath)
					if why == "expired grant" {
						// Only the grant expires in this case. The session,
						// parent context and certificates are still fresh.
						stamp := time.Now().Add(-4*time.Minute - 50*time.Second)
						reqA.Header.Set(hmacauth.SignatureHeader, hmacauth.SignWithTime(migrationSecret, reqA.Method, reqA.URL.RequestURI(), bodyA, stamp))
						reqB.Header.Set(hmacauth.SignatureHeader, hmacauth.SignWithTime(migrationSecret, reqB.Method, reqB.URL.RequestURI(), bodyB, stamp))
					}
					exp, err := p.a.verifier.VerifyExport(reqA, bodyA)
					require.NoError(t, err)
					imp, err := p.b.verifier.VerifyImport(reqB, bodyB)
					require.NoError(t, err)
					out, in := p.peers.connect(t, ctx, exp, imp)
					var a ExportAttempt
					var b ImportAttempt
					if when == "after admission" {
						a, err = p.a.settlement.AdmitExport(p.pin, p.booking.Target, out)
						require.NoError(t, err)
						b, err = p.b.store.AdmitRetainedImport(p.reservation, in)
						require.NoError(t, err)
						_, err = a.Current()
						require.NoError(t, err)
						_, err = b.Current()
						require.NoError(t, err)
					}
					beforeA, beforeB := p.signer().stoppedBytes(t), p.b.snapshot(t)
					src, dst := epochRows(t, p.a.stores.retentions, exportEpochs), epochRows(t, p.b.store, importEpochs)
					total := p.b.pool.destinations.total
					switch why {
					case "expired grant":
						time.Sleep(11 * time.Second)
						require.NoError(t, ctx.Err())
						_, err = p.a.stores.retentions.migrationAuthority.Export(exp)
						require.Error(t, err)
						_, err = p.b.store.migrationAuthority.Import(imp)
						require.Error(t, err)
					case "deadline":
						time.Sleep(31 * time.Second)
					case "canceled context":
						cancel()
					}
					if when == "before admission" {
						a, err = p.a.settlement.AdmitExport(p.pin, p.booking.Target, out)
						require.ErrorIs(t, err, stream.ErrPeer)
						require.Zero(t, a)
						b, err = p.b.store.AdmitRetainedImport(p.reservation, in)
						require.ErrorIs(t, err, stream.ErrPeer)
						require.Zero(t, b)
					} else {
						_, err = a.Current()
						require.ErrorIs(t, err, stream.ErrPeer)
						_, err = b.Current()
						require.ErrorIs(t, err, stream.ErrPeer)
						_, refund := p.b.commands(t, p.booking)
						require.ErrorIs(t, p.a.settlement.AbortRetainedSource(p.a.abort(t, p.a.snapshot)), ErrTransferBusy)
						require.ErrorIs(t, p.b.store.AbortDestination(refund), ErrTransferBusy)
					}
					require.Equal(t, beforeA, p.signer().stoppedBytes(t))
					require.Equal(t, beforeB, p.b.snapshot(t))
					require.Equal(t, src, epochRows(t, p.a.stores.retentions, exportEpochs))
					require.Equal(t, dst, epochRows(t, p.b.store, importEpochs))
					require.Equal(t, total, p.b.pool.destinations.total)
				})
			})
		}
	}
}
