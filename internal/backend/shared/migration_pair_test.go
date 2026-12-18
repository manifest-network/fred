package shared

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/transfertest"
	"github.com/manifest-network/fred/internal/migration"
)

func (p admissionPair) admit(t *testing.T, out stream.ExportSession, in stream.ImportSession) (ExportAttempt, ImportAttempt) {
	t.Helper()
	sender, err := p.a.settlement.AdmitExport(p.pin, p.booking.Target, out)
	require.NoError(t, err)
	receiver, err := p.b.store.AdmitRetainedImport(p.reservation, in)
	require.NoError(t, err)
	return sender, receiver
}

func TestTransferPairRequiresBothAdmissionsOnOneChannel(t *testing.T) {
	p := newAdmissionPair(t)
	out1, _ := p.connect(t, p.scope)
	_, in2 := p.connect(t, p.scope)
	a, b := p.admit(t, out1, in2)
	beforeA, beforeB := p.signer().stoppedBytes(t), p.b.snapshot(t)
	aRows, bRows := epochRows(t, p.a.stores.retentions, exportEpochs), epochRows(t, p.b.store, importEpochs)
	held := p.b.pool.destinations.total
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	type answer struct {
		v   PairedExport
		err error
	}
	ch := make(chan answer, 1)
	go func() { v, err := a.Pair(ctx); ch <- answer{v, err} }()
	w, err := b.Pair(ctx)
	other := <-ch
	require.Error(t, err)
	require.Zero(t, w)
	require.Error(t, other.err)
	require.Zero(t, other.v)
	_, err = a.Current()
	require.Error(t, err)
	_, err = b.Current()
	require.Error(t, err)
	_, refund := p.b.commands(t, p.booking)
	require.ErrorIs(t, p.a.settlement.AbortRetainedSource(p.a.abort(t, p.a.snapshot)), ErrTransferBusy)
	require.ErrorIs(t, p.b.store.AbortDestination(refund), ErrTransferBusy)
	require.Equal(t, beforeA, p.signer().stoppedBytes(t))
	require.Equal(t, beforeB, p.b.snapshot(t))
	require.Equal(t, aRows, epochRows(t, p.a.stores.retentions, exportEpochs))
	require.Equal(t, bRows, epochRows(t, p.b.store, importEpochs))
	require.Equal(t, held, p.b.pool.destinations.total)
}

func TestTransferPairReceiptsAreOpaqueAndCannotBeReused(t *testing.T) {
	for _, x := range []any{PairedExport{}, PairedImport{}} {
		for _, y := range []any{PairedExport{}, PairedImport{}, ExportAttempt{}, ImportAttempt{}, migration.Transfer{}, stream.SenderLink{}, stream.ReceiverLink{}} {
			if reflect.TypeOf(x) != reflect.TypeOf(y) {
				require.False(t, reflect.TypeOf(y).ConvertibleTo(reflect.TypeOf(x)))
			}
		}
	}
	ctx := t.Context()
	x, err := (ExportAttempt{}).Pair(ctx)
	require.Error(t, err)
	_, err = x.Current()
	require.Error(t, err)
	y, err := (ImportAttempt{}).Pair(ctx)
	require.Error(t, err)
	_, err = y.Current()
	require.Error(t, err)

	p := newAdmissionPair(t)
	out, in := p.connect(t, p.scope)
	a, b := p.admit(t, out, in)
	pre, cancel := context.WithCancel(ctx)
	cancel()
	_, err = a.Pair(pre)
	require.Error(t, err)
	_, err = b.Pair(pre)
	require.Error(t, err)

	// Copies race on the same connection. A losing caller must never
	// close or reset the deadline of the winning pair.
	type fromA struct {
		v   PairedExport
		err error
	}
	type fromB struct {
		v   PairedImport
		err error
	}
	const copies = 6
	answersA, answersB := make(chan fromA, copies), make(chan fromB, copies)
	start := make(chan struct{})
	wait, done := context.WithCancel(ctx)
	defer done()
	for range copies {
		go func() { <-start; v, err := a.Pair(wait); answersA <- fromA{v, err} }()
		go func() { <-start; v, err := b.Pair(wait); answersB <- fromB{v, err} }()
	}
	close(start)
	for range copies {
		l, r := <-answersA, <-answersB
		if l.err == nil {
			require.Zero(t, x)
			x = l.v
		} else {
			require.ErrorIs(t, l.err, stream.ErrPair)
			require.Zero(t, l.v)
		}
		if r.err == nil {
			require.Zero(t, y)
			y = r.v
		} else {
			require.ErrorIs(t, r.err, stream.ErrPair)
			require.Zero(t, r.v)
		}
	}
	done()
	for _, v := range []any{x, y} {
		raw, err := json.Marshal(v)
		require.NoError(t, err)
		require.JSONEq(t, "{}", string(raw))
	}
	got, err := x.Current()
	require.NoError(t, err)
	require.Equal(t, p.scope, got)
	got, err = y.Current()
	require.NoError(t, err)
	require.Equal(t, p.scope, got)

	// Mixing opaque links from another admission must also fail closed.
	q := newAdmissionPair(t)
	otherOut, otherIn := q.connect(t, q.scope)
	foreignA, foreignB := q.admit(t, otherOut, otherIn)
	_, err = (PairedExport{exportAttemptReceipt: foreignA, senderLink: x.senderLink}).Current()
	require.ErrorIs(t, err, ErrTransferConflict)
	_, err = (PairedImport{importAttemptReceipt: foreignB, receiverLink: y.receiverLink}).Current()
	require.ErrorIs(t, err, ErrTransferConflict)
	require.NoError(t, out.Close())
	_, err = x.Current()
	require.Error(t, err)
	p = p.reopen(t)
	_, err = y.Current()
	require.Error(t, err)
	require.ErrorIs(t, p.b.store.RetireRetainedImport(p.reservation, p.b.retire(t, p.scope)), ErrTransferBusy)
}

// startPair reads the context deadline after admission and before waiting
// for the other end. Hold the peer until the checkpoint has changed.
type pairingContext struct {
	context.Context
	once    sync.Once
	entered chan struct{}
}

func (c *pairingContext) Deadline() (time.Time, bool) {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Deadline()
}

func TestTransferPairRejectsCustodyLossDuringExchange(t *testing.T) {
	for _, from := range []bool{true, false} {
		name := "destination"
		if from {
			name = "source"
		}
		t.Run(name, func(t *testing.T) {
			p := newAdmissionPair(t)
			out, in := p.connect(t, p.scope)
			a, b := p.admit(t, out, in)
			store, j := p.b.store, importEpochs
			if from {
				store, j = p.a.stores.retentions, exportEpochs
			}
			beforeA, beforeB := p.signer().stoppedBytes(t), p.b.snapshot(t)
			held := p.b.pool.destinations.total
			ctx := &pairingContext{Context: t.Context(), entered: make(chan struct{})}
			type answer struct {
				sender   PairedExport
				receiver PairedImport
				err      error
			}
			ch := make(chan answer, 1)
			go func() {
				if from {
					x, err := a.Pair(ctx)
					ch <- answer{sender: x, err: err}
				} else {
					y, err := b.Pair(ctx)
					ch <- answer{receiver: y, err: err}
				}
			}()
			select {
			case <-ctx.entered:
			case <-time.After(3 * time.Second):
				t.Fatal("never reached exchange")
			}
			key := p.scope.Source.Intent.Key()
			var altered epochCheckpoint
			require.NoError(t, json.Unmarshal([]byte(epochRows(t, store, j)[key]), &altered))
			altered.Epoch++
			corrupt, err := json.Marshal(altered)
			require.NoError(t, err)
			require.NoError(t, store.update(func(tx *bolt.Tx) error {
				return tx.Bucket([]byte(j)).Put([]byte(key), corrupt)
			}))
			if from {
				_, err := b.Pair(t.Context())
				require.NoError(t, err)
			} else {
				_, err := a.Pair(t.Context())
				require.NoError(t, err)
			}
			result := <-ch
			require.ErrorIs(t, result.err, errInvalidCheckpoint)
			require.Zero(t, result.sender)
			require.Zero(t, result.receiver)
			if from {
				_, err = stream.ConfirmExport(out, p.a.stores.retentions.migrationAuthority)
			} else {
				_, err = stream.ConfirmImport(in, p.b.store.migrationAuthority)
			}
			require.ErrorIs(t, err, stream.ErrPeer)
			require.Equal(t, string(corrupt), epochRows(t, store, j)[key])
			require.Equal(t, beforeA, p.signer().stoppedBytes(t))
			require.Equal(t, beforeB, p.b.snapshot(t))
			require.Equal(t, held, p.b.pool.destinations.total)
		})
	}
}

// A transparent loopback relay drops the next encrypted server write
// after the initial exchange. Both endpoints still verify the real peer
// and the same transfer. No test hook can construct a paired receipt.
type replyRelay struct {
	dst  *net.TCPConn
	drop <-chan struct{}
}

func (r replyRelay) Write(data []byte) (int, error) {
	select {
	case <-r.drop:
		return 0, io.ErrClosedPipe
	default:
		return r.dst.Write(data)
	}
}

func TestTransferPairLostReplyKeepsBothHolds(t *testing.T) {
	p := newAdmissionPair(t)
	upstream := p.peers.Listener.Addr().(*net.TCPAddr)
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer ln.Close()
	intent := p.scope.Source.Intent
	route := stream.Route{Source: intent.Source, Destination: intent.Destination, SourceAddress: upstream.AddrPort()}
	cert, certB := transfertest.Credentials(t, route)
	traffic, err := stream.NewTrafficBudget(1 << 20)
	require.NoError(t, err)
	limits := stream.Limits{Concurrent: 1, Handshake: 5 * time.Second, Lifetime: time.Minute, PayloadBytes: 1 << 20, Traffic: traffic}
	p.peers.Source, err = stream.NewSource(p.a.stores.retentions.migrationAuthority, route, cert, limits)
	require.NoError(t, err)
	route.SourceAddress = ln.Addr().(*net.TCPAddr).AddrPort()
	p.peers.Destination, err = stream.NewDestination(p.b.store.migrationAuthority, route, certB, limits)
	require.NoError(t, err)
	drop := make(chan struct{})
	relayed := make(chan error, 1)
	go func() {
		front, err := ln.AcceptTCP()
		if err != nil {
			relayed <- err
			return
		}
		defer front.Close()
		back, err := net.DialTCP("tcp4", nil, upstream)
		if err != nil {
			relayed <- err
			return
		}
		defer back.Close()
		done := make(chan struct{})
		go func() { _, _ = io.Copy(back, front); close(done) }()
		_, err = io.Copy(replyRelay{front, drop}, back)
		_ = front.Close()
		_ = back.Close()
		<-done
		relayed <- err
	}()
	out, in := p.connect(t, p.scope)
	a, b := p.admit(t, out, in)
	beforeA, beforeB := p.signer().stoppedBytes(t), p.b.snapshot(t)
	aRows, bRows := epochRows(t, p.a.stores.retentions, exportEpochs), epochRows(t, p.b.store, importEpochs)
	held := p.b.pool.destinations.total
	close(drop)
	type answer struct {
		sender PairedExport
		err    error
	}
	ch := make(chan answer, 1)
	go func() { x, err := a.Pair(t.Context()); ch <- answer{x, err} }()
	y, err := b.Pair(t.Context())
	require.ErrorIs(t, err, stream.ErrPair)
	require.Zero(t, y)
	result := <-ch
	require.NoError(t, result.err)
	got, err := result.sender.Current()
	require.NoError(t, err)
	require.Equal(t, p.scope, got)
	require.ErrorIs(t, <-relayed, io.ErrClosedPipe)
	_, refund := p.b.commands(t, p.booking)
	require.ErrorIs(t, p.a.settlement.AbortRetainedSource(p.a.abort(t, p.a.snapshot)), ErrTransferBusy)
	require.ErrorIs(t, p.b.store.AbortDestination(refund), ErrTransferBusy)
	require.Equal(t, beforeA, p.signer().stoppedBytes(t))
	require.Equal(t, beforeB, p.b.snapshot(t))
	require.Equal(t, aRows, epochRows(t, p.a.stores.retentions, exportEpochs))
	require.Equal(t, bRows, epochRows(t, p.b.store, importEpochs))
	require.Equal(t, held, p.b.pool.destinations.total)
}
