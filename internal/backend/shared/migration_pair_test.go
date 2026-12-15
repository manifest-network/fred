package shared

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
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
