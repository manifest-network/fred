package shared

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

func (a *runningFixture) drain(t *testing.T, scope migration.Transfer) migration.DrainExport {
	t.Helper()
	cmd, err := a.verifier.VerifyDrainExport(a.signed(t, scope, migration.DrainExportPath))
	require.NoError(t, err)
	return cmd
}

func (b *destinationFixture) drain(t *testing.T, scope migration.Transfer) migration.DrainImport {
	t.Helper()
	cmd, err := b.verifier.VerifyDrainImport(b.signed(t, scope, migration.DrainImportPath))
	require.NoError(t, err)
	return cmd
}

func (p admissionPair) paired(t *testing.T) (PairedExport, PairedImport) {
	t.Helper()
	out, in := p.connect(t, p.scope)
	a, b := p.admit(t, out, in)
	return pairAdmitted(t, a, b)
}

func pairAdmitted(t *testing.T, a ExportAttempt, b ImportAttempt) (PairedExport, PairedImport) {
	t.Helper()
	type result struct {
		v   PairedExport
		err error
	}
	done := make(chan result, 1)
	go func() { v, err := a.Pair(t.Context()); done <- result{v, err} }()
	w, err := b.Pair(t.Context())
	v := <-done
	require.NoError(t, v.err)
	require.NoError(t, err)
	return v.v, w
}

func (p admissionPair) unchanged(t *testing.T) func() {
	t.Helper()
	beforeA, beforeB := p.signer().stoppedBytes(t), p.b.snapshot(t)
	src, dst := epochRows(t, p.a.stores.retentions, exportEpochs), epochRows(t, p.b.store, importEpochs)
	total := p.b.pool.destinations.total
	return func() {
		t.Helper()
		require.Equal(t, beforeA, p.signer().stoppedBytes(t))
		require.Equal(t, beforeB, p.b.snapshot(t))
		require.Equal(t, src, epochRows(t, p.a.stores.retentions, exportEpochs))
		require.Equal(t, dst, epochRows(t, p.b.store, importEpochs))
		require.Equal(t, total, p.b.pool.destinations.total)
		require.NoError(t, p.a.stores.retentions.Healthy())
		require.NoError(t, p.b.store.Healthy())
	}
}

func TestTransferDrainRevokesOnlyTheExactUnspentAdmission(t *testing.T) {
	p := newAdmissionPair(t)
	cmdA, cmdB := p.signer().drain(t, p.scope), p.b.drain(t, p.scope)
	check := p.unchanged(t)
	require.Error(t, p.a.settlement.DrainExport(p.pin, p.booking.Target, cmdA))
	require.Error(t, p.b.store.DrainRetainedImport(p.reservation, cmdB))
	check()

	x, y := p.paired(t)
	held := p.b.pool.destinations.total
	target := p.booking.Target
	check = p.unchanged(t)
	require.Error(t, p.a.settlement.DrainExport(p.pin, target, migration.DrainExport{}))
	require.Error(t, p.b.store.DrainRetainedImport(p.reservation, migration.DrainImport{}))
	foreign := newAdmissionPair(t)
	require.Error(t, p.a.settlement.DrainExport(foreign.pin, target, cmdA))
	require.Error(t, p.b.store.DrainRetainedImport(foreign.reservation, cmdB))
	otherA, err := foreign.a.verifier.VerifyDrainExport(p.signer().signed(t, p.scope, migration.DrainExportPath))
	require.NoError(t, err)
	otherB, err := foreign.b.verifier.VerifyDrainImport(p.b.signed(t, p.scope, migration.DrainImportPath))
	require.NoError(t, err)
	require.Error(t, p.a.settlement.DrainExport(p.pin, target, otherA))
	require.Error(t, p.b.store.DrainRetainedImport(p.reservation, otherB))
	require.Error(t, p.b.store.DrainBoundImport(BoundDestination{}, cmdB))
	for _, alter := range []func(*migration.Transfer){
		func(s *migration.Transfer) { s.Epoch++ },
		func(s *migration.Transfer) { s.Volume++ },
		func(s *migration.Transfer) { s.DestinationFence++ },
		func(s *migration.Transfer) { s.Source.SourceFence++ },
		func(s *migration.Transfer) { s.LayoutSHA256 = strings.Repeat("7", 64) },
	} {
		bad := p.scope
		alter(&bad)
		require.Error(t, p.a.settlement.DrainExport(p.pin, target, p.signer().drain(t, bad)))
		require.Error(t, p.b.store.DrainRetainedImport(p.reservation, p.b.drain(t, bad)))
	}
	check()

	// An acknowledgment at only one endpoint leaves the other busy.
	require.NoError(t, p.a.settlement.DrainExport(p.pin, target, cmdA))
	_, err = x.Current()
	require.ErrorIs(t, err, ErrTransferConflict)
	_, err = y.Current()
	require.NoError(t, err)
	_, abort := p.b.commands(t, p.booking)
	require.ErrorIs(t, p.b.store.AbortDestination(abort), ErrTransferBusy)
	done := make(chan error, 8)
	for range 4 {
		go func() { done <- p.a.settlement.DrainExport(p.pin, target, cmdA) }()
		go func() { done <- p.b.store.DrainRetainedImport(p.reservation, cmdB) }()
	}
	for range 8 {
		require.NoError(t, <-done)
	}
	_, err = y.Current()
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Equal(t, held, p.b.pool.destinations.total)

	q := p.reopen(t)
	check = q.unchanged(t)
	require.Error(t, q.a.settlement.DrainExport(q.pin, target, cmdA))
	require.Error(t, q.b.store.DrainRetainedImport(q.reservation, cmdB))
	cmdA, cmdB = q.signer().drain(t, q.scope), q.b.drain(t, q.scope)
	require.NoError(t, q.a.settlement.DrainExport(q.pin, target, cmdA))
	require.NoError(t, q.b.store.DrainRetainedImport(q.reservation, cmdB))
	require.NoError(t, q.a.settlement.RetireExport(q.pin, target, q.signer().retire(t, q.scope)))
	require.NoError(t, q.b.store.RetireRetainedImport(q.reservation, q.b.retire(t, q.scope)))
	out, in := q.connect(t, q.scope)
	_, err = q.a.settlement.AdmitExport(q.pin, target, out)
	require.Error(t, err)
	_, err = q.b.store.AdmitRetainedImport(q.reservation, in)
	require.Error(t, err)
	check()

	q.scope.Epoch++
	x, y = q.paired(t)
	check = q.unchanged(t)
	require.Error(t, q.a.settlement.DrainExport(q.pin, target, cmdA))
	require.Error(t, q.b.store.DrainRetainedImport(q.reservation, cmdB))
	_, err = x.Current()
	require.NoError(t, err)
	_, err = y.Current()
	require.NoError(t, err)
	check()

	// Lose all local receipts before reconciliation. Each host must be
	// able to establish an unspent claim from its journal alone.
	q = q.reopen(t)
	require.NoError(t, q.a.settlement.DrainExport(q.pin, target, q.signer().drain(t, q.scope)))
	require.NoError(t, q.b.store.DrainRetainedImport(q.reservation, q.b.drain(t, q.scope)))
	require.Equal(t, held, q.b.pool.destinations.total)
	_, abort = q.b.commands(t, q.booking)
	require.NoError(t, q.b.store.AbortDestination(abort))
	require.NoError(t, q.a.settlement.AbortRetainedSource(q.a.abort(t, q.a.snapshot)))
	require.Zero(t, q.b.pool.destinations.total)
	require.Empty(t, epochRows(t, q.a.stores.retentions, exportEpochs))
	require.Empty(t, epochRows(t, q.b.store, importEpochs))
	require.NoError(t, q.b.store.Healthy())
	require.NoError(t, q.a.stores.retentions.Healthy())
}

func TestTransferDrainRejectsSameEpochPhaseRollback(t *testing.T) {
	p := newAdmissionPair(t)
	x, y := p.paired(t)
	key := p.scope.Source.Intent.Key()
	a, b := p.a.stores.retentions, p.b.store
	src, dst := epochRows(t, a, exportEpochs)[key], epochRows(t, b, importEpochs)[key]
	require.NoError(t, p.a.settlement.DrainExport(p.pin, p.booking.Target, p.signer().drain(t, p.scope)))
	require.NoError(t, b.DrainRetainedImport(p.reservation, p.b.drain(t, p.scope)))
	require.NoError(t, a.Healthy())
	require.NoError(t, b.Healthy())
	replace := func(s *RetentionStore, j epochJournal, before string) {
		t.Helper()
		require.NotEmpty(t, before)
		require.NoError(t, s.update(func(tx *bolt.Tx) error {
			return tx.Bucket([]byte(j)).Put([]byte(key), []byte(before))
		}))
		require.ErrorIs(t, s.Healthy(), errInvalidCheckpoint)
	}
	replace(a, exportEpochs, src)
	replace(b, importEpochs, dst)
	_, err := x.Current()
	require.Error(t, err)
	_, err = y.Current()
	require.Error(t, err)
}

func TestTransferDrainSerializesWithAdmission(t *testing.T) {
	p := newAdmissionPair(t)
	held := p.b.pool.destinations.total
	for range 4 {
		out, in := p.connect(t, p.scope)
		send, receive := p.signer().drain(t, p.scope), p.b.drain(t, p.scope)
		start := make(chan struct{})
		done := make(chan error, 2)
		go func() { <-start; done <- p.a.settlement.DrainExport(p.pin, p.booking.Target, send) }()
		go func() { <-start; done <- p.b.store.DrainRetainedImport(p.reservation, receive) }()
		close(start)
		a, b := p.admit(t, out, in)
		for range 2 {
			if err := <-done; err != nil {
				require.ErrorIs(t, err, ErrTransferConflict)
			}
		}
		require.NoError(t, p.a.settlement.DrainExport(p.pin, p.booking.Target, send))
		require.NoError(t, p.b.store.DrainRetainedImport(p.reservation, receive))
		x, err := a.Pair(t.Context())
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, x)
		y, err := b.Pair(t.Context())
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, y)
		require.Equal(t, held, p.b.pool.destinations.total)
		require.NoError(t, p.a.stores.retentions.Healthy())
		require.NoError(t, p.b.store.Healthy())
		p.scope.Epoch++
	}
}

func TestTransferDrainRejectsInvalidInputs(t *testing.T) {
	p := newAdmissionPair(t)
	a, b := p.signer().drain(t, p.scope), p.b.drain(t, p.scope)
	require.Error(t, (*CloseSettlement)(nil).DrainExport(p.pin, p.booking.Target, a))
	require.Error(t, (*RetentionStore)(nil).DrainRetainedImport(p.reservation, b))
	require.Error(t, (*RetentionStore)(nil).DrainBoundImport(BoundDestination{}, b))
	require.Error(t, exportEpochs.requirePreviousWorker(epochCheckpoint{}, nil))
	require.Error(t, exportEpochs.requirePreviousWorker(epochCheckpoint{Phase: workerDrained}, nil))
	require.Error(t, exportEpochs.requirePreviousWorker(epochCheckpoint{Phase: workerDrained, Checksum: "changed"}, []byte("{}")))
	// Ordinary unused retirement has no admission to revoke.
	require.NoError(t, p.a.settlement.RetireExport(p.pin, p.booking.Target, p.signer().retire(t, p.scope)))
	require.NoError(t, p.b.store.RetireRetainedImport(p.reservation, p.b.retire(t, p.scope)))
	check := p.unchanged(t)
	require.Error(t, p.a.settlement.DrainExport(p.pin, p.booking.Target, a))
	require.Error(t, p.b.store.DrainRetainedImport(p.reservation, b))
	check()
}
