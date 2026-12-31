package shared

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
)

func (a *runningFixture) closeExports(t *testing.T, last migration.Transfer) migration.CloseExports {
	t.Helper()
	cmd, err := a.verifier.VerifyCloseExports(a.signed(t, last, migration.CloseExportsPath))
	require.NoError(t, err)
	return cmd
}

func TestTransferCloseExportsRequiresLastEpoch(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	f, pin, target, scope := newEpochSourceWithVolumes(t, 2)
	a := runningFixture{stores: f.stores, verifier: f.verifier}
	first := a.closeExports(t, scope)
	s := f.settlement
	absent, err := s.CloseExports(ctx, pin, target, first)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, absent)
	require.NoError(t, s.RetireExport(pin, target, a.retire(t, scope)))
	last := scope
	last.Epoch++
	last.Volume++
	require.NoError(t, s.RetireExport(pin, target, a.retire(t, last)))
	cmd := a.closeExports(t, last)
	journal := a.stoppedBytes(t)
	store := f.stores.retentions
	before := epochRows(t, store, exportEpochs)
	for _, alter := range []func(*migration.Transfer){
		func(v *migration.Transfer) { v.Epoch-- },
		func(v *migration.Transfer) { v.Volume-- },
		func(v *migration.Transfer) { v.Source.SourceFence++ },
		func(v *migration.Transfer) { v.Source.Generation++ },
		func(v *migration.Transfer) { v.DestinationFence++ },
		func(v *migration.Transfer) { v.LayoutSHA256 = strings.Repeat("e", 64) },
	} {
		wrong := last
		alter(&wrong)
		require.NotEqual(t, last, wrong)
		result, err := s.CloseExports(ctx, pin, target, a.closeExports(t, wrong))
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, result)
	}
	for _, bad := range []migration.CloseExports{{}, first} {
		denied, err := s.CloseExports(ctx, pin, target, bad)
		require.Error(t, err)
		require.Zero(t, denied)
	}
	unbounded, err := s.CloseExports(context.WithoutCancel(ctx), pin, target, cmd)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, unbounded)
	require.Equal(t, journal, a.stoppedBytes(t))
	require.Equal(t, before, epochRows(t, store, exportEpochs))
	var stale migrationSourceRecord
	require.NoError(t, store.view(func(tx *bolt.Tx) error {
		current, err := pin.exportOwner(tx)
		if err != nil {
			return err
		}
		stale = *current
		return nil
	}))
	closed, err := s.CloseExports(ctx, pin, target, cmd)
	require.NoError(t, err)
	require.Same(t, store, closed.closingStore)
	require.True(t, closed.ClosesTransfer(last))
	require.False(t, ClosedExportSet{}.ClosesTransfer(last))
	checkTerminalTransfer(t, last, closed.ClosesTransfer)
	require.True(t, validCheckpointDigest(closed.closingChecksum))
	after := epochRows(t, store, exportEpochs)
	require.NotEqual(t, before, after)
	require.Len(t, after, 1)
	again, err := s.CloseExports(ctx, pin, target, cmd)
	require.NoError(t, err)
	require.Equal(t, closed, again)
	next := last
	next.Epoch++
	require.ErrorIs(t, s.RetireExport(pin, target, a.retire(t, last)), ErrTransferConflict)
	require.ErrorIs(t, s.RetireExport(pin, target, a.retire(t, next)), ErrTransferConflict)
	_, err = s.InspectExport(pin, target, a.export(t, next))
	require.ErrorIs(t, err, ErrTransferConflict)
	// An earlier copy of the owner cannot overwrite the closure at the
	// journal sink, even with an otherwise legal next ordinal and epoch.
	stale.exportCheckpoint, err = stale.exportCheckpoint.retireUnused(next)
	require.NoError(t, err)
	err = store.update(func(tx *bolt.Tx) error { return writeMigrationSource(tx.Bucket(migrationSourcesBucket), stale) })
	require.ErrorIs(t, err, errInvalidCheckpoint)
	require.Equal(t, after, epochRows(t, store, exportEpochs))
	require.NoError(t, store.Healthy())

	f.reopen(t, time.Hour)
	a = runningFixture{stores: f.stores, verifier: f.verifier}
	fresh, err := f.settlement.PinRetainedSource(f.pin(t, f.snapshot))
	require.NoError(t, err)
	denied, err := f.settlement.CloseExports(ctx, fresh, target, cmd)
	require.Error(t, err)
	require.Zero(t, denied)
	current := a.closeExports(t, last)
	stalePin, err := f.settlement.CloseExports(ctx, pin, target, current)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, stalePin)
	replay, err := f.settlement.CloseExports(ctx, fresh, target, current)
	require.NoError(t, err)
	require.NotSame(t, closed.closingStore, replay.closingStore)
	require.True(t, replay.ClosesTransfer(last))
	require.False(t, replay.ClosesTransfer(scope))
	require.Equal(t, closed.closingChecksum, replay.closingChecksum)
	require.Equal(t, after, epochRows(t, f.stores.retentions, exportEpochs))
	_, err = f.settlement.InspectExport(fresh, target, a.export(t, next))
	require.ErrorIs(t, err, ErrTransferConflict)
	require.NoError(t, f.settlement.AbortRetainedSource(f.abort(t, f.snapshot)))
	aborted, err := f.settlement.CloseExports(ctx, fresh, target, current)
	require.Error(t, err)
	require.Zero(t, aborted)
	require.Empty(t, epochRows(t, f.stores.retentions, exportEpochs))
	require.NoError(t, f.stores.retentions.Healthy())
}

func TestTransferCloseExportsLostReply(t *testing.T) {
	for _, at := range []int{1, 2, 3} {
		f, pin, target, scope := newEpochSource(t)
		a := runningFixture{stores: f.stores, verifier: f.verifier}
		require.NoError(t, f.settlement.RetireExport(pin, target, a.retire(t, scope)))
		before := epochRows(t, f.stores.retentions, exportEpochs)
		cmd := a.closeExports(t, scope)
		ctx, stop := context.WithTimeout(t.Context(), time.Minute)
		d := &receiptDeadline{Context: ctx, remaining: at, cancel: stop}
		got, err := f.settlement.CloseExports(d, pin, target, cmd)
		stop()
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, got)
		require.Equal(t, at == 3, errors.Is(err, ErrExportClosureUnknown))
		observed := epochRows(t, f.stores.retentions, exportEpochs)
		if at < 3 {
			require.Equal(t, before, observed)
		} else {
			require.NotEqual(t, before, observed)
		}
		work, cancel := context.WithTimeout(t.Context(), time.Minute)
		value, err := f.settlement.CloseExports(work, pin, target, cmd)
		cancel()
		require.NoError(t, err)
		require.NotZero(t, value)
		if at == 3 {
			require.Equal(t, observed, epochRows(t, f.stores.retentions, exportEpochs))
		}
	}
}

func TestTransferCloseExportsCanceledReplay(t *testing.T) {
	f, pin, target, scope := newEpochSource(t)
	a := runningFixture{stores: f.stores, verifier: f.verifier}
	s := f.settlement
	require.NoError(t, s.RetireExport(pin, target, a.retire(t, scope)))
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	cmd := a.closeExports(t, scope)
	want, err := s.CloseExports(ctx, pin, target, cmd)
	require.NoError(t, err)
	require.NotZero(t, want)
	before := epochRows(t, f.stores.retentions, exportEpochs)
	for _, at := range []int{1, 2, 3} {
		replay, cancel := context.WithCancel(ctx)
		got, err := s.CloseExports(&receiptDeadline{Context: replay, remaining: at, cancel: cancel}, pin, target, cmd)
		cancel()
		require.Zero(t, got)
		require.ErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, ErrExportClosureUnknown)
		require.Equal(t, before, epochRows(t, f.stores.retentions, exportEpochs))
	}
	got, err := s.CloseExports(ctx, pin, target, cmd)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestTransferCloseExportsDelayedCommands(t *testing.T) {
	p := newAdmissionPair(t)
	s, target, a := p.a.settlement, p.booking.Target, p.signer()
	last := p.scope
	next := last
	next.Epoch++
	require.NoError(t, s.RetireExport(p.pin, target, a.retire(t, last)))
	// Authenticate both delayed channels before the close. The session
	// is still live when admission encounters the terminal checkpoint.
	current, _ := p.connect(t, last)
	future, _ := p.connect(t, next)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	closed, err := s.CloseExports(ctx, p.pin, target, a.closeExports(t, last))
	require.NoError(t, err)
	check := p.unchanged(t)
	for _, channel := range []stream.ExportSession{current, future} {
		attempt, err := s.AdmitExport(p.pin, target, channel)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, attempt)
	}
	for _, scope := range []migration.Transfer{last, next} {
		_, err := s.InspectExport(p.pin, target, a.export(t, scope))
		require.ErrorIs(t, err, ErrTransferConflict)
		require.ErrorIs(t, s.RetireExport(p.pin, target, a.retire(t, scope)), ErrTransferConflict)
		require.ErrorIs(t, s.DrainExport(p.pin, target, a.drain(t, scope)), ErrTransferConflict)
	}
	check()
	got, err := s.CloseExports(ctx, p.pin, target, a.closeExports(t, last))
	require.NoError(t, err)
	require.Equal(t, closed, got)
}

func TestTransferCloseExportsUnspent(t *testing.T) {
	p := newAdmissionPair(t)
	out, in := p.paired(t)
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	s := p.a.settlement
	cmd := p.signer().closeExports(t, p.scope)
	check := p.unchanged(t)
	early, err := s.CloseExports(ctx, p.pin, p.booking.Target, cmd)
	require.ErrorIs(t, err, ErrTransferBusy)
	require.Zero(t, early)
	check()
	require.NoError(t, s.DrainExport(p.pin, p.booking.Target, p.signer().drain(t, p.scope)))
	closed, err := s.CloseExports(ctx, p.pin, p.booking.Target, cmd)
	require.NoError(t, err)
	require.NotZero(t, closed)
	_, err = out.Current()
	require.ErrorIs(t, err, ErrTransferConflict)
	_, err = in.Current()
	require.NoError(t, err)
}

func TestTransferCloseExportsAfterProtectedClose(t *testing.T) {
	a := newRunningFixture(t, oneRunningSlot())
	spec := seedCloseSettlementRelease(t, a.stores, "exports")
	intent := a.observe(t, spec).Intent
	target := testEpochTarget(t, spec.ResourceProfiles)
	var err error
	intent.IntentSHA256, err = target.Digest()
	require.NoError(t, err)
	current, err := a.settlement.ObserveRunningSource(intent)
	require.NoError(t, err)
	binding := a.stopRunningForTest(t, current, true, false)
	stopped, err := a.settlement.ObserveStoppedSource(binding)
	require.NoError(t, err)
	pin, err := a.settlement.BindStoppedSource(a.bindStopped(t, stopped))
	require.NoError(t, err)
	protected, err := stopped.Protected()
	require.NoError(t, err)
	last := transferExample(protected, binding.DestinationFence)
	require.NoError(t, a.settlement.RetireExport(pin, target, a.retire(t, last)))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	got, err := a.settlement.CloseExports(ctx, pin, target, a.closeExports(t, last))
	require.NoError(t, err)
	require.NotZero(t, got)
	a.reopen(t, RunningSourceConfig{})
	fresh, err := a.settlement.BindStoppedSource(a.bindStopped(t, stopped))
	require.NoError(t, err)
	replay, err := a.settlement.CloseExports(ctx, fresh, target, a.closeExports(t, last))
	require.NoError(t, err)
	require.Equal(t, got.closingChecksum, replay.closingChecksum)
	require.NoError(t, a.settlement.AbortRunningSource(a.abort(t, current)))
	require.Empty(t, epochRows(t, a.stores.retentions, exportEpochs))
	require.NoError(t, a.stores.retentions.Healthy())
}

func TestTransferCloseExportsRacesNextEpoch(t *testing.T) {
	f, pin, target, last := newEpochSource(t)
	a := runningFixture{stores: f.stores, verifier: f.verifier}
	s := f.settlement
	require.NoError(t, s.RetireExport(pin, target, a.retire(t, last)))
	next := last
	next.Epoch++
	closeCmd, advanceCmd := a.closeExports(t, last), a.retire(t, next)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	start := make(chan struct{})
	advanced := make(chan error, 1)
	go func() {
		<-start
		advanced <- s.RetireExport(pin, target, advanceCmd)
	}()
	close(start)
	result, closeErr := s.CloseExports(ctx, pin, target, closeCmd)
	advanceErr := <-advanced
	if closeErr == nil {
		require.ErrorIs(t, advanceErr, ErrTransferConflict)
		require.True(t, result.ClosesTransfer(last))
	} else {
		require.ErrorIs(t, closeErr, ErrTransferConflict)
		require.Zero(t, result)
		require.NoError(t, advanceErr)
		last = next
	}
	replay, err := s.CloseExports(ctx, pin, target, a.closeExports(t, last))
	require.NoError(t, err)
	require.True(t, replay.ClosesTransfer(last))
	last.Epoch++
	require.ErrorIs(t, s.RetireExport(pin, target, a.retire(t, last)), ErrTransferConflict)
	require.NoError(t, f.stores.retentions.Healthy())
}

func TestTransferCloseExportsRejectsStaleWrites(t *testing.T) {
	f, pin, target, last := newEpochSource(t)
	a := runningFixture{stores: f.stores, verifier: f.verifier}
	s := f.settlement
	store := f.stores.retentions
	require.NoError(t, s.RetireExport(pin, target, a.retire(t, last)))
	var prior migrationSourceRecord
	require.NoError(t, store.view(func(tx *bolt.Tx) error {
		r, err := pin.exportOwner(tx)
		if err == nil {
			prior = *r
		}
		return err
	}))
	before := epochRows(t, store, exportEpochs)
	write := func(r migrationSourceRecord) error {
		return store.update(func(tx *bolt.Tx) error {
			return writeMigrationSource(tx.Bucket(migrationSourcesBucket), r)
		})
	}
	for _, alter := range []func(*epochCheckpoint){
		func(e *epochCheckpoint) { e.Epoch++ },
		func(e *epochCheckpoint) { e.Volume++ },
		func(e *epochCheckpoint) { e.Checksum = strings.Repeat("a", 64) },
		func(e *epochCheckpoint) { e.DomainSHA256 = strings.Repeat("b", 64) },
	} {
		stale := prior
		stale.exportCheckpoint.Phase = workerExportClosed
		alter(&stale.exportCheckpoint)
		require.ErrorIs(t, write(stale), errInvalidCheckpoint)
		require.Equal(t, before, epochRows(t, store, exportEpochs))
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := a.closeExports(t, last)
	closed, err := s.CloseExports(ctx, pin, target, cmd)
	require.NoError(t, err)
	after := epochRows(t, store, exportEpochs)
	require.NotEqual(t, before, after)
	// A cancellation computed from the old, equally settled row is stale.
	// It cannot delete the closed checkpoint without observing it first.
	prior.Phase = sourceRecoverable
	require.ErrorIs(t, write(prior), errInvalidCheckpoint)
	require.Equal(t, after, epochRows(t, store, exportEpochs))
	replay, err := s.CloseExports(ctx, pin, target, cmd)
	require.NoError(t, err)
	require.Equal(t, closed, replay)

	// Both rows have the same epoch. The owner commitment must reject
	// substitution of the older, individually valid checkpoint.
	key := last.Source.Intent.Key()
	require.NoError(t, store.update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte(exportEpochs)).Put([]byte(key), []byte(before[key]))
	}))
	denied, err := s.CloseExports(ctx, pin, target, cmd)
	require.ErrorIs(t, err, errInvalidCheckpoint)
	require.Zero(t, denied)
	require.ErrorIs(t, s.AbortRetainedSource(f.abort(t, f.snapshot)), errInvalidCheckpoint)
	require.ErrorIs(t, store.Healthy(), errInvalidCheckpoint)
	require.NoError(t, store.Close())
	reopened, err := OpenIdentityBoundRetentionStore(RetentionStoreConfig{DBPath: f.stores.retentionPath}, f.stores.storage, f.stores.gate)
	require.ErrorIs(t, err, errInvalidCheckpoint)
	require.Nil(t, reopened)
}
