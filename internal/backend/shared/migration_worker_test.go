package shared

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
)

func TestTransferWorkerRequiresLiveLock(t *testing.T) {
	p := newAdmissionPair(t)
	x, y := p.paired(t)
	check := p.unchanged(t)
	var g workerGuard
	calls := 0
	err := withinWorkerDomain(t.Context(), worker.Domain{}, p.scope.Source.Intent.Source, worker.Device{}, func(workerGuard) error {
		calls++
		return nil
	})
	require.ErrorIs(t, err, worker.ErrDomain)
	require.Zero(t, calls)
	for _, bad := range []PairedExport{{}, x} {
		none, err := g.claimExport(bad)
		require.Error(t, err)
		require.Zero(t, none)
	}
	for _, bad := range []PairedImport{{}, y} {
		none, err := g.claimImport(bad)
		require.Error(t, err)
		require.Zero(t, none)
	}
	_, err = g.claimExport(x)
	require.ErrorIs(t, err, worker.ErrDomain)
	_, err = g.claimImport(y)
	require.ErrorIs(t, err, worker.ErrDomain)
	_, err = x.Current()
	require.NoError(t, err)
	_, err = y.Current()
	require.NoError(t, err)
	check()
	for _, a := range []any{exportLaunch{}, importLaunch{}} {
		for _, b := range []any{exportLaunch{}, importLaunch{}, worker.Idle{}, workerGuard{}, x, y} {
			if reflect.TypeOf(a) != reflect.TypeOf(b) {
				require.False(t, reflect.TypeOf(a).ConvertibleTo(reflect.TypeOf(b)))
			}
		}
		raw, err := json.Marshal(a)
		require.NoError(t, err)
		require.JSONEq(t, "{}", string(raw))
	}
}

// Crash fixtures enter the journal below the kernel boundary. They do
// not forge a live slot or mint an exportLaunch/importLaunch. Test the
// kernel's process visibility separately in the worker integration suite.
func (p admissionPair) editExportForTest(t *testing.T, change func(epochCheckpoint) (epochCheckpoint, error)) error {
	t.Helper()
	s := p.a.settlement
	unlock := s.lockMigrationSource(p.scope.Source.Intent.SourceLease)
	defer unlock()
	return p.a.stores.retentions.update(func(tx *bolt.Tx) error {
		current, err := p.pin.exportOwner(tx)
		if err != nil {
			return err
		}
		current.exportCheckpoint, err = change(current.exportCheckpoint)
		if err != nil {
			return err
		}
		return writeMigrationSource(tx.Bucket(migrationSourcesBucket), *current)
	})
}

func (p admissionPair) editImportForTest(t *testing.T, change func(epochCheckpoint) (epochCheckpoint, error)) error {
	t.Helper()
	s := p.b.store
	return s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		r, err := s.importOwner(tx, s, p.scope.Source.Intent.Key(), p.reservation.Fence())
		if err != nil {
			return nil, err
		}
		r.importCheckpoint, err = change(r.importCheckpoint)
		return r, err
	})
}

func TestTransferWorkerClaimSurvivesReopenAndCannotRefundDirtyStage(t *testing.T) {
	p := newAdmissionPair(t)
	x, y := p.paired(t)
	groupA, groupB := strings.Repeat("7", 64), strings.Repeat("8", 64)
	held := p.b.pool.destinations.total
	claimA := func(e epochCheckpoint) (epochCheckpoint, error) { return e.spendLaunch(p.scope, groupA) }
	claimB := func(e epochCheckpoint) (epochCheckpoint, error) { return e.spendLaunch(p.scope, groupB) }
	require.NoError(t, p.editExportForTest(t, claimA))
	require.NoError(t, p.editImportForTest(t, claimB))
	_, err := x.Current()
	require.ErrorIs(t, err, ErrTransferConflict)
	_, err = y.Current()
	require.ErrorIs(t, err, ErrTransferConflict)

	for range 2 {
		check := p.unchanged(t)
		// Neither a replayed claim nor an admission-only drain can spend
		// or discharge a possible launch, including after a restart.
		require.Error(t, p.editExportForTest(t, claimA))
		require.Error(t, p.editImportForTest(t, claimB))
		require.ErrorIs(t, p.a.settlement.DrainExport(p.pin, p.booking.Target, p.signer().drain(t, p.scope)), ErrTransferBusy)
		require.ErrorIs(t, p.b.store.DrainRetainedImport(p.reservation, p.b.drain(t, p.scope)), ErrTransferBusy)
		require.ErrorIs(t, p.a.settlement.AbortRetainedSource(p.a.abort(t, p.a.snapshot)), ErrTransferBusy)
		_, refund := p.b.commands(t, p.booking)
		require.ErrorIs(t, p.b.store.AbortDestination(refund), ErrTransferBusy)
		require.ErrorIs(t, p.editExportForTest(t, func(e epochCheckpoint) (epochCheckpoint, error) { return exportEpochs.afterWorker(e, groupB) }), ErrTransferBusy)
		require.ErrorIs(t, p.editImportForTest(t, func(e epochCheckpoint) (epochCheckpoint, error) { return importEpochs.afterWorker(e, groupA) }), ErrTransferBusy)
		check()
		p = p.reopen(t)
	}

	require.NoError(t, p.editExportForTest(t, func(e epochCheckpoint) (epochCheckpoint, error) { return exportEpochs.afterWorker(e, groupA) }))
	require.NoError(t, p.editImportForTest(t, func(e epochCheckpoint) (epochCheckpoint, error) { return importEpochs.afterWorker(e, groupB) }))
	p = p.reopen(t)
	check := p.unchanged(t)
	require.NoError(t, p.a.settlement.DrainExport(p.pin, p.booking.Target, p.signer().drain(t, p.scope)))
	require.NoError(t, p.b.store.DrainRetainedImport(p.reservation, p.b.drain(t, p.scope)))
	require.NoError(t, p.a.settlement.RetireExport(p.pin, p.booking.Target, p.signer().retire(t, p.scope)))
	require.ErrorIs(t, p.b.store.RetireRetainedImport(p.reservation, p.b.retire(t, p.scope)), ErrTransferBusy)
	_, refund := p.b.commands(t, p.booking)
	require.ErrorIs(t, p.b.store.AbortDestination(refund), ErrTransferBusy)
	next := p.scope
	next.Epoch++
	_, err = p.a.settlement.InspectExport(p.pin, p.booking.Target, p.signer().export(t, next))
	require.NoError(t, err)
	_, err = p.b.store.InspectRetainedImport(p.reservation, p.b.receive(t, next))
	require.ErrorIs(t, err, ErrTransferBusy)
	require.Equal(t, held, p.b.pool.destinations.total)
	check()
}

func TestTransferWorkerTransitionsRequireExactPriorBytes(t *testing.T) {
	p := newAdmissionPair(t)
	p.paired(t)
	stamp := strings.Repeat("a", 64)
	check := p.unchanged(t)
	for _, bad := range []string{"", "123", strings.Repeat("A", 64), strings.Repeat("0", 64), strings.Repeat("g", 64)} {
		require.Error(t, p.editExportForTest(t, func(e epochCheckpoint) (epochCheckpoint, error) { return e.spendLaunch(p.scope, bad) }))
	}
	for _, change := range []func(*epochCheckpoint){
		func(e *epochCheckpoint) { e.Checksum = strings.Repeat("1", 64) },
		func(e *epochCheckpoint) { e.Volume++ },
		func(e *epochCheckpoint) { e.Epoch++ },
		func(e *epochCheckpoint) { e.SetSHA256 = strings.Repeat("2", 64) },
		func(e *epochCheckpoint) { e.Phase = workerDirty },
		func(e *epochCheckpoint) { e.Phase = workerDrained },
		func(e *epochCheckpoint) { e.Phase = workerUnused },
		func(e *epochCheckpoint) { e.Phase = "other" },
	} {
		corrupt := func(e epochCheckpoint) (epochCheckpoint, error) {
			n, err := e.spendLaunch(p.scope, stamp)
			change(&n)
			return n, err
		}
		require.ErrorIs(t, p.editExportForTest(t, corrupt), errInvalidCheckpoint)
		require.ErrorIs(t, p.editImportForTest(t, corrupt), errInvalidCheckpoint)
	}
	check()
}

func TestTransferWorkerSameEpochRollbackIsNotAnUnspentAdmission(t *testing.T) {
	p := newAdmissionPair(t)
	p.paired(t)
	key := p.scope.Source.Intent.Key()
	a, b := p.a.stores.retentions, p.b.store
	src, dst := epochRows(t, a, exportEpochs)[key], epochRows(t, b, importEpochs)[key]
	spend := func(e epochCheckpoint) (epochCheckpoint, error) {
		return e.spendLaunch(p.scope, strings.Repeat("3", 64))
	}
	require.NoError(t, p.editExportForTest(t, spend))
	require.NoError(t, p.editImportForTest(t, spend))
	for store, j := range map[*RetentionStore]epochJournal{a: exportEpochs, b: importEpochs} {
		before := src
		if store == b {
			before = dst
		}
		require.NotEmpty(t, before)
		require.NoError(t, store.Healthy())
		require.NoError(t, store.update(func(tx *bolt.Tx) error {
			return tx.Bucket([]byte(j)).Put([]byte(key), []byte(before))
		}))
		require.ErrorIs(t, store.Healthy(), errInvalidCheckpoint)
	}
	require.Error(t, p.a.settlement.DrainExport(p.pin, p.booking.Target, p.signer().drain(t, p.scope)))
	require.Error(t, p.b.store.DrainRetainedImport(p.reservation, p.b.drain(t, p.scope)))
}

func TestTransferWorkerBoundImportRemainsChargedAfterReopen(t *testing.T) {
	a := newRunningFixture(t, oneRunningSlot())
	b := newDestinationFixture(t, testDestinationConfig())
	r := b.liveRequest(t)
	r.Origin.Source.Intent.Source.StorageID = a.stores.storage.ID().String()
	hold, _ := b.liveCommands(t, r)
	waiting, err := b.store.ReserveRunningDestination(hold)
	require.NoError(t, err)
	stop := destinationStopForTest(r, waiting.Fence())
	bound, err := b.store.BindRunningDestination(waiting, b.bind(t, stop))
	require.NoError(t, err)
	src, err := stop.Protected()
	require.NoError(t, err)
	scope := transferExample(src, waiting.Fence())
	peers := linkTestPeers(t, src.Intent, a.stores.retentions.migrationAuthority, b.store.migrationAuthority)
	_, in := peers.connect(t, t.Context(), a.export(t, scope), b.receive(t, scope))
	_, err = b.store.AdmitBoundImport(bound, in)
	require.NoError(t, err)
	held := b.pool.destinations.total
	stamp := strings.Repeat("4", 64)
	edit := func(change func(epochCheckpoint) (epochCheckpoint, error)) error {
		return b.store.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
			r := bound.boundReservation
			record, err := b.store.importOwner(tx, r.issuer, r.liveBookingKey, r.liveBookingFence)
			if err != nil {
				return nil, err
			}
			record.importCheckpoint, err = change(record.importCheckpoint)
			return record, err
		})
	}
	require.NoError(t, edit(func(e epochCheckpoint) (epochCheckpoint, error) { return e.spendLaunch(scope, stamp) }))
	for _, phase := range []workerPhase{workerClaimed, workerDirty} {
		stale := bound
		b.reopen(t, testDestinationConfig())
		hold, refund := b.liveCommands(t, r)
		waiting, err = b.store.ReserveRunningDestination(hold)
		require.NoError(t, err)
		bound, err = b.store.BindRunningDestination(waiting, b.bind(t, stop))
		require.NoError(t, err)
		before := b.snapshot(t)
		rows := epochRows(t, b.store, importEpochs)
		require.Error(t, b.store.DrainBoundImport(stale, b.drain(t, scope)))
		err = b.store.DrainBoundImport(bound, b.drain(t, scope))
		if phase == workerClaimed {
			require.ErrorIs(t, err, ErrTransferBusy)
		} else {
			require.NoError(t, err)
		}
		require.ErrorIs(t, b.store.RetireBoundImport(bound, b.retire(t, scope)), ErrTransferBusy)
		require.ErrorIs(t, b.store.AbortRunningDestination(refund), ErrTransferBusy)
		require.Equal(t, held, b.pool.destinations.total)
		require.Equal(t, before, b.snapshot(t))
		require.Equal(t, rows, epochRows(t, b.store, importEpochs))
		require.NoError(t, b.store.Healthy())
		if phase == workerClaimed {
			require.NoError(t, edit(func(e epochCheckpoint) (epochCheckpoint, error) { return importEpochs.afterWorker(e, stamp) }))
		}
	}
}
