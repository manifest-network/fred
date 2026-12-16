package shared

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
)

func (a *runningFixture) retire(t *testing.T, scope migration.Transfer) migration.RetireExport {
	t.Helper()
	c, err := a.verifier.VerifyRetireExport(a.signed(t, scope, migration.RetireExportPath))
	require.NoError(t, err)
	return c
}

func (b *destinationFixture) retire(t *testing.T, scope migration.Transfer) migration.RetireImport {
	t.Helper()
	c, err := b.verifier.VerifyRetireImport(b.signed(t, scope, migration.RetireImportPath))
	require.NoError(t, err)
	return c
}

func epochRows(t *testing.T, s *RetentionStore, j epochJournal) map[string]string {
	t.Helper()
	rows := map[string]string{}
	require.NoError(t, s.view(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(j))
		if b == nil {
			return nil
		}
		return b.ForEach(func(k, v []byte) error {
			rows[string(k)] = string(v)
			return nil
		})
	}))
	return rows
}

func testEpochTarget(t *testing.T, profiles []SKUResourceSnapshot) migration.Target {
	t.Helper()
	raw, err := json.Marshal(profiles)
	require.NoError(t, err)
	return migration.Target{
		Items:          []backend.LeaseItem{{ServiceName: "app", SKU: "larger", Quantity: 1}},
		PolicyRevision: 1, SourceProfilesSHA256: sourceDigest(raw), DestinationQuoteSHA256: strings.Repeat("d", 64),
	}
}

func newEpochSource(t *testing.T) (*sourceFixture, RetainedSourcePin, migration.Target, migration.Transfer) {
	t.Helper()
	return newEpochSourceWithVolumes(t, 1)
}

func newEpochSourceWithVolumes(t *testing.T, quantity int) (*sourceFixture, RetainedSourcePin, migration.Target, migration.Transfer) {
	t.Helper()
	a := sourceVolumesFixtureForTest(t, true, quantity)
	row, err := a.stores.retentions.Get(a.snapshot.Intent.SourceLease)
	require.NoError(t, err)
	target := testEpochTarget(t, row.ResourceProfiles)
	target.Items[0].Quantity = quantity
	a.snapshot.Intent.IntentSHA256, err = target.Digest()
	require.NoError(t, err)
	pin, err := a.settlement.PinRetainedSource(a.pin(t, a.snapshot))
	require.NoError(t, err)
	protected, err := a.settlement.ObserveExportSource(pin, target)
	require.NoError(t, err)
	return a, pin, target, transferExample(protected, 7)
}

func newEpochDestination(t *testing.T) (*destinationFixture, migration.DestinationRequest, DestinationReservation, migration.Transfer) {
	t.Helper()
	b := newDestinationFixture(t, testDestinationConfig())
	r := b.request(t)
	reserve, _ := b.commands(t, r)
	receipt, err := b.store.ReserveDestination(reserve)
	require.NoError(t, err)
	source, err := r.Source.Protected(5, strings.Repeat("b", 64))
	require.NoError(t, err)
	return b, r, receipt, transferExample(source, receipt.Fence())
}

func TestTransferRetireExportBeforeGrant(t *testing.T) {
	f, pin, target, scope := newEpochSource(t)
	a := runningFixture{stores: f.stores, verifier: f.verifier}
	key := scope.Source.Intent.Key()
	first := a.retire(t, scope)
	before := a.stoppedBytes(t)
	noChange := func() {
		t.Helper()
		require.Equal(t, before, a.stoppedBytes(t))
		require.Empty(t, epochRows(t, a.stores.retentions, exportEpochs))
	}
	gap := scope
	gap.Epoch = 2
	require.Error(t, f.settlement.RetireExport(pin, target, a.retire(t, gap)))
	require.Error(t, f.settlement.RetireExport(RetainedSourcePin{}, target, first))
	require.Error(t, f.settlement.RetireExport(pin, target, migration.RetireExport{}))
	noChange()
	require.NoError(t, f.settlement.RetireExport(pin, target, first))
	_, err := f.settlement.InspectExport(pin, target, a.export(t, scope))
	require.ErrorIs(t, err, ErrTransferConflict)
	rows := epochRows(t, a.stores.retentions, exportEpochs)
	require.Contains(t, rows, key)
	require.Len(t, rows, 1)
	after := a.stoppedBytes(t)
	require.NoError(t, f.settlement.RetireExport(pin, target, first))
	f.reopen(t, time.Hour)
	a = runningFixture{stores: f.stores, verifier: f.verifier}
	fresh, err := f.settlement.PinRetainedSource(f.pin(t, f.snapshot))
	require.NoError(t, err)
	require.Error(t, f.settlement.RetireExport(fresh, target, first))
	require.Error(t, f.settlement.RetireExport(pin, target, a.retire(t, scope)))
	require.NoError(t, f.settlement.RetireExport(fresh, target, a.retire(t, scope)))
	_, err = f.settlement.InspectExport(fresh, target, a.export(t, scope))
	require.ErrorIs(t, err, ErrTransferConflict)
	for _, change := range []func(*migration.Transfer){
		func(s *migration.Transfer) { s.DestinationFence++ },
		func(s *migration.Transfer) { s.Source.SourceFence++ },
		func(s *migration.Transfer) { s.Volume++ },
		func(s *migration.Transfer) { s.LayoutSHA256 = strings.Repeat("b", 64) },
		func(s *migration.Transfer) { s.Epoch++ },
	} {
		bad := gap
		change(&bad)
		_, err = f.settlement.InspectExport(fresh, target, a.export(t, bad))
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Error(t, f.settlement.RetireExport(fresh, target, a.retire(t, bad)))
	}
	require.Equal(t, after, a.stoppedBytes(t))
	require.Equal(t, rows, epochRows(t, a.stores.retentions, exportEpochs))
	// Isolate stale-pin rejection with a current, unretired grant on A.
	nextGrant := a.export(t, gap)
	_, err = f.settlement.InspectExport(pin, target, nextGrant)
	require.ErrorIs(t, err, ErrTransferConflict)
	_, err = f.settlement.InspectExport(fresh, target, nextGrant)
	require.NoError(t, err)
	require.NoError(t, f.settlement.RetireExport(fresh, target, a.retire(t, gap)))
	require.Error(t, f.settlement.RetireExport(fresh, target, a.retire(t, scope)))
	require.Len(t, epochRows(t, a.stores.retentions, exportEpochs), 1)
	require.NoError(t, f.settlement.AbortRetainedSource(f.abort(t, f.snapshot)))
	require.Empty(t, epochRows(t, a.stores.retentions, exportEpochs))
	require.Error(t, f.settlement.RetireExport(fresh, target, a.retire(t, gap)))
	require.NoError(t, a.stores.retentions.Healthy())
}

func TestTransferRetireImportFreezesBothFences(t *testing.T) {
	b, r, receipt, scope := newEpochDestination(t)
	initial := b.snapshot(t)
	grant := b.receive(t, scope)
	first := b.retire(t, scope)
	other := scope
	other.Epoch++
	other.Volume++
	require.Error(t, b.store.RetireRetainedImport(receipt, b.retire(t, other)))
	require.Error(t, b.store.RetireRetainedImport(DestinationReservation{}, first))
	require.Error(t, b.store.RetireRetainedImport(receipt, migration.RetireImport{}))
	require.Equal(t, initial, b.snapshot(t))
	require.Empty(t, epochRows(t, b.store, importEpochs))
	require.NoError(t, b.store.RetireRetainedImport(receipt, first))
	_, err := b.store.InspectRetainedImport(receipt, grant)
	require.ErrorIs(t, err, ErrTransferConflict)
	after := b.snapshot(t)
	for _, field := range []string{"sequence", "stats", "budget", "tenant", "total"} {
		require.Equal(t, initial[field], after[field])
	}
	rows := epochRows(t, b.store, importEpochs)
	require.Len(t, rows, 1)
	require.NoError(t, b.store.Healthy())
	b.reopen(t, testDestinationConfig())
	reserve, cancel := b.commands(t, r)
	current, err := b.store.ReserveDestination(reserve)
	require.NoError(t, err)
	require.Error(t, b.store.RetireRetainedImport(current, first))
	require.Error(t, b.store.RetireRetainedImport(receipt, b.retire(t, scope)))
	require.NoError(t, b.store.RetireRetainedImport(current, b.retire(t, scope)))
	_, err = b.store.InspectRetainedImport(current, b.receive(t, scope))
	require.ErrorIs(t, err, ErrTransferConflict)
	for _, change := range []func(*migration.Transfer){
		func(s *migration.Transfer) { s.Epoch++ },
		func(s *migration.Transfer) { s.Epoch-- }, // different volume, same epoch
		func(s *migration.Transfer) { s.DestinationFence++ },
		func(s *migration.Transfer) { s.Source.RowSHA256 = strings.Repeat("c", 64) },
		func(s *migration.Transfer) { s.Source.SourceFence++ },
		func(s *migration.Transfer) { s.LayoutSHA256 = strings.Repeat("e", 64) },
	} {
		bad := other
		change(&bad)
		_, err = b.store.InspectRetainedImport(current, b.receive(t, bad))
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Error(t, b.store.RetireRetainedImport(current, b.retire(t, bad)))
	}
	require.Equal(t, after, b.snapshot(t))
	require.Equal(t, rows, epochRows(t, b.store, importEpochs))
	// An unseen second grant can be retired to fence it, but cannot
	// start until volume one is independently verified.
	in, err := b.store.InspectRetainedImport(current, b.receive(t, other))
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, in)
	next := other
	next.Volume = 1
	in, err = b.store.InspectRetainedImport(current, b.receive(t, next))
	require.NoError(t, err)
	require.Equal(t, next, in)
	require.NoError(t, b.store.RetireRetainedImport(current, b.retire(t, other)))
	require.Error(t, b.store.RetireRetainedImport(current, b.retire(t, scope)))
	require.Len(t, epochRows(t, b.store, importEpochs), 1)
	require.NoError(t, b.store.AbortDestination(cancel))
	require.Empty(t, epochRows(t, b.store, importEpochs))
	require.Zero(t, b.pool.destinations.total)
	require.Error(t, b.store.RetireRetainedImport(current, b.retire(t, other)))
	require.NoError(t, b.store.Healthy())
}

func TestTransferRetireBoundAndClosed(t *testing.T) {
	b := newDestinationFixture(t, testDestinationConfig())
	live := b.liveRequest(t)
	reserve, _ := b.liveCommands(t, live)
	pre, err := b.store.ReserveRunningDestination(reserve)
	require.NoError(t, err)
	stop := destinationStopForTest(live, pre.Fence())
	source, err := stop.Protected()
	require.NoError(t, err)
	scope := transferExample(source, pre.Fence())
	first := b.retire(t, scope)
	require.Error(t, b.store.RetireBoundImport(BoundDestination{}, first))
	bound, err := b.store.BindRunningDestination(pre, b.bind(t, stop))
	require.NoError(t, err)
	held := b.pool.destinations.total
	budget := b.pool.destinations.budget
	require.NoError(t, b.store.RetireBoundImport(bound, first))
	require.Equal(t, held, b.pool.destinations.total)
	require.LessOrEqual(t, b.pool.destinations.budget.bytes, budget.bytes)
	snapshot := b.snapshot(t)
	b.reopen(t, testDestinationConfig())
	reserve, cancel := b.liveCommands(t, live)
	pre, err = b.store.ReserveRunningDestination(reserve)
	require.NoError(t, err)
	fresh, err := b.store.BindRunningDestination(pre, b.bind(t, stop))
	require.NoError(t, err)
	require.Error(t, b.store.RetireBoundImport(fresh, first))
	require.Error(t, b.store.RetireBoundImport(bound, b.retire(t, scope)))
	require.NoError(t, b.store.RetireBoundImport(fresh, b.retire(t, scope)))
	_, err = b.store.InspectBoundImport(fresh, b.receive(t, scope))
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Equal(t, snapshot, b.snapshot(t))
	require.NoError(t, b.store.AbortRunningDestination(cancel))
	require.Empty(t, epochRows(t, b.store, importEpochs))
	require.NoError(t, b.store.Healthy())

	a := newRunningFixture(t, oneRunningSlot())
	spec := seedCloseSettlementRelease(t, a.stores, "retire")
	intent := a.observe(t, spec).Intent
	target := testEpochTarget(t, spec.ResourceProfiles)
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
	scope = transferExample(protected, binding.DestinationFence)
	wrong := scope
	wrong.DestinationFence++
	require.Error(t, a.settlement.RetireExport(pin, target, a.retire(t, wrong)))
	require.NoError(t, a.settlement.RetireExport(pin, target, a.retire(t, scope)))
	a.reopen(t, RunningSourceConfig{})
	pin, err = a.settlement.BindStoppedSource(a.bindStopped(t, stopped))
	require.NoError(t, err)
	require.NoError(t, a.settlement.RetireExport(pin, target, a.retire(t, scope)))
	_, err = a.settlement.InspectExport(pin, target, a.export(t, scope))
	require.ErrorIs(t, err, ErrTransferConflict)
	require.NoError(t, a.settlement.AbortRunningSource(a.abort(t, current)))
	require.Empty(t, epochRows(t, a.stores.retentions, exportEpochs))
	require.NoError(t, a.stores.retentions.Healthy())
}

func TestTransferEpochCannotWrap(t *testing.T) {
	_, _, _, scope := newEpochDestination(t)
	set, err := transferSet(scope)
	require.NoError(t, err)
	e := epochCheckpoint{SetSHA256: set, Epoch: math.MaxUint64, Volume: scope.Volume}
	require.ErrorIs(t, e.next(scope), ErrTransferConflict)
	scope.Epoch = math.MaxUint64
	again, err := e.retireUnused(scope)
	require.NoError(t, err)
	require.Equal(t, e, again)
	scope.Epoch = 0
	require.Error(t, e.next(scope))
}

func TestTransferEpochCorruptionBlocksRefundAndRestart(t *testing.T) {
	for _, kind := range []string{"missing", "reverted owner", "modified", "orphan", "nested", "wrong role"} {
		t.Run(kind, func(t *testing.T) {
			b, r, receipt, scope := newEpochDestination(t)
			key := scope.Source.Intent.Key()
			before := b.snapshot(t)[key].([]byte)
			require.NoError(t, b.store.RetireRetainedImport(receipt, b.retire(t, scope)))
			held := b.pool.destinations.total
			require.NoError(t, b.store.update(func(tx *bolt.Tx) error {
				j := tx.Bucket([]byte(importEpochs))
				raw := bytes.Clone(j.Get([]byte(key)))
				switch kind {
				case "missing":
					return j.Delete([]byte(key))
				case "reverted owner":
					return tx.Bucket(migrationDestinationsBucket).Put([]byte(key), before)
				case "modified":
					return j.Put([]byte(key), bytes.Replace(raw, []byte(`"epoch":1`), []byte(`"epoch":2`), 1))
				case "orphan":
					return j.Put([]byte("orphan"), raw)
				case "nested":
					_, err := j.CreateBucket([]byte("nested"))
					return err
				case "wrong role":
					other, err := tx.CreateBucket([]byte(exportEpochs))
					if err != nil {
						return err
					}
					return other.Put([]byte(key), raw)
				}
				return nil
			}))
			require.Error(t, b.store.Healthy())
			if kind == "missing" || kind == "reverted owner" || kind == "modified" {
				_, cancel := b.commands(t, r)
				require.Error(t, b.store.AbortDestination(cancel))
				require.Equal(t, held, b.pool.destinations.total)
			}
			require.NoError(t, b.store.Close())
			store, err := OpenIdentityBoundRetentionStore(RetentionStoreConfig{DBPath: b.stores.retentionPath, Destination: testDestinationConfig()}, b.stores.storage, b.stores.gate)
			require.Error(t, err)
			require.Nil(t, store)
		})
	}
}

func TestTransferRaceFreezesExactlyOneSet(t *testing.T) {
	a, pin, target, src := newEpochSource(t)
	b, r, receipt, dst := newEpochDestination(t)
	signer := runningFixture{stores: a.stores, verifier: a.verifier}
	initial := b.pool.destinations.total
	srcRival, dstRival := src, dst
	srcRival.DestinationFence++
	dstRival.Source.SourceFence++
	left, right := signer.retire(t, src), signer.retire(t, srcRival)
	first, second := b.retire(t, dst), b.retire(t, dstRival)
	start := make(chan struct{})
	type answer struct{ source, destination bool }
	answers := make(chan answer, 8)
	for i := range 8 {
		out, in := left, first
		if i%2 != 0 {
			out, in = right, second
		}
		go func() {
			<-start
			send := a.settlement.RetireExport(pin, target, out)
			receive := b.store.RetireRetainedImport(receipt, in)
			answers <- answer{send == nil, receive == nil}
		}()
	}
	close(start)
	var n, m int
	for range 8 {
		result := <-answers
		if result.source {
			n++
		}
		if result.destination {
			m++
		}
	}
	require.Equal(t, 4, n)
	require.Equal(t, 4, m)
	require.NotEqual(t, a.settlement.RetireExport(pin, target, left) == nil, a.settlement.RetireExport(pin, target, right) == nil)
	require.NotEqual(t, b.store.RetireRetainedImport(receipt, first) == nil, b.store.RetireRetainedImport(receipt, second) == nil)
	require.Equal(t, initial, b.pool.destinations.total)
	require.Len(t, epochRows(t, b.store, importEpochs), 1)
	require.Len(t, epochRows(t, a.stores.retentions, exportEpochs), 1)
	_, cancel := b.commands(t, r)
	require.NoError(t, b.store.AbortDestination(cancel))
	require.NoError(t, a.settlement.AbortRetainedSource(a.abort(t, a.snapshot)))
	require.NoError(t, b.store.Healthy())
	require.NoError(t, a.stores.retentions.Healthy())
}

func TestTransferRetirementRaceCannotReopenAbortedOwner(t *testing.T) {
	a, pin, target, src := newEpochSource(t)
	b, r, receipt, dst := newEpochDestination(t)
	signer := runningFixture{stores: a.stores, verifier: a.verifier}
	out, in := signer.retire(t, src), b.retire(t, dst)
	cancelA := a.abort(t, a.snapshot)
	_, cancelB := b.commands(t, r)
	start := make(chan struct{})
	done := make(chan error, 4)
	go func() { <-start; done <- a.settlement.AbortRetainedSource(cancelA) }()
	go func() { <-start; done <- b.store.AbortDestination(cancelB) }()
	go func() { <-start; _ = a.settlement.RetireExport(pin, target, out); done <- nil }()
	go func() { <-start; _ = b.store.RetireRetainedImport(receipt, in); done <- nil }()
	close(start)
	for range 4 {
		require.NoError(t, <-done)
	}
	require.Error(t, a.settlement.RetireExport(pin, target, out))
	require.Error(t, b.store.RetireRetainedImport(receipt, in))
	require.Empty(t, epochRows(t, a.stores.retentions, exportEpochs))
	require.Empty(t, epochRows(t, b.store, importEpochs))
	require.Zero(t, b.pool.destinations.total)
	require.NoError(t, a.stores.retentions.Healthy())
	require.NoError(t, b.store.Healthy())
}

func TestTransferLostExportBarrierPreventsSourceRelease(t *testing.T) {
	a, pin, target, src := newEpochSource(t)
	signer := runningFixture{stores: a.stores, verifier: a.verifier}
	out := signer.retire(t, src)
	require.NoError(t, a.settlement.RetireExport(pin, target, out))
	s := a.stores.retentions
	require.NoError(t, s.update(func(tx *bolt.Tx) error { return tx.DeleteBucket([]byte(exportEpochs)) }))
	before := signer.stoppedBytes(t)
	require.Error(t, s.Healthy())
	require.Error(t, a.settlement.RetireExport(pin, target, out))
	require.Error(t, a.settlement.AbortRetainedSource(a.abort(t, a.snapshot)))
	_, err := s.PinnedSource(pin)
	require.Error(t, err)
	require.Equal(t, before, signer.stoppedBytes(t))
	require.NoError(t, s.Close())
	reopened, err := OpenIdentityBoundRetentionStore(RetentionStoreConfig{DBPath: a.stores.retentionPath}, a.stores.storage, a.stores.gate)
	require.Error(t, err)
	require.Nil(t, reopened)
}

func TestTransferOlderValidCheckpointCannotSurviveReopen(t *testing.T) {
	b, _, receipt, scope := newEpochDestination(t)
	key := scope.Source.Intent.Key()
	require.NoError(t, b.store.RetireRetainedImport(receipt, b.retire(t, scope)))
	first := epochRows(t, b.store, importEpochs)[key]
	scope.Epoch++
	require.NoError(t, b.store.RetireRetainedImport(receipt, b.retire(t, scope)))
	require.NoError(t, b.store.update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte(importEpochs)).Put([]byte(key), []byte(first))
	}))
	// The live projection records a different checksum. On restart the
	// independent total also rejects a valid but superseded checkpoint.
	_, err := b.store.InspectRetainedImport(receipt, b.receive(t, scope))
	require.Error(t, err)
	require.ErrorIs(t, b.store.Healthy(), errInvalidCheckpoint)
	require.NoError(t, b.store.Close())
	reopened, err := OpenIdentityBoundRetentionStore(RetentionStoreConfig{DBPath: b.stores.retentionPath, Destination: testDestinationConfig()}, b.stores.storage, b.stores.gate)
	require.ErrorIs(t, err, errInvalidCheckpoint)
	require.Nil(t, reopened)
}

func TestTransferExportAcrossVolumesRejectsRollback(t *testing.T) {
	f, pin, target, scope := newEpochSourceWithVolumes(t, 2)
	a := runningFixture{stores: f.stores, verifier: f.verifier}
	s := f.stores.retentions
	key := scope.Source.Intent.Key()
	require.NoError(t, f.settlement.RetireExport(pin, target, a.retire(t, scope)))
	first := epochRows(t, s, exportEpochs)
	require.NotEmpty(t, first[key])
	before := a.stoppedBytes(t)

	// Both volumes share a single monotonically increasing epoch.
	scope.Volume++
	_, err := f.settlement.InspectExport(pin, target, a.export(t, scope))
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Error(t, f.settlement.RetireExport(pin, target, a.retire(t, scope)))
	require.Equal(t, first, epochRows(t, s, exportEpochs))
	require.Equal(t, before, a.stoppedBytes(t))

	scope.Epoch++
	_, err = f.settlement.InspectExport(pin, target, a.export(t, scope))
	require.NoError(t, err)
	require.NoError(t, f.settlement.RetireExport(pin, target, a.retire(t, scope)))
	_, err = f.settlement.InspectExport(pin, target, a.export(t, scope))
	require.ErrorIs(t, err, ErrTransferConflict)
	require.NoError(t, s.Healthy())
	require.NoError(t, s.update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte(exportEpochs)).Put([]byte(key), []byte(first[key]))
	}))
	// A valid export checkpoint from volume one cannot roll back volume two.
	corrupt := epochRows(t, s, exportEpochs)
	held := a.stoppedBytes(t)
	_, err = f.settlement.InspectExport(pin, target, a.export(t, scope))
	require.ErrorIs(t, err, errInvalidCheckpoint)
	require.ErrorIs(t, f.settlement.RetireExport(pin, target, a.retire(t, scope)), errInvalidCheckpoint)
	require.ErrorIs(t, f.settlement.AbortRetainedSource(f.abort(t, f.snapshot)), errInvalidCheckpoint)
	require.Equal(t, corrupt, epochRows(t, s, exportEpochs))
	require.Equal(t, held, a.stoppedBytes(t))
	require.ErrorIs(t, s.Healthy(), errInvalidCheckpoint)
	require.NoError(t, s.Close())
	reopened, err := OpenIdentityBoundRetentionStore(RetentionStoreConfig{DBPath: f.stores.retentionPath}, f.stores.storage, f.stores.gate)
	require.ErrorIs(t, err, errInvalidCheckpoint)
	require.Nil(t, reopened)
}

func TestTransferExportSlotReservesEntireAbortEncoding(t *testing.T) {
	f, pin, target, scope := newEpochSource(t)
	a := runningFixture{stores: f.stores, verifier: f.verifier}
	require.NoError(t, f.settlement.RetireExport(pin, target, a.retire(t, scope)))
	key := scope.Source.Intent.Key()
	size := func(phase sourcePhase) int {
		t.Helper()
		var row migrationSourceRecord
		var n int
		require.NoError(t, f.stores.retentions.view(func(tx *bolt.Tx) error {
			raw := tx.Bucket(migrationSourcesBucket).Get([]byte(key))
			n = len(raw)
			return json.Unmarshal(raw, &row)
		}))
		require.Equal(t, phase, row.Phase)
		return n
	}
	sending := size(sourceSending)
	require.NoError(t, f.settlement.AbortRetainedSource(f.abort(t, f.snapshot)))
	released := size(sourceRecoverable)
	extra := released - sending
	require.Greater(t, extra, len(sourceRecoverable)-len(sourceSending))
	last := epochSlot - len(key) - extra
	require.True(t, fitsSourceSlot(len(key), last, sourceSending))
	for offset := 1; offset <= extra; offset++ {
		require.False(t, fitsSourceSlot(len(key), last+offset, sourceSending))
	}
}
