package shared

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
)

func recoveredTransfer(t *testing.T, b *destinationFixture, want migration.Transfer) {
	t.Helper()
	require.NoError(t, b.store.view(func(tx *bolt.Tx) error {
		r, _, err := readDestination(tx, want.Source.Intent.Key())
		require.NoError(t, err)
		require.NotNil(t, r)
		e := r.importCheckpoint
		got, err := r.describedImport(e.Volume, e.Epoch)
		require.NoError(t, err)
		require.Equal(t, want, got)
		return nil
	}))
}

func TestDestinationPrepaysImportSet(t *testing.T) {
	b, request, receipt, scope := newEpochDestination(t)
	key := scope.Source.Intent.Key()
	raw := b.snapshot(t)[key].([]byte)
	reserved := int64(len(key) + len(raw) + fixtureImportAllowance)
	require.Equal(t, reserved, b.pool.destinations.budget.bytes)

	// The largest source fence fits even if nothing remains in the journal.
	budget := &b.pool.destinations.budget
	budget.limits.maxRows = 1
	budget.limits.maxRecordBytes = len(raw) + fixtureImportAllowance
	budget.limits.maxTotalBytes = reserved
	scope.Source.SourceFence = math.MaxUint64
	require.NoError(t, b.store.RetireRetainedImport(receipt, b.retire(t, scope)))
	require.Equal(t, reserved, budget.bytes)
	require.Greater(t, len(b.snapshot(t)[key].([]byte)), len(raw))
	require.Equal(t, 1, budget.rows)
	b.reopen(t, testDestinationConfig())
	require.Equal(t, reserved, b.pool.destinations.budget.bytes)
	recoveredTransfer(t, b, scope)
	_, abort := b.commands(t, request)
	require.NoError(t, b.store.AbortDestination(abort))
	require.Equal(t, int64(len(key)+len(b.snapshot(t)[key].([]byte))), b.pool.destinations.budget.bytes)

	for _, limit := range []string{"row", "total"} {
		t.Run(limit, func(t *testing.T) {
			f := newDestinationFixture(t, testDestinationConfig())
			hold, _ := f.commands(t, f.request(t))
			if limit == "row" {
				f.pool.destinations.budget.limits.maxRecordBytes = len(raw) + fixtureImportAllowance - 1
			} else {
				f.pool.destinations.budget.limits.maxTotalBytes = reserved - 1
			}
			before := f.snapshot(t)
			none, err := f.store.ReserveDestination(hold)
			require.ErrorContains(t, err, "insufficient destination journal space")
			require.Zero(t, none)
			require.Equal(t, before, f.snapshot(t))
		})
	}
}

func TestDestinationBoundImportRestoresSet(t *testing.T) {
	b := newDestinationFixture(t, testDestinationConfig())
	r := b.liveRequest(t)
	hold, _ := b.liveCommands(t, r)
	first, err := b.store.ReserveRunningDestination(hold)
	require.NoError(t, err)
	stop := destinationStopForTest(r, first.Fence())
	bound, err := b.store.BindRunningDestination(first, b.bind(t, stop))
	require.NoError(t, err)
	source, err := stop.Protected()
	require.NoError(t, err)
	scope := transferExample(source, first.Fence())
	key := scope.Source.Intent.Key()
	raw := b.snapshot(t)[key].([]byte)
	reserved := int64(len(key) + len(raw) + fixtureImportAllowance)
	budget := &b.pool.destinations.budget
	require.Equal(t, reserved, budget.bytes)
	budget.limits.maxRows = 1
	budget.limits.maxTotalBytes = reserved
	budget.limits.maxRecordBytes = len(raw) + fixtureImportAllowance
	require.NoError(t, b.store.RetireBoundImport(bound, b.retire(t, scope)))
	// The serialized phase shrinks from "bound" to "pull".
	require.Equal(t, reserved-1, budget.bytes)
	require.Equal(t, 1, budget.rows)
	t.Run("bound fence", func(t *testing.T) {
		rejectDamagedImport(t, b, scope, func(p *destinationPayload) { p.ImportSet.SourceFence++ })
	})
	t.Run("bound row", func(t *testing.T) {
		rejectDamagedImport(t, b, scope, func(p *destinationPayload) { p.ImportSet.RowSHA256 = strings.Repeat("7", 64) })
	})
	budget.limits.maxTotalBytes = reserved - 1
	budget.limits.maxRecordBytes = len(raw) + fixtureImportAllowance - 1
	scope.Volume, scope.Epoch = 2, 2
	require.NoError(t, b.store.RetireBoundImport(bound, b.retire(t, scope)))
	require.Equal(t, reserved-1, budget.bytes)
	b.reopen(t, testDestinationConfig())
	recoveredTransfer(t, b, scope)
	require.Equal(t, reserved-1, b.pool.destinations.budget.bytes)
	_, abort := b.liveCommands(t, r)
	require.NoError(t, b.store.AbortRunningDestination(abort))
	require.Empty(t, epochRows(t, b.store, importEpochs))
	require.Equal(t, int64(len(key)+len(b.snapshot(t)[key].([]byte))), b.pool.destinations.budget.bytes)
	refunded := b.snapshot(t)
	require.NoError(t, b.store.AbortRunningDestination(abort))
	require.Equal(t, refunded, b.snapshot(t))
}

func TestDestinationRecoveryChecksSetAgainstCheckpoint(t *testing.T) {
	p := newAdmissionPair(t)
	_, _ = p.paired(t)
	b, scope := p.b, p.scope
	recoveredTransfer(t, b, scope)
	for name, corrupt := range map[string]func(*destinationPayload){
		"absent":        func(p *destinationPayload) { p.ImportSet = nil },
		"source fence":  func(p *destinationPayload) { p.ImportSet.SourceFence++ },
		"protected row": func(p *destinationPayload) { p.ImportSet.RowSHA256 = strings.Repeat("7", 64) },
		"layout":        func(p *destinationPayload) { p.ImportSet.LayoutSHA256 = strings.Repeat("8", 64) },
	} {
		t.Run(name, func(t *testing.T) { rejectDamagedImport(t, b, scope, corrupt) })
	}
	t.Run("pre-epoch set", func(t *testing.T) {
		idle, _, _, transfer := newEpochDestination(t)
		rejectDamagedImport(t, idle, transfer, func(p *destinationPayload) {
			require.Nil(t, p.ImportSet)
			p.ImportSet = &importSetBinding{SourceFence: transfer.Source.SourceFence, RowSHA256: transfer.Source.RowSHA256, LayoutSHA256: transfer.LayoutSHA256}
		})
	})
}

// Exercise semantic recovery with a consistent outer checksum. Restore
// the persistent bytes by rolling back, without touching pool state.
func rejectDamagedImport(t *testing.T, b *destinationFixture, scope migration.Transfer, corrupt func(*destinationPayload)) {
	t.Helper()
	key := scope.Source.Intent.Key()
	before := b.snapshot(t)
	rows := epochRows(t, b.store, importEpochs)
	rollback := errors.New("test rollback")
	err := b.store.db.Update(func(tx *bolt.Tx) error {
		r, _, err := readDestination(tx, key)
		require.NoError(t, err)
		e := r.importCheckpoint
		if e.Epoch != 0 {
			r.Phase = e.importMarker()
		}
		corrupt(r.Booking)
		body, err := json.Marshal(r)
		require.NoError(t, err)
		require.NoError(t, tx.Bucket(migrationDestinationsBucket).Put([]byte(key), body))
		if e.Epoch != 0 {
			e.Checksum, err = importEpochs.checksum(body, e)
			require.NoError(t, err)
			raw, err := json.Marshal(e)
			require.NoError(t, err)
			require.NoError(t, tx.Bucket([]byte(importEpochs)).Put([]byte(key), raw))
		}
		_, err = inspectDestinations(tx, scope.Source.Intent.Destination.Backend)
		require.ErrorIs(t, err, errInvalidCheckpoint)
		return rollback
	})
	require.ErrorIs(t, err, rollback)
	require.Equal(t, before, b.snapshot(t))
	require.Equal(t, rows, epochRows(t, b.store, importEpochs))
}

func TestDestinationImportReservationBounds(t *testing.T) {
	binding := importSetBinding{SourceFence: math.MaxUint64, RowSHA256: strings.Repeat("f", 64), LayoutSHA256: strings.Repeat("f", 64)}
	data, err := json.Marshal(binding)
	require.NoError(t, err)
	require.LessOrEqual(t, len(data)+len(`,"import_set":`), importSetAllowance)
	r := destinationRecord{Phase: destinationHeld, Booking: &destinationPayload{}}
	r.Booking.Target.Items = []backend.LeaseItem{{Quantity: backend.MaxOperationQuantity}}
	size, err := r.growth()
	require.NoError(t, err)
	require.Equal(t, importSetAllowance+backend.MaxOperationQuantity*importMemberAllowance, size)
	r.Booking.Target.Items = append(r.Booking.Target.Items, backend.LeaseItem{Quantity: math.MaxInt})
	_, err = r.growth()
	require.Error(t, err)
}
