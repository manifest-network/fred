package shared

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
)

// Drive the transaction sink below the kernel lock. Real locked domains
// and cancellation of a committed reply are exercised in the guest tests.
func readerFixtureHold() readerHold {
	return readerHold{Ordinal: 1, DeviceMajor: 253, DeviceMinor: 2, GroupSHA256: strings.Repeat("e", 64)}
}

func changeReaderForTest(r *destinationRecord) {
	r.Received.ReaderRevision++
	if r.importCheckpoint.Reading == (readerHold{}) {
		r.importCheckpoint.Reading = readerFixtureHold()
	} else {
		r.importCheckpoint.Reading = readerHold{}
	}
}

func (f *receivedFixture) readerState(t *testing.T) (destinationRecord, uint64) {
	t.Helper()
	var r *destinationRecord
	var total uint64
	require.NoError(t, f.b.store.view(func(tx *bolt.Tx) error {
		var err error
		r, _, err = readDestination(tx, f.scope.Source.Intent.Key())
		if err != nil {
			return err
		}
		total = tx.Bucket([]byte(importEpochs)).Sequence()
		return nil
	}))
	require.NotNil(t, r)
	return *r, total
}

func TestTransferReaderPreservesBooking(t *testing.T) {
	for _, name := range []string{"received", "later-retirement", "drained", "cleared"} {
		t.Run(name, func(t *testing.T) {
			f := newReceivedFixture(t)
			f.dirty(t)
			f.submit(t)
			switch name {
			case "later-retirement":
				f.scope.Epoch++
				require.NoError(t, f.b.store.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
			case "drained":
				f.scope.Epoch++
				f.scope.Volume++
				require.NoError(t, f.admit(t, f.scope))
				require.NoError(t, f.edit(func(r *destinationRecord) { r.importCheckpoint.Phase = workerDrained }))
			case "cleared":
				f.scope.Epoch++
				f.scope.Volume++
				f.dirty(t)
				require.NoError(t, f.edit(func(r *destinationRecord) { r.importCheckpoint.Phase = workerCleared }))
			}
			before, total := f.readerState(t)
			charge, budget := f.b.pool.destinations.total, f.b.pool.destinations.budget
			seen := map[string]bool{before.importCheckpoint.Checksum: true}
			for turn := uint64(1); turn <= 4; turn++ {
				require.NoError(t, f.edit(changeReaderForTest))
				f.reopen(t)
				r, now := f.readerState(t)
				require.Equal(t, total, now)
				require.Equal(t, turn, r.Received.ReaderRevision)
				require.Equal(t, before.Received.Members, r.Received.Members)
				require.Equal(t, before.Received.Durable, r.Received.Durable)
				require.Equal(t, charge, f.b.pool.destinations.total)
				require.Equal(t, budget, f.b.pool.destinations.budget)
				e := r.importCheckpoint
				require.False(t, seen[e.Checksum])
				seen[e.Checksum] = true
				require.Equal(t, turn%2 == 0, e.epochSettled())
				if turn%2 == 1 {
					require.Equal(t, readerFixtureHold(), e.Reading)
					next := f.scope
					next.Epoch++
					f.expectRefusal(t, func() error {
						err := f.b.store.RetireRetainedImport(f.receipt, f.b.retire(t, next))
						require.ErrorIs(t, err, ErrTransferBusy)
						return err
					})
					f.denyRefund(t)
				} else {
					require.Zero(t, e.Reading)
				}
				e.Checksum = before.importCheckpoint.Checksum
				e.Reading = readerHold{}
				require.Equal(t, before.importCheckpoint, e)
			}
		})
	}
}

func TestTransferReaderExactPredecessor(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	f.submit(t)
	refuse := func(change func(*destinationRecord)) {
		t.Helper()
		f.expectRefusal(t, func() error { return f.edit(change) })
	}
	for range 2 {
		for _, change := range []func(*destinationRecord){
			func(r *destinationRecord) { r.Received.ReaderRevision += 2 },
			func(r *destinationRecord) { r.Received.ReaderRevision-- },
			func(r *destinationRecord) { r.importCheckpoint.Epoch++ },
			func(r *destinationRecord) { r.importCheckpoint.Volume++ },
			func(r *destinationRecord) { r.importCheckpoint.Phase = workerCleared },
			func(r *destinationRecord) { r.importCheckpoint.Checksum = strings.Repeat("b", 64) },
			func(r *destinationRecord) { r.importCheckpoint.DomainSHA256 = strings.Repeat("b", 64) },
			func(r *destinationRecord) { r.Received.Members[0].RootInode += 100 },
			func(r *destinationRecord) { r.Received.Durable++ },
			func(r *destinationRecord) { r.Fence++ },
		} {
			refuse(func(r *destinationRecord) { changeReaderForTest(r); change(r) })
		}
		refuse(func(r *destinationRecord) { r.Received.ReaderRevision++ })
		refuse(func(r *destinationRecord) { r.importCheckpoint.Reading = readerFixtureHold() })
		require.NoError(t, f.edit(changeReaderForTest))
	}
	refuse(func(r *destinationRecord) { r.Received.ReaderRevision = 0 })
	refuse(func(r *destinationRecord) {
		r.importCheckpoint.Reading = readerFixtureHold()
		r.Received.ReaderRevision = math.MaxUint64
	})
	for _, change := range []func(*readerHold){
		func(h *readerHold) { h.DeviceMajor = 0 },
		func(h *readerHold) { h.Ordinal = 2 },
		func(h *readerHold) { h.Ordinal = 0 },
		func(h *readerHold) { h.GroupSHA256 = "" },
		func(h *readerHold) { h.GroupSHA256 = strings.Repeat("0", 64) },
	} {
		refuse(func(r *destinationRecord) { changeReaderForTest(r); change(&r.importCheckpoint.Reading) })
	}
	// A normal new epoch and the next member preserve the last revision.
	f.scope.Epoch++
	f.scope.Volume++
	f.dirty(t)
	refuse(func(r *destinationRecord) { changeReaderForTest(r) })
	f.submit(t)
	require.NoError(t, f.edit(func(r *destinationRecord) { changeReaderForTest(r); r.importCheckpoint.Reading.Ordinal = 2 }))
	r, _ := f.readerState(t)
	require.Equal(t, uint64(3), r.Received.ReaderRevision)
	require.Equal(t, 2, r.importCheckpoint.Reading.Ordinal)
}

func TestTransferReaderCheckpointSizeAndRole(t *testing.T) {
	digest := strings.Repeat("f", 64)
	e := epochCheckpoint{Phase: workerReceived, Epoch: math.MaxUint64, Volume: backend.MaxOperationQuantity,
		SetSHA256: digest, DomainSHA256: digest, Checksum: digest,
		Reading: readerHold{Ordinal: backend.MaxOperationQuantity, DeviceMajor: math.MaxUint32,
			DeviceMinor: math.MaxUint32, GroupSHA256: digest}}
	b, err := importEpochs.epochBody(digest, []byte("owner"), e)
	require.NoError(t, err)
	require.LessOrEqual(t, len(digest)+len(b), epochSlot)
	for _, phase := range []workerPhase{workerUnused, workerDrained, workerCleared, workerReceived, workerAdmitted, workerClaimed, workerDirty} {
		e.Phase = phase
		e.DomainSHA256 = digest
		if phase == workerUnused || phase == workerDrained || phase == workerAdmitted {
			e.DomainSHA256 = ""
		}
		require.False(t, exportEpochs.validWorker(e))
		require.Equal(t, e.workerSettled(), importEpochs.validWorker(e))
	}
	e.Reading = readerHold{}
	b, err = json.Marshal(e)
	require.NoError(t, err)
	require.NotContains(t, string(b), "reading")
	b, err = json.Marshal(receivedPrefix{Durable: 1})
	require.NoError(t, err)
	require.NotContains(t, string(b), "reader_revision")
}
