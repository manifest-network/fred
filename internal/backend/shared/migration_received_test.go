package shared

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared/transfertest"
	"github.com/manifest-network/fred/internal/migration"
)

// Exercise bbolt below the physical receipt boundary. No test helper
// can launch a real worker or grant access to a stage.
type receivedFixture struct {
	a        *runningFixture
	b        *destinationFixture
	scope    migration.Transfer
	retained migration.DestinationRequest
	receipt  DestinationReservation
}

func newReceivedFixture(t *testing.T) *receivedFixture {
	t.Helper()
	return receivedWithLayout(t, 0)
}

func receivedWithLayout(t *testing.T, layoutBytes int) *receivedFixture {
	t.Helper()
	a := newRunningFixture(t, oneRunningSlot())
	b := newDestinationFixture(t, testDestinationConfig())
	r := b.request(t)
	r.Target.LayoutBytes = layoutBytes
	digest, err := r.Target.Digest()
	require.NoError(t, err)
	r.Source.Intent.IntentSHA256 = digest
	r.Source.Intent.Source.StorageID = a.stores.storage.ID().String()
	hold, _ := b.commands(t, r)
	receipt, err := b.store.ReserveDestination(hold)
	require.NoError(t, err)
	src, err := r.Source.Protected(5, strings.Repeat("b", 64))
	require.NoError(t, err)
	return &receivedFixture{a: a, b: b, retained: r, receipt: receipt, scope: transferExample(src, receipt.Fence())}
}

func (f *receivedFixture) reopen(t *testing.T) {
	t.Helper()
	hold := f.b.pool.destinations.total
	budget := f.b.pool.destinations.budget.bytes
	f.b.reopen(t, testDestinationConfig())
	reserve, _ := f.b.commands(t, f.retained)
	current, err := f.b.store.ReserveDestination(reserve)
	require.NoError(t, err)
	require.Equal(t, f.receipt.Fence(), current.Fence())
	f.receipt = current
	require.Equal(t, hold, f.b.pool.destinations.total)
	require.Equal(t, budget, f.b.pool.destinations.budget.bytes)
	require.NoError(t, f.b.store.Healthy())
}

func (f *receivedFixture) edit(change func(*destinationRecord)) error {
	s := f.b.store
	return s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		r, err := s.importOwner(tx, s, f.scope.Source.Intent.Key(), f.scope.DestinationFence)
		if err != nil {
			return nil, err
		}
		change(r)
		return r, nil
	})
}

func (f *receivedFixture) admit(t *testing.T, scope migration.Transfer) error {
	t.Helper()
	p := transfertest.Link(t, scope.Source.Intent, f.a.stores.retentions.migrationAuthority, f.b.store.migrationAuthority)
	_, in := p.Connect(t, t.Context(), f.a.export(t, scope), f.b.receive(t, scope))
	_, err := f.b.store.AdmitRetainedImport(f.receipt, in)
	return err
}

func (f *receivedFixture) dirty(t *testing.T) {
	t.Helper()
	require.NoError(t, f.admit(t, f.scope))
	require.NoError(t, f.edit(func(r *destinationRecord) {
		r.importCheckpoint.Phase = workerClaimed
		r.importCheckpoint.DomainSHA256 = strings.Repeat("1", 64)
	}))
	require.NoError(t, f.edit(func(r *destinationRecord) { r.importCheckpoint.Phase = workerDirty }))
}

func (f *receivedFixture) expectRefusal(t *testing.T, operation func() error) {
	t.Helper()
	before := f.b.snapshot(t)
	checkpoints := epochRows(t, f.b.store, importEpochs)
	require.Error(t, operation())
	require.Equal(t, before, f.b.snapshot(t))
	require.Equal(t, checkpoints, epochRows(t, f.b.store, importEpochs))
}

func (f *receivedFixture) denyRefund(t *testing.T) {
	t.Helper()
	_, abort := f.b.commands(t, f.retained)
	f.expectRefusal(t, func() error {
		err := f.b.store.AbortDestination(abort)
		require.ErrorIs(t, err, ErrTransferBusy)
		return err
	})
}

func (f *receivedFixture) submit(t *testing.T) {
	t.Helper()
	require.NoError(t, f.edit(f.appendReceived))
}

func (f *receivedFixture) appendReceived(r *destinationRecord) {
	if r.Received == nil {
		r.Received = &receivedPrefix{Durable: 2}
	}
	n := uint64(f.scope.Volume)
	r.Received.Members = append(r.Received.Members, receivedMember{
		Epoch: f.scope.Epoch, ProjectID: uint32(n), RootInode: 2 * n, MarkerInode: 2*n + 1, TreeSHA256: strings.Repeat("7", 64),
	})
	r.importCheckpoint.Phase = workerReceived
}

func TestTransferReceivedPrefixSurvivesRetryAndRetirement(t *testing.T) {
	f := newReceivedFixture(t)
	initial := f.b.pool.destinations.budget.bytes
	held := f.b.pool.destinations.total
	first := f.scope
	bad := f.scope
	bad.Volume++
	f.expectRefusal(t, func() error { return f.admit(t, bad) })
	f.dirty(t)
	f.submit(t)
	f.reopen(t)
	f.denyRefund(t)
	require.NoError(t, f.b.store.DrainRetainedImport(f.receipt, f.b.drain(t, f.scope)))
	require.NoError(t, f.b.store.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
	f.scope.Epoch++
	f.expectRefusal(t, func() error { return f.admit(t, f.scope) })
	// A later grant was never used. Even with a clean checkpoint
	// an abort would leak the first volume.
	require.NoError(t, f.b.store.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
	f.reopen(t)
	f.denyRefund(t)
	f.scope.Volume++
	f.scope.Epoch++
	f.dirty(t)
	f.denyRefund(t)
	require.NoError(t, f.edit(func(r *destinationRecord) { r.importCheckpoint.Phase = workerCleared }))
	f.reopen(t)
	f.denyRefund(t)
	require.NoError(t, f.b.store.DrainRetainedImport(f.receipt, f.b.drain(t, f.scope)))
	f.scope.Epoch++
	f.dirty(t)
	f.submit(t)
	f.reopen(t)
	f.denyRefund(t)
	require.NoError(t, f.b.store.view(func(tx *bolt.Tx) error {
		r, _, err := readDestination(tx, f.scope.Source.Intent.Key())
		require.NoError(t, err)
		require.Equal(t, 2, r.Received.Durable)
		require.Len(t, r.Received.Members, 2)
		for i, want := range []migration.Transfer{first, f.scope} {
			ticket, err := r.describedImport(i+1, r.Received.Members[i].Epoch)
			require.NoError(t, err)
			require.Equal(t, want, ticket)
		}
		return nil
	}))
	require.Equal(t, held, f.b.pool.destinations.total)
	require.Equal(t, initial, f.b.pool.destinations.budget.bytes)
	for _, v := range []int{1, 2, 3} {
		bad := f.scope
		bad.Volume = v
		bad.Epoch++
		_, err := f.b.store.InspectRetainedImport(f.receipt, f.b.receive(t, bad))
		require.ErrorIs(t, err, ErrTransferConflict)
		f.expectRefusal(t, func() error { return f.admit(t, bad) })
	}
	// The shape has three service instances, but only two durable
	// volumes. Fencing a never-used final grant still preserves both.
	f.scope.Volume++
	f.scope.Epoch++
	require.NoError(t, f.b.store.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
	f.reopen(t)
	f.denyRefund(t)
}

func TestTransferReceivedPrefixRejectsInvalidChanges(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	f.submit(t)
	f.scope.Volume++
	f.scope.Epoch++
	f.dirty(t)
	for name, change := range map[string]func(*destinationRecord){
		"lose prefix":            func(r *destinationRecord) { r.Received = nil },
		"change verified digest": func(r *destinationRecord) { r.Received.Members[0].TreeSHA256 = strings.Repeat("a", 64) },
		"change total":           func(r *destinationRecord) { r.Received.Durable++ },
		"missing new entry":      func(*destinationRecord) {},
		"reused epoch": func(r *destinationRecord) {
			r.Received.Members = append(r.Received.Members, receivedMember{Epoch: 1, ProjectID: 81, RootInode: 22, MarkerInode: 23, TreeSHA256: strings.Repeat("2", 64)})
		},
		"reserved project": func(r *destinationRecord) {
			f.appendReceived(r)
			r.Received.Members[1].ProjectID = math.MaxUint32
		},
		"duplicate identity": func(r *destinationRecord) {
			m := r.Received.Members[0]
			m.Epoch++
			r.Received.Members = append(r.Received.Members, m)
		},
		"missing digest": func(r *destinationRecord) {
			r.Received.Members = append(r.Received.Members, receivedMember{Epoch: 2, ProjectID: 4, RootInode: 11, MarkerInode: 12})
		},
		"alias marker": func(r *destinationRecord) {
			r.Received.Members = append(r.Received.Members, receivedMember{Epoch: 2, ProjectID: 4, RootInode: 11, MarkerInode: 2, TreeSHA256: strings.Repeat("2", 64)})
		},
		"overrun": func(r *destinationRecord) {
			r.Received.Members = append(r.Received.Members, receivedMember{}, receivedMember{})
		},
	} {
		t.Run(name, func(t *testing.T) {
			f.expectRefusal(t, func() error {
				return f.edit(func(r *destinationRecord) {
					r.importCheckpoint.Phase = workerReceived
					change(r)
				})
			})
		})
	}
	f.reopen(t)
	f.submit(t)
	f.reopen(t)
	f.denyRefund(t)
}

func TestTransferReceivedPrefixPrepaidSizes(t *testing.T) {
	m := receivedMember{Epoch: math.MaxUint64, ProjectID: math.MaxUint32, RootInode: math.MaxUint64,
		MarkerInode: math.MaxUint64 - 1, TreeSHA256: strings.Repeat("f", 64)}
	body, err := json.Marshal(m)
	require.NoError(t, err)
	require.LessOrEqual(t, len(body)+1, importMemberAllowance)
	for _, n := range []int{1, 2, backend.MaxOperationQuantity} {
		p := &receivedPrefix{Durable: n, Members: make([]receivedMember, n), ReaderRevision: math.MaxUint64 - 1}
		for i := range p.Members {
			p.Members[i] = m
		}
		size, err := p.encodedSize()
		require.NoError(t, err)
		require.LessOrEqual(t, size, n*importMemberAllowance)
	}
}

func newDirtyBoundFixture(t *testing.T) (*receivedFixture, migration.RunningDestinationRequest, BoundDestination) {
	t.Helper()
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
	source, err := stop.Protected()
	require.NoError(t, err)
	scope := transferExample(source, waiting.Fence())
	peers := transfertest.Link(t, source.Intent, a.stores.retentions.migrationAuthority, b.store.migrationAuthority)
	_, in := peers.Connect(t, t.Context(), a.export(t, scope), b.receive(t, scope))
	_, err = b.store.AdmitBoundImport(bound, in)
	require.NoError(t, err)
	f := receivedFixture{a: a, b: b, scope: scope}
	require.NoError(t, f.edit(func(r *destinationRecord) {
		r.importCheckpoint.Phase = workerClaimed
		r.importCheckpoint.DomainSHA256 = strings.Repeat("1", 64)
	}))
	require.NoError(t, f.edit(func(r *destinationRecord) { r.importCheckpoint.Phase = workerDirty }))
	return &f, r, bound
}

func TestTransferReceivedRunningBookingBlocksPartialRefund(t *testing.T) {
	f, r, bound := newDirtyBoundFixture(t)
	b, scope, stop := f.b, f.scope, bound.boundCohort
	f.submit(t)
	held := b.pool.destinations.total
	for range 2 {
		b.reopen(t, testDestinationConfig())
		hold, abort := b.liveCommands(t, r)
		wait, err := b.store.ReserveRunningDestination(hold)
		require.NoError(t, err)
		bound, err = b.store.BindRunningDestination(wait, b.bind(t, stop))
		require.NoError(t, err)
		recoveredTransfer(t, b, scope)
		f.expectRefusal(t, func() error {
			err := b.store.AbortRunningDestination(abort)
			require.ErrorIs(t, err, ErrTransferBusy)
			return err
		})
		require.Equal(t, held, b.pool.destinations.total)
		scope.Epoch++
		scope.Volume = 2
		_, err = b.store.InspectBoundImport(bound, b.receive(t, scope))
		require.NoError(t, err)
		require.NoError(t, b.store.RetireBoundImport(bound, b.retire(t, scope)))
	}
}

func TestTransferReceivedCleanFirstAttemptCanRefund(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	f.denyRefund(t)
	require.NoError(t, f.edit(func(r *destinationRecord) { r.importCheckpoint.Phase = workerCleared }))
	f.reopen(t)
	_, abort := f.b.commands(t, f.retained)
	require.NoError(t, f.b.store.AbortDestination(abort))
	require.Zero(t, f.b.pool.destinations.total)
	require.Empty(t, epochRows(t, f.b.store, importEpochs))
	require.NoError(t, f.b.store.Healthy())
}

func TestTransferReceivedSettlementNeedsDirtyPredecessor(t *testing.T) {
	f := newReceivedFixture(t)
	require.NoError(t, f.admit(t, f.scope))
	for _, phase := range []workerPhase{workerCleared, workerReceived} {
		f.expectRefusal(t, func() error {
			return f.edit(func(r *destinationRecord) {
				r.importCheckpoint.Phase = phase
				r.importCheckpoint.DomainSHA256 = strings.Repeat("a", 64)
			})
		})
		require.False(t, exportEpochs.validWorker(epochCheckpoint{Phase: phase, DomainSHA256: strings.Repeat("b", 64)}))
	}
}

func TestTransferReceivedRejectsSameEpochRewrites(t *testing.T) {
	for _, finish := range []workerPhase{workerReceived, workerCleared} {
		t.Run(string(finish), func(t *testing.T) {
			f := newReceivedFixture(t)
			require.NoError(t, f.admit(t, f.scope))
			require.NoError(t, f.edit(func(r *destinationRecord) {
				r.importCheckpoint.Phase = workerClaimed
				r.importCheckpoint.DomainSHA256 = strings.Repeat("b", 64)
			}))
			deny := func(edit func(*destinationRecord)) {
				t.Helper()
				f.expectRefusal(t, func() error { return f.edit(edit) })
			}
			clearStage := func(r *destinationRecord) { r.importCheckpoint.Phase = workerCleared }
			markDirty := func(r *destinationRecord) { r.importCheckpoint.Phase = workerDirty }
			deny(f.appendReceived)
			deny(clearStage)
			require.NoError(t, f.edit(markDirty))
			deny(func(r *destinationRecord) {
				f.appendReceived(r)
				clearStage(r)
			})
			if finish == workerReceived {
				f.submit(t)
				f.reopen(t)
				deny(clearStage)
				deny(markDirty)
				f.denyRefund(t)
			} else {
				require.NoError(t, f.edit(clearStage))
				f.reopen(t)
				deny(markDirty)
				deny(f.appendReceived)
			}
			f.reopen(t)
		})
	}
}

func TestTransferReceivedRejectsDamagedPrefixOnReopen(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	f.submit(t)
	f.reopen(t)
	b := f.b
	before := b.pool.Stats()
	key := f.scope.Source.Intent.Key()
	// Keep the owner and the outer checksum consistent so only the
	// semantic validation of the serialized member can catch this.
	require.NoError(t, b.store.db.Update(func(tx *bolt.Tx) error {
		r, _, err := readDestination(tx, key)
		if err != nil {
			return err
		}
		e := r.importCheckpoint
		r.Phase = e.importMarker()
		r.Received.Members[0].MarkerInode = r.Received.Members[0].RootInode
		body, err := json.Marshal(r)
		if err != nil {
			return err
		}
		if err := tx.Bucket(migrationDestinationsBucket).Put([]byte(key), body); err != nil {
			return err
		}
		e.Checksum, err = importEpochs.checksum(body, e)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(e)
		if err != nil {
			return err
		}
		return tx.Bucket([]byte(importEpochs)).Put([]byte(key), raw)
	}))
	require.Error(t, b.store.Healthy())
	require.Equal(t, before, b.pool.Stats())
	authority := b.store.migrationAuthority
	require.NoError(t, b.store.Close())
	cfg := testDestinationConfig()
	empty := cfg.Pool.Stats()
	s, err := OpenIdentityBoundRetentionStore(RetentionStoreConfig{DBPath: b.stores.retentionPath, MigrationAuthority: authority, Destination: cfg}, b.stores.storage, b.stores.gate)
	require.ErrorIs(t, err, errInvalidCheckpoint)
	require.Nil(t, s)
	require.Equal(t, empty, cfg.Pool.Stats())
}
