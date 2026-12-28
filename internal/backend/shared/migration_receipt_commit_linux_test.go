package shared

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
)

// Below the storage boundary these fixtures supply the same observations
// that a pinned and independently drained delivery would carry.
func (f *receivedFixture) inspected(t *testing.T) inspectedImport {
	t.Helper()
	n := uint64(f.scope.Volume)
	v := PrivateImportReceipt{
		receiptStore: f.b.store, receiptScope: f.scope,
		receiptDomain:  claimedWorkerDomain{expectedDomain: strings.Repeat("1", 64)},
		receiptDurable: 2, receiptMember: receivedMember{
			Epoch: f.scope.Epoch, ProjectID: uint32(n), RootInode: 2 * n, MarkerInode: 2*n + 1, TreeSHA256: strings.Repeat("7", 64),
		},
	}
	return inspectedImport{inspectedDrain: DrainedImport{drainedReceipt: v}, inspectionContext: t.Context()}
}

func TestReceiptJournalPreservesOrderedPrefix(t *testing.T) {
	f := newReceivedFixture(t)
	s := f.b.store
	charge := f.b.pool.destinations.total
	budget := f.b.pool.destinations.budget
	f.dirty(t)
	first := f.inspected(t)
	require.NoError(t, s.recordPrivateImport(first))
	snapshot, epochs := f.b.snapshot(t), epochRows(t, s, importEpochs)
	require.NoError(t, s.recordPrivateImport(first))
	require.Equal(t, snapshot, f.b.snapshot(t))
	require.Equal(t, epochs, epochRows(t, s, importEpochs))
	f.denyRefund(t)
	f.scope.Epoch++
	require.NoError(t, s.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
	f.expectRefusal(t, func() error { return s.recordPrivateImport(first) })
	f.scope.Epoch++
	f.scope.Volume++
	f.dirty(t)
	second := f.inspected(t)
	for _, change := range []func(*PrivateImportReceipt){
		func(v *PrivateImportReceipt) { v.receiptDurable++ },
		func(v *PrivateImportReceipt) { v.receiptMember.ProjectID = 1 },
		func(v *PrivateImportReceipt) { v.receiptMember.RootInode = 2 },
		func(v *PrivateImportReceipt) { v.receiptMember.MarkerInode = 3 },
		func(v *PrivateImportReceipt) { v.receiptMember.MarkerInode = 2 },
		func(v *PrivateImportReceipt) { v.receiptMember.RootInode = 3 },
	} {
		bad := second
		change(&bad.inspectedDrain.drainedReceipt)
		f.expectRefusal(t, func() error {
			err := s.recordPrivateImport(bad)
			require.ErrorIs(t, err, ErrTransferConflict)
			return err
		})
	}
	require.NoError(t, s.recordPrivateImport(second))
	require.Equal(t, charge, f.b.pool.destinations.total)
	require.Equal(t, budget, f.b.pool.destinations.budget)
	f.reopen(t)
	f.expectRefusal(t, func() error { return f.b.store.recordPrivateImport(second) })
	row, err := f.b.store.heldDestination(f.b.store, f.scope.Source.Intent.Key(), f.scope.DestinationFence)
	require.NoError(t, err)
	require.Equal(t, workerReceived, row.importCheckpoint.Phase)
	require.Equal(t, &receivedPrefix{Durable: 2, Members: []receivedMember{
		first.inspectedDrain.drainedReceipt.receiptMember,
		second.inspectedDrain.drainedReceipt.receiptMember,
	}}, row.Received)
	f.denyRefund(t)
}

func TestReceiptJournalRejectsStaleEvidence(t *testing.T) {
	f := newReceivedFixture(t)
	s := f.b.store
	original := f.inspected(t)
	refuse := func(i inspectedImport, want error) {
		t.Helper()
		f.expectRefusal(t, func() error {
			err := s.recordPrivateImport(i)
			require.ErrorIs(t, err, want)
			return err
		})
	}
	refuse(inspectedImport{}, ErrTransferConflict)
	refuse(original, ErrTransferConflict)
	require.NoError(t, f.admit(t, f.scope))
	refuse(original, ErrTransferConflict)
	require.NoError(t, f.edit(func(r *destinationRecord) {
		r.importCheckpoint.Phase = workerClaimed
		r.importCheckpoint.DomainSHA256 = strings.Repeat("1", 64)
	}))
	refuse(original, ErrTransferConflict)
	require.NoError(t, f.edit(func(r *destinationRecord) { r.importCheckpoint.Phase = workerDirty }))
	hold := f.b.pool.HoldUnaccountedFootprint()
	refuse(original, ErrResourceAccountingIncomplete)
	hold.Release()
	bad := original
	bad.inspectionContext = pastClaimDeadline{t.Context()}
	refuse(bad, context.DeadlineExceeded)
	type missing struct{ context.Context }
	bad.inspectionContext = (*missing)(nil)
	refuse(bad, ErrTransferConflict)
	bad = original
	bad.inspectedDrain.drainedReceipt.receiptDomain.expectedDomain = strings.Repeat("c", 64)
	refuse(bad, ErrTransferBusy)
	for _, change := range []func(*PrivateImportReceipt){
		func(v *PrivateImportReceipt) { v.receiptStore = nil },
		func(v *PrivateImportReceipt) { v.receiptScope.Epoch++ },
		func(v *PrivateImportReceipt) { v.receiptScope.DestinationFence++ },
		func(v *PrivateImportReceipt) { v.receiptScope.Source.SourceFence++ },
		func(v *PrivateImportReceipt) { v.receiptScope.LayoutSHA256 = strings.Repeat("f", 64) },
		func(v *PrivateImportReceipt) { v.receiptScope.Volume++ },
		func(v *PrivateImportReceipt) { v.receiptMember.Epoch++ },
		func(v *PrivateImportReceipt) { v.receiptMember.ProjectID = 0 },
		func(v *PrivateImportReceipt) { v.receiptMember.ProjectID = math.MaxUint32 },
		func(v *PrivateImportReceipt) { v.receiptMember.RootInode = v.receiptMember.MarkerInode },
		func(v *PrivateImportReceipt) { v.receiptMember.TreeSHA256 = "" },
		func(v *PrivateImportReceipt) { v.receiptDurable = 0 },
		func(v *PrivateImportReceipt) { v.receiptDurable = math.MaxInt },
	} {
		bad = original
		change(&bad.inspectedDrain.drainedReceipt)
		refuse(bad, ErrTransferConflict)
	}
	require.NoError(t, s.recordPrivateImport(original))
	for _, change := range []func(*PrivateImportReceipt){
		func(v *PrivateImportReceipt) { v.receiptMember.ProjectID++ },
		func(v *PrivateImportReceipt) { v.receiptMember.RootInode += 10 },
		func(v *PrivateImportReceipt) { v.receiptMember.MarkerInode += 10 },
		func(v *PrivateImportReceipt) { v.receiptMember.TreeSHA256 = strings.Repeat("b", 64) },
		func(v *PrivateImportReceipt) { v.receiptDurable-- },
	} {
		bad = original
		change(&bad.inspectedDrain.drainedReceipt)
		refuse(bad, ErrTransferConflict)
	}
	f.denyRefund(t)
}

// Force cancellation at a particular journal check, without sleeps or
// replacing a production transaction function.
type receiptDeadline struct {
	context.Context
	remaining int
	cancel    context.CancelFunc
}

func (d *receiptDeadline) Err() error {
	d.remaining--
	if d.remaining == 0 {
		d.cancel()
	}
	return d.Context.Err()
}

func TestReceiptJournalLostReply(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	s := f.b.store
	for _, at := range []int{2, 3} {
		ctx, cancel := context.WithCancel(t.Context())
		i := f.inspected(t)
		i.inspectionContext = &receiptDeadline{Context: ctx, remaining: at, cancel: cancel}
		err := s.recordPrivateImport(i)
		cancel()
		require.ErrorIs(t, err, context.Canceled)
		r, err := s.heldDestination(s, f.scope.Source.Intent.Key(), f.scope.DestinationFence)
		require.NoError(t, err)
		if at == 2 {
			require.Nil(t, r.Received)
			require.Equal(t, workerDirty, r.importCheckpoint.Phase)
		} else {
			require.Len(t, r.Received.Members, 1)
			require.Equal(t, workerReceived, r.importCheckpoint.Phase)
		}
	}
	require.NoError(t, s.recordPrivateImport(f.inspected(t)))
	f.denyRefund(t)
}

func TestReceiptJournalConcurrentReplay(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	i := f.inspected(t)
	start := make(chan struct{})
	var wg sync.WaitGroup
	var results [6]error
	for k := range results {
		wg.Go(func() {
			<-start
			results[k] = f.b.store.recordPrivateImport(i)
		})
	}
	close(start)
	wg.Wait()
	for _, err := range results {
		require.NoError(t, err)
	}
	f.reopen(t)
	r, err := f.b.store.heldDestination(f.b.store, f.scope.Source.Intent.Key(), f.scope.DestinationFence)
	require.NoError(t, err)
	require.Len(t, r.Received.Members, 1)
	require.Equal(t, workerReceived, r.importCheckpoint.Phase)
	f.denyRefund(t)
}

// A bound booking and a retained booking have the same journal
// obligations, including a retry after an acknowledgment was lost.
func TestReceiptJournalBoundReplay(t *testing.T) {
	f, request, _ := newDirtyBoundFixture(t)
	s := f.b.store
	i := f.inspected(t)
	charge := f.b.pool.destinations.total
	require.NoError(t, s.recordPrivateImport(i))
	row, epochs := f.b.snapshot(t), epochRows(t, s, importEpochs)
	require.NoError(t, s.recordPrivateImport(i))
	hold := f.b.pool.HoldUnaccountedFootprint()
	err := s.recordPrivateImport(i)
	hold.Release()
	require.ErrorIs(t, err, ErrResourceAccountingIncomplete)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped := i
	stopped.inspectionContext = &receiptDeadline{Context: ctx, remaining: 2, cancel: cancel}
	require.ErrorIs(t, s.recordPrivateImport(stopped), context.Canceled)
	expired := i
	expired.inspectionContext = pastClaimDeadline{t.Context()}
	require.ErrorIs(t, s.recordPrivateImport(expired), context.DeadlineExceeded)
	other := newReceivedFixture(t)
	require.ErrorIs(t, other.b.store.recordPrivateImport(i), ErrTransferConflict)

	_, refund := f.b.liveCommands(t, request)
	require.ErrorIs(t, s.AbortRunningDestination(refund), ErrTransferBusy)
	require.NoError(t, s.recordPrivateImport(i))
	require.Equal(t, charge, f.b.pool.destinations.total)
	require.Equal(t, row, f.b.snapshot(t))
	require.Equal(t, epochs, epochRows(t, s, importEpochs))
	f.b.reopen(t, testDestinationConfig())
	require.Equal(t, charge, f.b.pool.destinations.total)
	require.Equal(t, epochs, epochRows(t, f.b.store, importEpochs))
	require.ErrorIs(t, f.b.store.recordPrivateImport(i), ErrTransferConflict)
	_, refund = f.b.liveCommands(t, request)
	require.ErrorIs(t, f.b.store.AbortRunningDestination(refund), ErrTransferBusy)
}

func TestReceiptJournalRejectsClearedPredecessor(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	i := f.inspected(t)
	require.NoError(t, f.edit(func(r *destinationRecord) { r.importCheckpoint.Phase = workerCleared }))
	f.expectRefusal(t, func() error {
		err := f.b.store.recordPrivateImport(i)
		require.ErrorIs(t, err, ErrTransferConflict)
		return err
	})
}

func TestReceiptJournalCheckpointFitsSlot(t *testing.T) {
	// The variable-length prefix is charged against the booking.
	// The separate epoch slot pays for the key and the full checkpoint.
	digest := strings.Repeat("f", 64)
	e := epochCheckpoint{Phase: workerReceived, Epoch: math.MaxUint64, Volume: backend.MaxOperationQuantity,
		SetSHA256: digest, DomainSHA256: digest, Checksum: digest}
	require.True(t, importEpochs.validWorker(e))
	body, err := json.Marshal(e)
	require.NoError(t, err)
	key := newReceivedFixture(t).scope.Source.Intent.Key()
	require.LessOrEqual(t, len(key)+len(body), epochSlot)
}

func TestReceiptJournalDistinguishesDamagedRow(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	s := f.b.store
	i := f.inspected(t)
	require.ErrorIs(t, (*RetentionStore)(nil).recordPrivateImport(i), ErrTransferConflict)
	require.NoError(t, s.recordPrivateImport(i))
	key := f.scope.Source.Intent.Key()
	require.NoError(t, s.update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(importEpochs))
		var row epochCheckpoint
		if err := json.Unmarshal(b.Get([]byte(key)), &row); err != nil {
			return err
		}
		row.Checksum = strings.Repeat("0", 64)
		raw, err := json.Marshal(row)
		if err != nil {
			return err
		}
		return b.Put([]byte(key), raw)
	}))
	f.expectRefusal(t, func() error {
		err := s.recordPrivateImport(i)
		require.ErrorIs(t, err, errInvalidCheckpoint)
		return err
	})
}

func TestReceiptJournalRefusesRevokedAdmission(t *testing.T) {
	f := newReceivedFixture(t)
	require.NoError(t, f.admit(t, f.scope))
	s := f.b.store
	require.NoError(t, s.DrainRetainedImport(f.receipt, f.b.drain(t, f.scope)))
	f.expectRefusal(t, func() error {
		err := s.recordPrivateImport(f.inspected(t))
		require.ErrorIs(t, err, ErrTransferConflict)
		return err
	})
}
