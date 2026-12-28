package shared

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
)

func TestReceiptReaderRequiresLiveGroup(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	f.submit(t)
	s, ctx := f.b.store, t.Context()
	v, err := s.RecordedRetainedImport(ctx, f.receipt, 1)
	require.NoError(t, err)
	original := v
	var g workerGuard
	refuse := func(ctx context.Context, v RecordedImport, want error) {
		t.Helper()
		f.expectRefusal(t, func() error {
			p, err := g.claimRecordedReader(ctx, v)
			require.ErrorIs(t, err, want)
			require.Zero(t, p)
			return err
		})
	}
	refuse(ctx, RecordedImport{}, ErrTransferConflict)
	refuse(ctx, v, ErrTransferBusy)
	refuse(pastClaimDeadline{ctx}, v, context.DeadlineExceeded)
	v.recordedMember.ProjectID++
	refuse(ctx, v, ErrTransferConflict)
	require.ErrorIs(t, g.retireRecordedReader(ctx, pendingReader{}), ErrTransferConflict)
	require.NoError(t, f.edit(changeReaderForTest))
	refuse(ctx, original, ErrTransferBusy)
	r, _ := f.readerState(t)
	p, err := r.readerAt(s)
	require.NoError(t, err)
	require.Equal(t, original.recordedScope, p.pendingScope)
	require.Equal(t, uint64(1), p.pendingRevision)
	for _, tt := range []struct {
		ctx  context.Context
		want error
	}{
		{ctx, ErrTransferBusy}, {pastClaimDeadline{ctx}, context.DeadlineExceeded}, {nil, ErrTransferConflict},
	} {
		f.expectRefusal(t, func() error {
			err := g.retireRecordedReader(tt.ctx, p)
			require.ErrorIs(t, err, tt.want)
			return err
		})
	}
	require.NoError(t, f.edit(changeReaderForTest))
	refuse(ctx, original, ErrTransferConflict)
	require.ErrorIs(t, g.retireRecordedReader(ctx, p), ErrTransferConflict)
	r, _ = f.readerState(t)
	_, err = r.readerAt(s)
	require.ErrorIs(t, err, ErrTransferConflict)
}

// Rewrite only test fixtures, retaining both canonical encodings and
// the outer checksum. Exercise startup's cross-row validation independently
// of the transition check used at the ordinary transaction sink.
func (f *receivedFixture) rewriteReaderForTest(t *testing.T, change func(*destinationRecord)) {
	t.Helper()
	key := f.scope.Source.Intent.Key()
	require.NoError(t, f.b.store.db.Update(func(tx *bolt.Tx) error {
		r, _, err := readDestination(tx, key)
		if err != nil {
			return err
		}
		change(r)
		e := r.importCheckpoint
		if r.Phase != destinationSealed {
			r.Phase = e.importMarker()
		}
		raw, err := json.Marshal(r)
		if err != nil {
			return err
		}
		if err := tx.Bucket(migrationDestinationsBucket).Put([]byte(key), raw); err != nil {
			return err
		}
		e.Checksum, err = importEpochs.checksum(raw, e)
		if err != nil {
			return err
		}
		encoded, err := json.Marshal(e)
		if err != nil {
			return err
		}
		return tx.Bucket([]byte(importEpochs)).Put([]byte(key), encoded)
	}))
}

func TestReceiptReaderRevisionLimit(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	f.submit(t)
	f.rewriteReaderForTest(t, func(r *destinationRecord) { r.Received.ReaderRevision = math.MaxUint64 - 3 })
	f.reopen(t)
	require.NoError(t, f.edit(changeReaderForTest))
	f.reopen(t)
	require.NoError(t, f.edit(changeReaderForTest))
	f.reopen(t)
	r, _ := f.readerState(t)
	require.Equal(t, uint64(math.MaxUint64-1), r.Received.ReaderRevision)
	f.expectRefusal(t, func() error { return f.edit(changeReaderForTest) })
	v, err := f.b.store.RecordedRetainedImport(t.Context(), f.receipt, 1)
	require.NoError(t, err)
	_, err = (workerGuard{}).claimRecordedReader(t.Context(), v)
	require.ErrorIs(t, err, ErrTransferConflict)
	f.denyRefund(t)
}

func TestReceiptReaderRejectsInconsistentReopen(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(*destinationRecord)
	}{
		{"idle-with-hold", func(r *destinationRecord) { r.importCheckpoint.Reading = readerFixtureHold() }},
		{"active-without-hold", func(r *destinationRecord) { r.Received.ReaderRevision = 1 }},
		{"no-successor", func(r *destinationRecord) { changeReaderForTest(r); r.Received.ReaderRevision = math.MaxUint64 }},
		{"invalid-domain", func(r *destinationRecord) {
			changeReaderForTest(r)
			r.importCheckpoint.Reading.GroupSHA256 = strings.Repeat("0", 64)
		}},
		{"uncommitted-member", func(r *destinationRecord) { changeReaderForTest(r); r.importCheckpoint.Reading.Ordinal = 2 }},
		{"missing-device", func(r *destinationRecord) { changeReaderForTest(r); r.importCheckpoint.Reading.DeviceMajor = 0 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newReceivedFixture(t)
			f.dirty(t)
			f.submit(t)
			require.ErrorIs(t, f.invalidReaderRestart(t, tt.change), errInvalidCheckpoint)
		})
	}
}

func (f *receivedFixture) invalidReaderRestart(t *testing.T, change func(*destinationRecord)) error {
	t.Helper()
	b := f.b
	before := b.pool.Stats()
	f.rewriteReaderForTest(t, change)
	require.Error(t, b.store.Healthy())
	require.Equal(t, before, b.pool.Stats())
	authority := b.store.migrationAuthority
	require.NoError(t, b.store.Close())
	cfg := testDestinationConfig()
	empty := cfg.Pool.Stats()
	got, err := OpenIdentityBoundRetentionStore(RetentionStoreConfig{DBPath: b.stores.retentionPath, MigrationAuthority: authority, Destination: cfg}, b.stores.storage, b.stores.gate)
	require.Error(t, err)
	require.Nil(t, got)
	require.Equal(t, empty, cfg.Pool.Stats())
	return err
}
