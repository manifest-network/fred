package shared

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

func TestRunningMigrationLastSourceSlot(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	live := f.seed(t, "pinned")
	stopped := f.seed(t, "delayed")
	store := f.stores.retentions
	require.NoError(t, store.update(func(tx *bolt.Tx) error {
		journal, err := tx.CreateBucket(migrationSourcesBucket)
		if err != nil {
			return err
		}
		// Model 99,999 preceding fences without materializing their payload.
		return journal.SetSequence(maxAuthoritativeInspectionRows - 1)
	}))
	pin, err := f.settlement.PinRunningSource(f.pin(t, live))
	require.NoError(t, err)
	req := migration.RetainedSource{Intent: stopped.Intent, RowSHA256: strings.Repeat("4", 64)}
	cancel, err := f.verifier.VerifyAbortSource(f.signed(t, req, migration.AbortSourcePath))
	require.NoError(t, err)
	before := f.snapshot(t)
	require.ErrorContains(t, f.settlement.AbortRetainedSource(cancel), "journal is full")
	again, err := f.settlement.PinRunningSource(f.pin(t, live))
	require.NoError(t, err)
	require.Equal(t, pin.Fence(), again.Fence())
	require.Equal(t, before, f.snapshot(t))
	require.NoError(t, store.view(func(tx *bolt.Tx) error {
		journal := tx.Bucket(migrationSourcesBucket)
		require.Equal(t, uint64(maxAuthoritativeInspectionRows-1), journal.Sequence())
		require.Nil(t, journal.Get([]byte(req.Intent.Key())))
		return nil
	}))
	require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, live)))
	require.NoError(t, f.settlement.AbortRetainedSource(cancel))
	require.NoError(t, f.settlement.AbortRetainedSource(cancel))
	live.Intent = nextSourceRequest(t, live.Intent)
	unheld := f.snapshot(t)
	none, err := f.settlement.PinRunningSource(f.pin(t, live))
	require.ErrorContains(t, err, "journal is full")
	require.Zero(t, none)
	require.Equal(t, unheld, f.snapshot(t))
}

func TestRunningMigrationSourceSlotCannotBeSpentTwice(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	store := f.stores.retentions
	i := f.seed(t, "test").Intent
	unlock := f.settlement.lockMigrationSource(i.SourceLease)
	defer unlock()
	slot, err := f.settlement.sourceSlotFor(i)
	require.NoError(t, err)
	rollback := errors.New("test rollback")
	err = store.update(func(tx *bolt.Tx) error {
		j, err := tx.CreateBucket(migrationSourcesBucket)
		if err != nil {
			return err
		}
		foreign := nextSourceRequest(t, i)
		_, err = slot.allocateSourceFence(store, j, foreign)
		require.ErrorIs(t, err, ErrRunningSourceConflict)
		_, err = slot.allocateSourceFence(store, tx.Bucket(retentionBucketName), i)
		require.ErrorIs(t, err, ErrRunningSourceConflict)
		_, err = (sourceSlot{}).allocateSourceFence(store, j, i)
		require.ErrorIs(t, err, ErrRunningSourceConflict)
		require.Zero(t, j.Sequence())
		fence, err := slot.allocateSourceFence(store, j, i)
		require.NoError(t, err)
		require.Equal(t, uint64(1), fence)
		_, err = slot.allocateSourceFence(store, j, i)
		require.ErrorIs(t, err, ErrRunningSourceConflict)
		require.Equal(t, uint64(1), j.Sequence())
		return rollback
	})
	require.ErrorIs(t, err, rollback)
}
