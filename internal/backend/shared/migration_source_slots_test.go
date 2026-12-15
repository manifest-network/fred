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
	conflict := live
	conflict.Intent = nextSourceRequest(t, live.Intent)
	_, err = f.settlement.PinRunningSource(f.pin(t, conflict))
	require.ErrorIs(t, err, ErrRunningSourceConflict)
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
	other := newRunningFixture(t, oneRunningSlot())
	require.NoError(t, other.stores.retentions.update(func(tx *bolt.Tx) error {
		j, err := tx.CreateBucket(migrationSourcesBucket)
		if err != nil {
			return err
		}
		require.Zero(t, j.Sequence())
		_, err = slot.allocateSourceFence(store, j, i)
		require.ErrorIs(t, err, ErrRunningSourceConflict)
		require.Zero(t, j.Sequence())
		return nil
	}))
	rollback := errors.New("test rollback")
	err = store.update(func(tx *bolt.Tx) error {
		j, err := tx.CreateBucket(migrationSourcesBucket)
		if err != nil {
			return err
		}
		foreign := nextSourceRequest(t, i)
		_, err = slot.allocateSourceFence(store, j, foreign)
		require.ErrorIs(t, err, ErrRunningSourceConflict)
		wrong := tx.Bucket(retentionBucketName)
		require.NotNil(t, wrong)
		require.Zero(t, wrong.Sequence())
		_, err = slot.allocateSourceFence(store, wrong, i)
		require.Zero(t, wrong.Sequence())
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

func TestRunningMigrationLastSlotWaitsForExclusion(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	live := f.seed(t, "in-flight")
	stopped := f.seed(t, "ready").Intent
	claim := admitSettlementClose(t, f.settlement, stopped.SourceLease, true)
	ok, err := f.settlement.RecordRetention(claim, "app", []string{"fred-retained-" + stopped.SourceLease + "-app-0"})
	require.NoError(t, err)
	require.True(t, ok)
	proof, err := f.settlement.ProveRetention(claim)
	require.NoError(t, err)
	_, err = completeRetainedForTest(f.settlement, claim, proof)
	require.NoError(t, err)
	request, err := f.stores.retentions.ObserveRetainedSource(stopped)
	require.NoError(t, err)
	cmd, err := f.verifier.VerifyPin(f.signed(t, request, migration.PinPath))
	require.NoError(t, err)
	require.NoError(t, f.stores.retentions.update(func(tx *bolt.Tx) error {
		j, err := tx.CreateBucket(migrationSourcesBucket)
		if err != nil {
			return err
		}
		return j.SetSequence(maxAuthoritativeInspectionRows - 1)
	}))
	pin, err := f.settlement.PinRunningSource(f.pin(t, live))
	require.NoError(t, err)
	b := runningBinding(live, pin)
	require.NoError(t, f.settlement.ArmRunningClose(pin, f.arm(t, b)))
	require.ErrorIs(t, f.settlement.AbortRunningSource(f.abort(t, live)), ErrCloseSubmissionPending)
	denied, err := f.settlement.PinRetainedSource(cmd)
	require.ErrorContains(t, err, "journal is full")
	require.Zero(t, denied)
	unchanged, err := f.stores.retentions.ObserveRetainedSource(stopped)
	require.NoError(t, err)
	require.Equal(t, request, unchanged)
	require.NoError(t, f.settlement.ExcludeRunningClose(f.exclude(t, b)))
	final, err := f.settlement.PinRetainedSource(cmd)
	require.NoError(t, err)
	require.Equal(t, uint64(maxAuthoritativeInspectionRows), final.Fence())
}

func TestRunningMigrationStartupCountsPromisesOnce(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	live := f.seed(t, "last")
	_, err := f.settlement.PinRunningSource(f.pin(t, live))
	require.NoError(t, err)
	store := f.stores.retentions
	// Simulate a stale retention snapshot whose locally valid sequence
	// already accounts for every available slot. Check the composition
	// boundary directly without generating a hundred thousand records.
	require.NoError(t, store.update(func(tx *bolt.Tx) error {
		j, err := tx.CreateBucket(migrationSourcesBucket)
		if err != nil {
			return err
		}
		return j.SetSequence(maxAuthoritativeInspectionRows)
	}))
	_, err = NewCloseSettlement(f.stores.callbacks, f.stores.releases, store)
	require.ErrorContains(t, err, "journal is full")
	// A materialized record consumes the promise. This checks accounting
	// independently of ownership validation, which must still reject junk.
	require.NoError(t, store.update(func(tx *bolt.Tx) error {
		return tx.Bucket(migrationSourcesBucket).Put([]byte(live.Intent.Key()), []byte("invalid"))
	}))
	require.NoError(t, f.settlement.verifySourceCapacity())
	_, err = NewCloseSettlement(f.stores.callbacks, f.stores.releases, store)
	require.Error(t, err)
}
