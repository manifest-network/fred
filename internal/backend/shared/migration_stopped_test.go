package shared

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
)

func (f *runningFixture) stopForMigration(t *testing.T, armed, cancel bool) migration.CloseBinding {
	t.Helper()
	return f.stopRunningForTest(t, f.seed(t, "custody"), armed, cancel)
}

func (f *runningFixture) stopRunningForTest(t *testing.T, live migration.RunningSource, armed, cancel bool) migration.CloseBinding {
	t.Helper()
	pin, err := f.settlement.PinRunningSource(f.pin(t, live))
	require.NoError(t, err)
	return f.finishRunningForTest(t, pin, runningBinding(live, pin), armed, cancel)
}

func (f *runningFixture) finishRunningForTest(t *testing.T, pin RunningSourcePin, binding migration.CloseBinding, armed, cancel bool) migration.CloseBinding {
	t.Helper()
	live := binding.Source
	if armed {
		require.NoError(t, f.settlement.ArmRunningClose(pin, f.arm(t, binding)))
	}
	lease := live.Intent.SourceLease
	claim, err := advanceCloseGenerationForTest(f.settlement, admitSettlementClose(t, f.settlement, lease, true))
	require.NoError(t, err)
	ok, err := f.settlement.RecordRetention(claim, "", []string{"fred-retained-" + lease + "-app-0"})
	require.NoError(t, err)
	require.True(t, ok)
	if cancel {
		require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, live)))
	}
	proof, err := f.settlement.ProveRetention(claim)
	require.NoError(t, err)
	require.NoError(t, f.stores.releases.deleteCloseHistory(claim))
	before := f.snapshot(t)
	_, err = f.settlement.ObserveStoppedSource(binding)
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	require.Equal(t, before, f.snapshot(t))
	f.requireSealingRefusal(t, binding)
	_, err = completeRetainedForTest(f.settlement, claim, proof)
	require.NoError(t, err)
	return binding
}

// Use the actual sealing identity even when the public observation
// refuses to disclose it. A signed guess at the exact row still needs a
// permanent close receipt and the original uncanceled submission.
func (f *runningFixture) requireSealingRefusal(t *testing.T, binding migration.CloseBinding) {
	t.Helper()
	var stopped migration.StoppedSource
	require.NoError(t, f.stores.retentions.view(func(tx *bolt.Tx) error {
		row, err := readMigrationSource(tx, binding.Source.Intent.Key())
		if err != nil {
			return err
		}
		require.NotNil(t, row)
		require.Equal(t, sourceSealing, row.Phase)
		stopped = migration.StoppedSource{
			Close: binding, CloseIntentID: row.CloseIntentID, RetentionFence: row.Fence,
			Generation: row.Request.Generation, RowSHA256: row.ProtectedSHA256,
		}
		return nil
	}))
	command := f.bindStopped(t, stopped)
	before, journal := f.snapshot(t), f.stoppedBytes(t)
	none, err := f.settlement.BindStoppedSource(command)
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	require.Zero(t, none)
	require.Equal(t, before, f.snapshot(t))
	require.Equal(t, journal, f.stoppedBytes(t))
}

func (f *runningFixture) bindStopped(t *testing.T, source migration.StoppedSource) migration.BindStopped {
	t.Helper()
	cmd, err := f.verifier.VerifyBindStopped(f.signed(t, source, migration.BindStoppedPath))
	require.NoError(t, err)
	return cmd
}

func (f *runningFixture) stoppedBytes(t *testing.T) map[string]string {
	t.Helper()
	before := map[string]string{}
	require.NoError(t, f.stores.retentions.view(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{migrationSourcesBucket, retentionBucketName} {
			bucket := tx.Bucket(name)
			if bucket == nil {
				continue
			}
			if err := bucket.ForEach(func(k, v []byte) error {
				before[string(name)+"/"+string(k)] = string(v)
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	}))
	return before
}

func TestBindStoppedSourceRechecksExactCohort(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	binding := f.stopForMigration(t, true, false)
	observed, err := f.settlement.ObserveStoppedSource(binding)
	require.NoError(t, err)
	before, prior := f.stoppedBytes(t), f.snapshot(t)
	foreignSource := binding
	foreignSource.Source.Intent.Source.StorageID = uuid.NewString()
	require.NoError(t, foreignSource.Validate())
	for _, bad := range []migration.CloseBinding{{}, foreignSource} {
		none, err := f.settlement.ObserveStoppedSource(bad)
		require.ErrorIs(t, err, ErrRunningSourceConflict)
		require.Zero(t, none)
		require.Equal(t, before, f.stoppedBytes(t))
		require.Equal(t, prior, f.snapshot(t))
	}
	for _, change := range []func(*migration.StoppedSource){
		func(s *migration.StoppedSource) { s.CloseIntentID = testLeaseUUID("other") },
		func(s *migration.StoppedSource) { s.Close.SourceFence++ },
		func(s *migration.StoppedSource) { s.Close.DestinationFence++ },
		func(s *migration.StoppedSource) { s.Close.TransactionSHA256 = strings.Repeat("9", 64) },
		func(s *migration.StoppedSource) { s.Close.Source.ReleaseVersion++ },
		func(s *migration.StoppedSource) { s.Close.Source.Intent.Destination.StorageID = uuid.NewString() },
		func(s *migration.StoppedSource) { s.RetentionFence++ },
		func(s *migration.StoppedSource) { s.Generation++ },
		func(s *migration.StoppedSource) { s.RowSHA256 = strings.Repeat("c", 64) },
	} {
		bad := observed
		change(&bad)
		none, err := f.settlement.BindStoppedSource(f.bindStopped(t, bad))
		require.ErrorIs(t, err, ErrRunningSourceConflict)
		require.Zero(t, none)
		require.Equal(t, before, f.stoppedBytes(t))
		require.Equal(t, prior, f.snapshot(t))
	}
	_, err = f.settlement.BindStoppedSource(migration.BindStopped{})
	require.Error(t, err)
	other := newRunningFixture(t, oneRunningSlot())
	foreign, err := other.verifier.VerifyBindStopped(f.signed(t, observed, migration.BindStoppedPath))
	require.NoError(t, err)
	_, err = f.settlement.BindStoppedSource(foreign)
	require.Error(t, err)
	require.Equal(t, before, f.stoppedBytes(t))
	cmd := f.bindStopped(t, observed)
	pin, err := f.settlement.BindStoppedSource(cmd)
	require.NoError(t, err)
	require.Equal(t, observed.RetentionFence, pin.Fence())
	held := f.stoppedBytes(t)
	again, err := f.settlement.BindStoppedSource(cmd)
	require.NoError(t, err)
	require.Equal(t, pin, again)
	require.Equal(t, held, f.stoppedBytes(t))
	require.Equal(t, prior, f.snapshot(t))
	cohort, err := f.stores.retentions.PinnedSource(pin)
	require.NoError(t, err)
	f.reopen(t, RunningSourceConfig{})
	_, err = f.stores.retentions.PinnedSource(pin)
	require.ErrorIs(t, err, ErrNotRestorable)
	_, err = f.settlement.BindStoppedSource(cmd)
	require.Error(t, err)
	after, err := f.settlement.ObserveStoppedSource(binding)
	require.NoError(t, err)
	require.Equal(t, observed, after)
	recovered, err := f.settlement.BindStoppedSource(f.bindStopped(t, observed))
	require.NoError(t, err)
	require.Equal(t, pin.Fence(), recovered.Fence())
	same, err := f.stores.retentions.PinnedSource(recovered)
	require.NoError(t, err)
	require.Equal(t, cohort, same)
	require.Equal(t, held, f.stoppedBytes(t))
}

func TestStoppedSourceRetainsOneChargeThroughSuccessors(t *testing.T) {
	for _, mode := range []string{"bound", "unarmed", "canceled during close"} {
		t.Run(mode, func(t *testing.T) {
			f := newRunningFixture(t, oneRunningSlot())
			b := f.stopForMigration(t, mode != "unarmed", mode == "canceled during close")
			snapshot, err := f.settlement.ObserveStoppedSource(b)
			var old RetainedSourcePin
			if mode == "bound" {
				require.NoError(t, err)
				old, err = f.settlement.BindStoppedSource(f.bindStopped(t, snapshot))
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrRunningSourceConflict)
				f.requireSealingRefusal(t, b)
			}
			require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, b.Source)))
			_, err = f.stores.retentions.PinnedSource(old)
			require.ErrorIs(t, err, ErrNotRestorable)
			i := b.Source.Intent
			f.reopen(t, oneRunningSlot())
			for generation := 1; generation <= 2; generation++ {
				i = nextSourceRequest(t, i)
				observed, err := f.stores.retentions.ObserveRetainedSource(i)
				require.NoError(t, err)
				cmd, err := f.verifier.VerifyPin(f.signed(t, observed, migration.PinPath))
				require.NoError(t, err)
				current, err := f.settlement.PinRetainedSource(cmd)
				require.NoError(t, err)
				require.Greater(t, current.Fence(), old.Fence())
				held := f.stoppedBytes(t)
				require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, b.Source)))
				if mode == "bound" {
					_, err = f.settlement.BindStoppedSource(f.bindStopped(t, snapshot))
					require.ErrorIs(t, err, ErrRunningSourceConflict)
				}
				require.Equal(t, held, f.stoppedBytes(t))
				row, err := f.stores.retentions.PinnedSource(current)
				require.NoError(t, err)
				require.Equal(t, generation, row.Generation)
				require.Equal(t, RetentionStatusMigrating, row.Status)
				require.Equal(t, i.Key(), row.MigrationKey)
				require.NoError(t, f.stores.retentions.Healthy())
				f.reopen(t, oneRunningSlot())
				owner := f.owner(t, i.SourceLease)
				require.Equal(t, b.SourceFence, owner.Fence)
				require.Equal(t, int64(1024), owner.DiskMB)
				cmd, err = f.verifier.VerifyPin(f.signed(t, observed, migration.PinPath))
				require.NoError(t, err)
				next, err := f.settlement.PinRetainedSource(cmd)
				require.NoError(t, err)
				require.Equal(t, current.Fence(), next.Fence())
				abort, err := f.verifier.VerifyAbortSource(f.signed(t, observed, migration.AbortSourcePath))
				require.NoError(t, err)
				require.NoError(t, f.settlement.AbortRetainedSource(abort))
				old = next
			}
			other := f.seed(t, "no-second-grant")
			_, err = f.settlement.PinRunningSource(f.pin(t, other))
			require.ErrorIs(t, err, backend.ErrInsufficientResources)
		})
	}
}

func TestBindStoppedRacesAbort(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	b := f.stopForMigration(t, true, false)
	snapshot, err := f.settlement.ObserveStoppedSource(b)
	require.NoError(t, err)
	cmd := f.bindStopped(t, snapshot)
	cancel := f.abort(t, b.Source)
	done := make(chan error, 1)
	go func() { done <- f.settlement.AbortRunningSource(cancel) }()
	pin, bindErr := f.settlement.BindStoppedSource(cmd)
	require.NoError(t, <-done)
	if bindErr != nil {
		require.ErrorIs(t, bindErr, ErrRunningSourceConflict)
	}
	_, err = f.stores.retentions.PinnedSource(pin)
	require.ErrorIs(t, err, ErrNotRestorable)
	_, err = f.settlement.BindStoppedSource(cmd)
	require.ErrorIs(t, err, ErrRunningSourceConflict)
	_, err = f.stores.retentions.ObserveRetainedSource(nextSourceRequest(t, b.Source.Intent))
	require.NoError(t, err)
}

func TestStoppedSourceRestartRejectsMissingOrForeignOrigin(t *testing.T) {
	for _, kind := range []string{"missing", "self", "wrong key", "wrong fence", "wrong close"} {
		t.Run(kind, func(t *testing.T) {
			f := newRunningFixture(t, oneRunningSlot())
			b := f.stopForMigration(t, false, false)
			require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, b.Source)))
			i := nextSourceRequest(t, b.Source.Intent)
			request, err := f.stores.retentions.ObserveRetainedSource(i)
			require.NoError(t, err)
			cmd, err := f.verifier.VerifyPin(f.signed(t, request, migration.PinPath))
			require.NoError(t, err)
			_, err = f.settlement.PinRetainedSource(cmd)
			require.NoError(t, err)
			require.NoError(t, f.stores.retentions.update(func(tx *bolt.Tx) error {
				r, err := readMigrationSource(tx, i.Key())
				if err != nil {
					return err
				}
				switch kind {
				case "missing":
					r.OriginKey = ""
				case "self":
					r.OriginKey = i.Key()
				case "wrong key":
					r.OriginKey = strings.Repeat("f", 64)
				default:
					r, err = readMigrationSource(tx, b.Source.Intent.Key())
					if err != nil {
						return err
					}
					if kind == "wrong fence" {
						r.RunningFence++
					} else {
						r.CloseIntentID = uuid.NewString()
					}
				}
				return writeMigrationSource(tx.Bucket(migrationSourcesBucket), *r)
			}))
			before := f.stoppedBytes(t)
			_, err = NewCloseSettlement(f.stores.callbacks, f.stores.releases, f.stores.retentions)
			require.Error(t, err)
			require.Equal(t, before, f.stoppedBytes(t))
		})
	}
}
