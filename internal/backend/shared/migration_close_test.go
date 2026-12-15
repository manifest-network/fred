package shared

import (
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
)

func (f *runningFixture) currentClose(t *testing.T, lease string) CloseIntentClaim {
	t.Helper()
	c, found, err := f.settlement.GetCloseIntent(lease)
	require.NoError(t, err)
	require.True(t, found)
	return c
}

func (f *runningFixture) owner(t *testing.T, lease string) runningRecord {
	t.Helper()
	var r runningRecord
	require.NoError(t, f.stores.callbacks.view(func(tx *bolt.Tx) error {
		current, err := runningOwner(tx, lease)
		require.NoError(t, err)
		require.NotNil(t, current)
		r = *current
		return r.verifyCloseHead(tx)
	}))
	return r
}

func TestProtectedMigrationCloseRecoversEveryJournalGap(t *testing.T) {
	for _, abort := range []string{"never", "pending", "closing", "recorded", "closed"} {
		t.Run(abort, func(t *testing.T) {
			cfg := oneRunningSlot()
			f := newRunningFixture(t, cfg)
			live := f.seed(t, "close")
			lease := live.Intent.SourceLease
			// The caller observed retention disabled before the pin.
			req, err := f.settlement.NewCloseRequest(lease, false)
			require.NoError(t, err)
			pin, err := f.settlement.PinRunningSource(f.pin(t, live))
			require.NoError(t, err)
			if abort == "pending" {
				require.NoError(t, f.settlement.ArmRunningClose(pin, f.arm(t, runningBinding(live, pin))))
				require.ErrorIs(t, f.settlement.AbortRunningSource(f.abort(t, live)), ErrCloseSubmissionPending)
			}
			entry, err := f.settlement.BeginClose(req)
			require.NoError(t, err)
			claim := entry.Claim()
			require.True(t, claim.RetainOnClose())
			again, err := f.settlement.BeginClose(req)
			require.NoError(t, err)
			require.Equal(t, claim.IntentID(), again.Claim().IntentID())
			if abort == "closing" {
				require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, live)))
			}
			f.reopen(t, cfg)
			claim = f.currentClose(t, lease)
			before := f.snapshot(t)
			_, err = completeDestroyedForTest(f.settlement, claim)
			require.ErrorIs(t, err, ErrRunningSourceConflict)
			_, err = f.stores.callbacks.ResolveCloseIntent(claim, backend.CallbackStatusDeprovisioned, "", true)
			require.Error(t, err)
			names := []string{"fred-retained-" + lease + "-app-0"}
			_, err = f.settlement.RecordRetention(claim, "unsafe", names)
			require.ErrorIs(t, err, ErrRunningSourceConflict)
			require.Equal(t, before, f.snapshot(t))
			claim, err = advanceCloseGenerationForTest(f.settlement, claim)
			require.NoError(t, err)
			subject, err := newClosePhysicalSubject(f.settlement, claim)
			require.NoError(t, err)
			require.True(t, subject.ProtectedRetention())
			_, err = f.settlement.ProtectedVolumeNames(ClosePhysicalSubject{})
			require.ErrorIs(t, err, ErrRunningSourceConflict)
			_, err = f.settlement.ProtectedVolumeNames(subject)
			require.ErrorIs(t, err, ErrNoRetention)
			_, err = NewCloseDestroyed(subject)
			require.ErrorIs(t, err, ErrRunningSourceConflict)
			ok, err := f.settlement.RecordRetention(claim, "changed", names)
			require.NoError(t, err)
			require.True(t, ok)
			planned, err := f.settlement.ProtectedVolumeNames(subject)
			require.NoError(t, err)
			require.Equal(t, names, planned)
			planned[0] = "changed"
			if abort == "recorded" {
				require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, live)))
			}
			row, err := f.stores.retentions.Get(lease)
			require.NoError(t, err)
			require.NotNil(t, row)
			require.Equal(t, RetentionStatusMigrating, row.Status)
			require.Empty(t, row.Partition)
			require.True(t, row.HoldsRetainedDisk())
			require.Equal(t, live.Intent.Key(), row.MigrationKey)
			_, err = f.stores.retentions.proveActive(lease)
			require.ErrorIs(t, err, ErrNotRestorable)
			proof, err := f.settlement.ProveRetention(claim)
			require.NoError(t, err)
			_, err = NewCloseRetained(subject, proof)
			require.NoError(t, err)
			_, err = f.settlement.RecordRetention(claim, "", []string{names[0] + "-extra"})
			require.ErrorIs(t, err, ErrRunningSourceConflict)
			retry, err := advanceCloseGenerationForTest(f.settlement, claim)
			require.NoError(t, err)
			_, err = f.settlement.ProtectedVolumeNames(subject)
			require.Error(t, err)
			next, err := newClosePhysicalSubject(f.settlement, retry)
			require.NoError(t, err)
			_, err = NewCloseRetained(next, proof)
			require.ErrorIs(t, err, ErrRunningSourceConflict)
			_, err = completeRetainedForTest(f.settlement, retry, proof)
			require.ErrorIs(t, err, ErrRunningSourceConflict)
			_, _, found, err := f.stores.releases.claimForClose(lease)
			require.NoError(t, err)
			require.True(t, found)
			f.reopen(t, cfg)
			claim = f.currentClose(t, lease)
			ok, err = f.settlement.RecordRetention(claim, "changed", names)
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, f.stores.releases.deleteCloseHistory(claim))
			// A crash after retiring the release cannot create a transfer pin.
			f.reopen(t, RunningSourceConfig{})
			require.True(t, f.owner(t, lease).closing())
			_, err = f.stores.retentions.ObserveRetainedSource(live.Intent)
			require.ErrorIs(t, err, ErrNotRestorable)
			claim = f.currentClose(t, lease)
			proof, err = f.settlement.ProveRetention(claim)
			require.NoError(t, err)
			callback, err := completeRetainedForTest(f.settlement, claim, proof)
			require.NoError(t, err)
			require.True(t, callback.Retained)
			if abort == "closed" {
				require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, live)))
			}
			f.reopen(t, cfg)
			current := f.owner(t, lease)
			require.Equal(t, pin.Fence(), current.Fence)
			require.Equal(t, claim.IntentID(), current.CloseIntentID)
			if abort == "never" || abort == "closed" {
				require.Equal(t, runningClosed, current.Phase)
			} else {
				require.Equal(t, runningCancelClosed, current.Phase)
				require.NoError(t, f.settlement.AbortRunningSource(f.abort(t, live)))
			}
			preserved, err := f.stores.retentions.Get(lease)
			require.NoError(t, err)
			require.Equal(t, row, preserved)
			other := f.seed(t, "other")
			_, err = f.settlement.PinRunningSource(f.pin(t, other))
			require.ErrorIs(t, err, backend.ErrInsufficientResources)
			require.NoError(t, f.stores.callbacks.Healthy())
			require.NoError(t, f.stores.retentions.Healthy())
			var stopped migrationSourceRecord
			require.NoError(t, f.stores.retentions.view(func(tx *bolt.Tx) error {
				r, err := readMigrationSource(tx, live.Intent.Key())
				require.NoError(t, err)
				stopped = *r
				return nil
			}))
			if abort == "never" {
				require.Equal(t, sourceSealing, stopped.Phase)
			} else {
				require.Equal(t, sourceRecoverable, stopped.Phase)
			}
			cmd, err := f.verifier.VerifyPin(f.signed(t, stopped.Request, migration.PinPath))
			require.NoError(t, err)
			_, err = f.settlement.PinRetainedSource(cmd)
			require.ErrorIs(t, err, ErrRunningSourceConflict)
		})
	}
}

func TestProtectedMigrationRejectsSkewedSnapshots(t *testing.T) {
	for _, kind := range []string{"retired before record", "lost callback owner", "other close", "other fence"} {
		t.Run(kind, func(t *testing.T) {
			f := newRunningFixture(t, oneRunningSlot())
			live := f.seed(t, "gap")
			lease := live.Intent.SourceLease
			_, err := f.settlement.PinRunningSource(f.pin(t, live))
			require.NoError(t, err)
			claim, err := advanceCloseGenerationForTest(f.settlement, admitSettlementClose(t, f.settlement, lease, true))
			require.NoError(t, err)
			switch kind {
			case "retired before record":
				require.NoError(t, f.stores.releases.deleteCloseHistory(claim))
			default:
				ok, err := f.settlement.RecordRetention(claim, "", []string{"fred-retained-" + lease + "-app-0"})
				require.NoError(t, err)
				require.True(t, ok)
				if kind == "lost callback owner" {
					// Simulate a valid older callback database predating the pin.
					require.NoError(t, f.stores.callbacks.update(func(tx *bolt.Tx) error {
						for _, name := range [][]byte{runningRequestsBucket, runningOwnersBucket} {
							if err := tx.DeleteBucket(name); err != nil {
								return err
							}
						}
						return tx.Bucket(callbackLeaseMutationUUIDSlotBucketName).Put([]byte(lease), []byte{1})
					}))
				} else {
					require.NoError(t, f.stores.retentions.update(func(tx *bolt.Tx) error {
						record, err := readMigrationSource(tx, live.Intent.Key())
						if err != nil {
							return err
						}
						if kind == "other close" {
							record.CloseIntentID = testLeaseUUID("unrelated")
						} else {
							record.RunningFence++
						}
						return writeMigrationSource(tx.Bucket(migrationSourcesBucket), *record)
					}))
				}
			}
			before := f.snapshot(t)
			_, err = NewCloseSettlement(f.stores.callbacks, f.stores.releases, f.stores.retentions)
			require.ErrorIs(t, err, ErrRunningSourceConflict)
			require.Equal(t, before, f.snapshot(t))
		})
	}
}

func TestProtectedMigrationUsesLastPromisedSlotOnlyOnce(t *testing.T) {
	f := newRunningFixture(t, oneRunningSlot())
	live := f.seed(t, "promised")
	lease := live.Intent.SourceLease
	store := f.stores.retentions
	require.NoError(t, store.update(func(tx *bolt.Tx) error {
		j, err := tx.CreateBucket(migrationSourcesBucket)
		if err != nil {
			return err
		}
		return j.SetSequence(maxAuthoritativeInspectionRows - 1)
	}))
	_, err := f.settlement.PinRunningSource(f.pin(t, live))
	require.NoError(t, err)
	claim, err := advanceCloseGenerationForTest(f.settlement, admitSettlementClose(t, f.settlement, lease, true))
	require.NoError(t, err)
	for range 2 {
		ok, err := f.settlement.RecordRetention(claim, "", []string{"fred-retained-" + lease + "-app-0"})
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, f.settlement.verifySourceCapacity())
		require.NoError(t, store.view(func(tx *bolt.Tx) error {
			require.Equal(t, uint64(maxAuthoritativeInspectionRows), tx.Bucket(migrationSourcesBucket).Sequence())
			return nil
		}))
	}
}
