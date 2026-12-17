//go:build integration

package shared

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/fsidentity"
)

// An earlier Create or Start may attach a writer after a clean Docker
// list. Only its own settlement may remove the durable launch record.
func TestIntegration_WorkerExportReservations(t *testing.T) {
	p := newAdmissionPair(t)
	x, _ := p.paired(t)
	store := p.a.stores.retentions
	i := p.scope.Source.Intent
	enter := liveWorker(t, i.Source)
	require.NoError(t, enter(func(g workerGuard) error {
		l, err := g.claimExport(x)
		require.NoError(t, err)
		check := p.unchanged(t)
		dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
		row, err := store.PinnedSource(p.pin)
		require.NoError(t, err)
		require.Len(t, row.RetainedVolumeNames, 1)
		id := fsidentity.Identity{Device: dev, Inode: 17}
		other := fsidentity.Identity{Device: dev, Inode: 18}
		roots := map[string]fsidentity.Identity{row.RetainedVolumeNames[0]: id}
		var escaped ExportGuard
		err = l.exportPermit().WithSource(t.Context(), store, p.scope, dev, func(a ExportGuard) error {
			escaped = a
			inspect := func() error { return a.CheckReservations(store, p.scope, dev, roots) }
			require.NoError(t, inspect())
			require.ErrorIs(t, a.CheckReservations(store, p.scope, dev, nil), ErrTransferConflict)
			require.ErrorIs(t, a.CheckReservations(p.b.store, p.scope, dev, roots), ErrTransferConflict)
			r := volumeLaunchDebtRecord{Schema: 1, Backend: i.Source.Backend, StorageID: i.Source.StorageID, Kind: "operation", SubjectID: uuid.NewString(), LeaseUUID: uuid.NewString(), Volumes: []fsidentity.Identity{other}}
			key := []byte(volumeLaunchKey(r))
			write := func(data []byte) {
				t.Helper()
				require.NoError(t, p.a.settlement.callbacks.update(func(tx *bolt.Tx) error {
					bucket, err := tx.CreateBucketIfNotExists(volumeLaunchDebtBucketName)
					if err != nil {
						return err
					}
					if data == nil {
						return bucket.Delete(key)
					}
					return bucket.Put(key, data)
				}))
			}
			defer write(nil)
			verify := func(row volumeLaunchDebtRecord, want error) {
				t.Helper()
				data, err := json.Marshal(row)
				require.NoError(t, err)
				write(data)
				require.ErrorIs(t, inspect(), want)
				require.NoError(t, p.a.settlement.callbacks.view(func(tx *bolt.Tx) error {
					require.Equal(t, data, tx.Bucket(volumeLaunchDebtBucketName).Get(key))
					return nil
				}))
			}
			verify(r, nil)
			overlap := r
			overlap.Volumes = []fsidentity.Identity{id, other}
			verify(overlap, ErrTransferBusy)
			sameLease := r
			sameLease.LeaseUUID = i.SourceLease
			verify(sameLease, ErrTransferBusy)
			foreign := r
			foreign.Backend += "-other"
			verify(foreign, ErrTransferConflict)
			otherStore := r
			otherStore.StorageID = i.Destination.StorageID
			require.NotEqual(t, r.StorageID, otherStore.StorageID)
			verify(otherStore, ErrTransferConflict)
			write([]byte("{"))
			require.ErrorIs(t, inspect(), ErrTransferConflict)
			write(nil)
			return inspect()
		})
		require.NoError(t, err)
		require.ErrorIs(t, escaped.CheckReservations(store, p.scope, dev, roots), ErrTransferBusy)
		check()
		return nil
	}))
}
