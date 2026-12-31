//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
)

// The booking has two durable db instances and one web instance without
// a volume. Complete member one, then run the real second worker claim.
// A faulty adapter should not get a pin for an already recorded project.
func TestIntegration_XFS_ImportDistinctMembers(t *testing.T) {
	rig := newTransferRig(t)
	for _, kind := range []string{"duplicate-project", "too-few", "too-many", "separate", "before-effect", "above-limit"} {
		t.Run(kind, func(t *testing.T) {
			p := rig.prepare(t, 4, 32)
			require.Len(t, p.bookedTarget.Items, 2)
			require.Equal(t, 2, p.selected.durableCount)
			p.recordVolume(t)
			p.drainClaimedSender(t)
			first, id := p.stage(t)
			before := p.destination.pool.Stats()
			next := p.scope
			next.Epoch++
			next.Volume++
			q := rig.secondMember(t, p, next)
			defer q.cancelSender()
			selected, err := q.destPlan.selectInstance(next)
			require.NoError(t, err)
			store := q.destination.backend.retentionStore
			count := selected.durableCount
			require.Equal(t, 2, count)
			project := uint32(31)
			if project == id {
				project++
			}
			switch kind {
			case "duplicate-project":
				project = id
			case "too-few", "before-effect":
				count = 1
			case "too-many":
				count = 3
			case "above-limit":
				count = math.MaxInt
			}
			dir, err := os.MkdirTemp(rig.to, "new-member-")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
			marker := filepath.Join(dir, projectIDFile)
			require.NoError(t, os.WriteFile(marker, []byte(fmt.Sprint(project)), 0o600))
			d, err := os.Open(dir)
			require.NoError(t, err)
			defer d.Close()
			m, err := os.Open(marker)
			require.NoError(t, err)
			defer m.Close()
			stop := errors.New("finished stage probe")
			var entered bool
			entries, err := os.ReadDir(q.staging.dataPath)
			require.NoError(t, err)
			err = q.receiver.ReceiveAndRecord(p.ctx, func(work context.Context, scope migration.Transfer, permit shared.ReceivePermit) (shared.ComparedStage, error) {
				entered = true
				require.Equal(t, next, scope)
				if kind == "before-effect" || kind == "above-limit" {
					selected.durableCount = count
					err := withImportFiles(func(files *importFiles) error {
						_, err := q.preparer.preparePrivate(work, selected, permit.Preparation(), files)
						return err
					})
					return shared.ComparedStage{}, err
				}
				dev := q.staging.scannedVolumeRoot.Device
				receipt, err := permit.Preparation().WithStage(work, store, scope, dev, func(g shared.StageGuard) error {
					pin, err := g.PinStage(store, scope, dev, d, m, shared.StageLayout{Bindings: selected.instanceVolume.durableBindings, ProjectID: project, Durable: count})
					if err == nil {
						require.NotZero(t, pin)
						return stop
					}
					require.Zero(t, pin)
					return err
				})
				require.Zero(t, receipt)
				return shared.ComparedStage{}, err
			}, func(context.Context, migration.Transfer) (migration.DrainImport, error) {
				t.Fatal("incomplete stage reached drain")
				return migration.DrainImport{}, nil
			})
			require.True(t, entered)
			switch kind {
			case "before-effect", "above-limit":
				require.ErrorIs(t, err, errImportSetup)
			case "separate":
				require.ErrorIs(t, err, stop)
			default:
				require.ErrorIs(t, err, shared.ErrTransferConflict)
			}
			after, err := os.ReadDir(q.staging.dataPath)
			require.NoError(t, err)
			require.Equal(t, entries, after)
			require.Empty(t, q.staging.liveImports)
			require.Equal(t, before, p.destination.pool.Stats())
			q.receiverProbe.RequireIdle(t)
			checkRetainedTree(t, first)
		})
	}
}
