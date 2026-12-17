//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
)

// Stop at each storage recheck between comparison and attestation. The
// worker has already delivered the tree. No failure may report a usable
// comparison, discard either copy, or make the private stage visible.
func TestIntegration_XFS_PrivateImportSync(t *testing.T) {
	rig := newTransferRig(t)
	for _, tc := range []struct {
		name     string
		stop     int
		closePin bool
	}{
		{"success", 0, false},
		{"before-marker", 1, false},
		{"before-update", 2, false},
		{"before-root-sync", 3, false},
		{"before-parent-sync", 4, false},
		{"postcheck", 5, false},
		{"marker-io", 1, true},
		{"root-io", 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stop := tc.stop
			p := rig.prepare(t, 4, 32)
			var dir, marker *os.File
			var path string
			prepare := p.preparer.preparePrivate
			p.preparer.preparePrivate = func(ctx context.Context, selected plannedInstance, permit shared.StagePermit, files *importFiles) (freshImport, error) {
				stage, err := prepare(ctx, selected, permit, files)
				if err == nil {
					dir, marker = files.heldDirectory, files.heldMarker
					path = filepath.Join(p.staging.dataPath, stage.freshName.value())
				}
				return stage, err
			}

			// Leave all worker and outer postchecks intact. Observe only
			// the storage owner's checks inside the live sync window.
			var observing atomic.Int32
			receive := p.preparer.receivePrivate
			p.preparer.receivePrivate = func(ctx context.Context, d importDelivery, permit shared.ReceivePermit) (shared.ComparedStage, error) {
				check := d.deliveryView.observeImport
				d.deliveryView.observeImport = func(ctx context.Context, phase importContents) error {
					observing.Add(1)
					defer observing.Add(-1)
					return check(ctx, phase)
				}
				return receive(ctx, d, permit)
			}
			var times []time.Time
			var dataTime, markerTime time.Time
			var step context.Context
			lost := errors.New("storage lost during private stage sync")
			refresh := p.preparer.importInspection.refreshBackend
			p.preparer.importInspection.refreshBackend = func(ctx context.Context) error {
				if err := refresh(ctx); err != nil {
					return err
				}
				if observing.Load() != 0 {
					return nil
				}
				info, err := dir.Stat()
				if err != nil {
					return err
				}
				times = append(times, info.ModTime())
				if step == nil {
					step = ctx
					data, err := os.Stat(filepath.Join(path, "data", "state"))
					if err != nil {
						return err
					}
					project, err := marker.Stat()
					if err != nil {
						return err
					}
					dataTime, markerTime = data.ModTime(), project.ModTime()
				}
				if ctx != step || ctx.Err() != nil {
					return errors.New("left the receiving mutation step")
				}
				if len(times) == stop && !tc.closePin {
					return lost
				}
				return nil
			}

			// Close one original descriptor after its last successful
			// inspection, under the same lock as the next Sync. A later
			// storage rejection cannot satisfy the syscall assertion.
			var broken *os.File
			if tc.closePin {
				live := p.preparer.importInspection.stillLocal
				p.preparer.importInspection.stillLocal = func(ctx context.Context) error {
					if err := live(ctx); err != nil {
						return err
					}
					if observing.Load() == 0 && len(times) == stop && broken == nil {
						broken = marker
						if stop == 3 {
							broken = dir
						}
						return broken.Close()
					}
					return nil
				}
			}

			got, sendErr, recvErr := p.exchange()
			require.NoError(t, sendErr, "receiver error %v", recvErr)
			if stop == 0 {
				require.NoError(t, recvErr)
				require.NotZero(t, got)
				require.Len(t, times, 5)
			} else {
				if tc.closePin {
					require.NotNil(t, broken)
					var failed *os.PathError
					require.ErrorAs(t, recvErr, &failed)
					require.Equal(t, "sync", failed.Op)
					require.Equal(t, broken.Name(), failed.Path)
					require.ErrorIs(t, failed, os.ErrClosed)
				} else {
					require.ErrorIs(t, recvErr, lost)
				}
				require.Zero(t, got)
				require.Len(t, times, stop)
			}
			require.Error(t, step.Err(), "mutation step still live after return")
			require.NoError(t, p.ctx.Err())
			for _, f := range []*os.File{dir, marker} {
				_, err := f.Stat()
				require.ErrorIs(t, err, os.ErrClosed)
			}
			dest, _ := p.stage(t)
			require.Equal(t, path, dest)
			stat := func(parts ...string) time.Time {
				t.Helper()
				entry, err := os.Stat(filepath.Join(append([]string{dest}, parts...)...))
				require.NoError(t, err)
				return entry.ModTime()
			}
			// The second barrier changes the private root once. Neither
			// the marker nor the tenant file should change.
			final := stat()
			for i, stamp := range times {
				if i < 2 {
					require.Equal(t, times[0], stamp)
				} else {
					require.NotEqual(t, times[0], stamp)
					require.Equal(t, final, stamp)
				}
			}
			require.Equal(t, times[len(times)-1], final)
			require.Equal(t, markerTime, stat(projectIDFile))
			require.Equal(t, dataTime, stat("data", "state"))
			checkRetainedTree(t, dest)
			p.unchanged(t)
		})
	}
}
