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
	"github.com/manifest-network/fred/internal/fsidentity"
)

// Stop at each storage recheck between comparison and attestation. The
// worker has already delivered the tree. No failure may report a usable
// comparison, discard either copy, or make the private stage visible.
func TestIntegration_XFS_PrivateImportSync(t *testing.T) {
	rig := newTransferRig(t)
	type fault int
	const (
		noFault fault = iota
		refuseCheck
		revokeSync
		closePin
		loseParentAuthority
		loseParentSync
		replaceParent
	)
	for _, tc := range []struct {
		name  string
		stop  int
		fault fault
	}{
		{"success", 0, noFault},
		{"before-marker", 1, refuseCheck},
		{"before-update", 2, refuseCheck},
		{"before-root-sync", 3, refuseCheck},
		{"revoked-sync-grant", 3, revokeSync},
		{"authority-before-parent-open", 3, loseParentAuthority},
		{"substituted-parent", 3, replaceParent},
		{"before-parent-sync", 4, refuseCheck},
		{"after-parent-identity", 4, loseParentSync},
		{"postcheck", 5, refuseCheck},
		{"marker-io", 1, closePin},
		{"root-io", 3, closePin},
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
			var delivering atomic.Bool
			var observing atomic.Int32
			withinSync := func() bool {
				return delivering.Load() && observing.Load() == 0
			}
			var revoke context.CancelFunc
			receive := p.preparer.receivePrivate
			p.preparer.receivePrivate = func(ctx context.Context, d importDelivery, permit shared.ReceivePermit) (shared.ComparedStage, error) {
				check := d.deliveryView.observeImport
				d.deliveryView.observeImport = func(ctx context.Context, phase importContents) error {
					observing.Add(1)
					defer observing.Add(-1)
					return check(ctx, phase)
				}
				deliver := d.receiveAndSync
				d.receiveAndSync = func(bound context.Context, receiver shared.StageReceiver) (shared.SyncedStage, error) {
					delivering.Store(true)
					defer delivering.Store(false)
					if tc.fault != revokeSync {
						return deliver(bound, receiver)
					}
					work, cancel := context.WithCancel(bound)
					defer cancel()
					revoke = cancel
					return deliver(work, receiver)
				}
				return receive(ctx, d, permit)
			}
			var times []time.Time
			// Count checks between refreshes. Both sides of the parent
			// open and sync must independently observe local authority.
			var localAt [6]int
			if tc.fault == noFault {
				live := p.preparer.importInspection.stillLocal
				p.preparer.importInspection.stillLocal = func(ctx context.Context) error {
					if withinSync() {
						if len(times) >= len(localAt) {
							return errors.New("unexpected extra refresh during sync")
						}
						localAt[len(times)]++
					}
					return live(ctx)
				}
			}
			var dataTime, markerTime time.Time
			var step context.Context
			lost := errors.New("storage lost during private stage sync")
			refresh := p.preparer.importInspection.refreshBackend
			p.preparer.importInspection.refreshBackend = func(ctx context.Context) error {
				if err := refresh(ctx); err != nil {
					return err
				}
				if !withinSync() {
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
				if len(times) == stop && tc.fault == refuseCheck {
					return lost
				}
				return nil
			}

			// Close one original descriptor after its last successful
			// inspection, under the same lock as the next Sync. A later
			// storage rejection cannot satisfy the syscall assertion.
			var broken *os.File
			if tc.fault == closePin {
				live := p.preparer.importInspection.stillLocal
				p.preparer.importInspection.stillLocal = func(ctx context.Context) error {
					if err := live(ctx); err != nil {
						return err
					}
					if withinSync() && len(times) == stop && broken == nil {
						broken = marker
						if stop == 3 {
							broken = dir
						}
						return broken.Close()
					}
					return nil
				}
			}

			// Substitute the parent after the last inspection before root
			// sync. The original pins remain valid. A revoked authority
			// must win over the identity error from opening this path.
			parent := p.staging.dataPath
			moved := parent + "-held"
			localChecks := 0
			swapParent := tc.fault == loseParentAuthority || tc.fault == replaceParent
			renamed := false
			restoreParent := func() {
				t.Helper()
				if !renamed {
					return
				}
				if err := os.Remove(parent); !errors.Is(err, os.ErrNotExist) {
					require.NoError(t, err, "replacement must stay empty")
				}
				require.NoError(t, os.Rename(moved, parent))
				renamed = false
			}
			t.Cleanup(restoreParent)
			if swapParent || tc.fault == revokeSync || tc.fault == loseParentSync {
				live := p.preparer.importInspection.stillLocal
				p.preparer.importInspection.stillLocal = func(ctx context.Context) error {
					if !withinSync() || len(times) != stop {
						return live(ctx)
					}
					localChecks++
					if err := live(ctx); err != nil {
						return err
					}
					if tc.fault == loseParentSync {
						// The third local check follows mount and path verification.
						if localChecks == 3 {
							return lost
						}
						return nil
					}
					switch localChecks {
					case 2: // end of the pre-sync check
						if tc.fault == revokeSync {
							// The next grant check must fail before even
							// asking the storage owner to inspect the parent.
							revoke()
							return nil
						}
						if err := os.Rename(parent, moved); err != nil {
							return err
						}
						renamed = true
						return os.Mkdir(parent, 0o700)
					case 3: // after root sync, before opening the parent
						if tc.fault == loseParentAuthority {
							return lost
						}
					}
					return nil
				}
			}

			got, sendErr, recvErr := p.exchange()
			restoreParent()
			if swapParent || tc.fault == loseParentSync {
				require.Equal(t, 3, localChecks)
			}
			require.NoError(t, sendErr, "receiver error %v", recvErr)
			if stop == 0 {
				require.NoError(t, recvErr)
				require.NotZero(t, got)
				require.Len(t, times, 5)
				require.Equal(t, [6]int{1, 3, 3, 4, 4, 2}, localAt)
			} else {
				if tc.fault == closePin {
					require.NotNil(t, broken)
					var failed *os.PathError
					require.ErrorAs(t, recvErr, &failed)
					require.Equal(t, "sync", failed.Op)
					require.Equal(t, broken.Name(), failed.Path)
					require.ErrorIs(t, failed, os.ErrClosed)
				} else if tc.fault == revokeSync {
					require.ErrorIs(t, recvErr, context.Canceled)
					require.Equal(t, 2, localChecks)
				} else if tc.fault == replaceParent {
					require.ErrorIs(t, recvErr, fsidentity.ErrDirectoryIdentityChanged)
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
