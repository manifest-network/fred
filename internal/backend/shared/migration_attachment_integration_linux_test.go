//go:build integration

package shared

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/testutil"
)

func TestIntegration_WorkerStageAttachment(t *testing.T) {
	mount := testutil.SetupXFSLoopback(t)
	for _, scenario := range []string{"accepted", "no volumes", "over booking", "no project", "reserved project", "failed capture", "failed setup", "refused storage", "canceled", "detached receiver", "domain lost in storage"} {
		t.Run(scenario, func(t *testing.T) {
			// Bind io.max and the storage guard to the very same whole
			// loop device. The normal runner may use a partition for /tmp.
			t.Setenv("TMPDIR", mount)
			p := newAdmissionPair(t)
			_, y := p.paired(t)
			s, ctx := p.b.store, t.Context()
			domain, stop := context.WithCancel(ctx)
			defer stop()
			run := liveWorkerContext(t, domain, p.scope.Source.Intent.Destination)
			dir := t.TempDir()
			require.NoError(t, os.Chmod(dir, 0o700))
			path := filepath.Join(dir, volumetree.ProjectMarker)
			require.NoError(t, os.WriteFile(path, []byte("31"), 0o600))
			d, err := os.Open(dir)
			require.NoError(t, err)
			defer d.Close()
			m, err := os.Open(path)
			require.NoError(t, err)
			defer m.Close()
			var st unix.Stat_t
			require.NoError(t, unix.Fstat(int(d.Fd()), &st))
			paths, err := volumetree.Parse([]string{"/data"})
			require.NoError(t, err)
			layout := StageLayout{Bindings: paths, Durable: 1, ProjectID: 31}
			badLayout := true
			switch scenario {
			case "no volumes":
				layout.Durable = 0
			case "over booking":
				layout.Durable = 2
			case "no project":
				layout.ProjectID = 0
			case "reserved project":
				layout.ProjectID = math.MaxUint32
			default:
				badLayout = false
			}
			require.NoError(t, run(func(g workerGuard) error {
				l, err := g.claimImport(y)
				require.NoError(t, err)
				check := p.unchanged(t)
				dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
				require.Equal(t, dev, st.Dev)
				var pin StagePin
				var escaped StageGuard
				in := l.receivePermit()
				r, err := in.Preparation().WithStage(ctx, s, p.scope, dev, func(guard StageGuard) error {
					escaped = guard
					bad, err := guard.PinStage(s, p.scope, dev+1, d, m, layout)
					require.ErrorIs(t, err, ErrTransferConflict)
					require.Zero(t, bad)
					key := m
					if scenario == "failed capture" {
						key = d
					}
					pin, err = guard.PinStage(s, p.scope, dev, d, key, layout)
					if badLayout {
						require.ErrorIs(t, err, ErrTransferConflict)
						require.Zero(t, pin)
					} else if scenario == "failed capture" {
						require.Error(t, err)
						require.Zero(t, pin)
					} else {
						require.NoError(t, err)
						require.NotZero(t, pin)
					}
					copyOfGuard := guard
					again, err := copyOfGuard.PinStage(s, p.scope, dev, d, m, StageLayout{Bindings: paths, Durable: 1, ProjectID: 31})
					require.ErrorIs(t, err, ErrTransferBusy)
					require.Zero(t, again)
					if scenario == "failed setup" {
						return context.Canceled
					}
					return nil
				})
				if scenario == "failed setup" {
					require.ErrorIs(t, err, context.Canceled)
					require.Zero(t, r)
				} else {
					require.NoError(t, err)
				}
				bad, err := escaped.PinStage(s, p.scope, dev, d, m, layout)
				require.Error(t, err)
				require.Zero(t, bad)
				f := &checkedStageFixture{want: pin}
				if scenario == "detached receiver" {
					stop()
					out, err := in.WithReceiver(context.WithoutCancel(domain), r, pin, f, func(StageReceiver) (SyncedStage, error) {
						t.Fatal("used a retired domain")
						return SyncedStage{}, nil
					})
					require.ErrorIs(t, err, context.Canceled)
					require.Zero(t, out)
					require.Zero(t, f.emptyChecks)
					require.False(t, pin.pinnedSetup.setupAttached.Load())
					check()
					return nil
				}
				if scenario == "domain lost in storage" {
					// Simulate the interval before the work's cancellation callback runs.
					detached := context.WithoutCancel(domain)
					owner := cancelingStage{checkedStageFixture: f, stop: stop}
					out, err := l.attachStorage(detached, detached, r, pin, owner)
					require.ErrorIs(t, err, context.Canceled)
					require.Zero(t, out)
					require.Equal(t, 1, f.emptyChecks)
					require.True(t, pin.pinnedSetup.setupAttached.Load())
					check()
					return nil
				}
				none, err := l.attachStorage(ctx, ctx, r, StagePin{}, f)
				require.ErrorIs(t, err, ErrTransferConflict)
				require.Zero(t, none)
				none, err = l.attachStorage(ctx, ctx, StageReceipt{}, pin, f)
				require.ErrorIs(t, err, ErrTransferConflict)
				require.Zero(t, none)
				if badLayout || scenario == "failed capture" || scenario == "failed setup" {
					none, err = l.attachStorage(ctx, ctx, r, pin, f)
					require.ErrorIs(t, err, ErrTransferConflict)
					require.Zero(t, none)
					require.Zero(t, f.emptyChecks)
					check()
					return nil
				}
				other := *r.completedSetup
				none, err = l.attachStorage(ctx, ctx, StageReceipt{completedSetup: &other}, pin, f)
				require.ErrorIs(t, err, ErrTransferConflict)
				require.Zero(t, none)
				none, err = l.attachStorage(ctx, ctx, r, pin, (*checkedStageFixture)(nil))
				require.ErrorIs(t, err, ErrTransferConflict)
				require.Zero(t, none)
				require.Zero(t, f.emptyChecks)
				use, cancel := context.WithCancel(ctx)
				defer cancel()
				switch scenario {
				case "canceled":
					cancel()
				case "refused storage":
					f.stop = ErrTransferConflict
				}
				stage, err := l.attachStorage(use, use, r, pin, f)
				switch scenario {
				case "canceled":
					require.ErrorIs(t, err, context.Canceled)
					require.Zero(t, stage)
					require.Zero(t, f.emptyChecks)
				case "refused storage":
					require.ErrorIs(t, err, ErrTransferConflict)
					require.Zero(t, stage)
					require.Equal(t, 1, f.emptyChecks)
				default:
					require.NoError(t, err)
					require.ErrorIs(t, stage.CheckImportClaim(use, y.receiverLink, p.scope, worker.LaunchAttempt{}), ErrTransferBusy)
					require.Equal(t, 1, f.emptyChecks)
					require.NoError(t, g.idleGroup.WithExclusive(p.scope.Source.Intent.Destination, g.volumeDevice, func(x worker.Exclusive) error {
						got, err := stage.checkImportReturn(use, x, worker.ImportReturn{})
						require.ErrorIs(t, err, ErrTransferBusy)
						require.Zero(t, got)
						require.Equal(t, 1, f.emptyChecks)
						require.Zero(t, f.deliveredChecks)
						return nil
					}))
					require.ErrorIs(t, stage.checkStorage(use, 0), ErrTransferConflict)
					require.NoError(t, stage.checkStorage(use, worker.StageDelivered))
					require.Equal(t, 1, f.deliveredChecks)
					cancel()
					require.ErrorIs(t, stage.CheckImportClaim(ctx, y.receiverLink, p.scope, worker.LaunchAttempt{}), context.Canceled)
					got, err := stage.checkImportReturn(ctx, worker.Exclusive{}, worker.ImportReturn{})
					require.ErrorIs(t, err, context.Canceled)
					require.Zero(t, got)
					require.Equal(t, 1, f.deliveredChecks)
				}
				calls := *f
				none, err = l.attachStorage(ctx, ctx, r, pin, f)
				require.ErrorIs(t, err, ErrTransferBusy)
				require.Zero(t, none)
				require.Equal(t, calls, *f)
				check()
				return nil
			}))
		})
	}
}

type cancelingStage struct {
	*checkedStageFixture
	stop context.CancelFunc
}

func (v cancelingStage) CheckEmptyImport(ctx context.Context, pin StagePin) error {
	if err := v.checkedStageFixture.CheckEmptyImport(ctx, pin); err != nil {
		return err
	}
	v.stop()
	return nil
}
