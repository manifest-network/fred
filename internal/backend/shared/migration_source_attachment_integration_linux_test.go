//go:build integration

package shared

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/testutil"
)

type checkedSourceFixture struct {
	want   SourcePin
	calls  int
	during func() error
}

func (f *checkedSourceFixture) CheckRetainedExport(ctx context.Context, p SourcePin) error {
	f.calls++
	if p != f.want || p.pinnedRead == nil || ctx.Err() != nil {
		return ErrTransferConflict
	}
	return f.during()
}

func TestIntegration_WorkerSourceAttachment(t *testing.T) {
	// The worker's I/O policy and the retained files must name the same device.
	mount := testutil.SetupXFSLoopback(t)
	for _, scenario := range []string{"attached", "capture failed", "storage rejected", "canceled", "attached cancellation", "returned"} {
		t.Run(scenario, func(t *testing.T) {
			t.Setenv("TMPDIR", mount)
			p := newAdmissionPair(t)
			x, _ := p.paired(t)
			run := liveWorker(t, p.scope.Source.Intent.Source)
			store := p.a.stores.retentions
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			dir := t.TempDir()
			require.NoError(t, os.Mkdir(filepath.Join(dir, "data"), 0700))
			key := filepath.Join(dir, volumetree.ProjectMarker)
			require.NoError(t, os.WriteFile(key, []byte("31"), 0600))
			d, err := os.Open(dir)
			require.NoError(t, err)
			defer d.Close()
			m, err := os.Open(key)
			require.NoError(t, err)
			defer m.Close()
			paths, err := volumetree.Parse([]string{"/data"})
			require.NoError(t, err)
			require.NoError(t, run(func(g workerGuard) error {
				l, err := g.claimExport(x)
				require.NoError(t, err)
				check := p.unchanged(t)
				dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
				var st unix.Stat_t
				require.NoError(t, unix.Fstat(int(d.Fd()), &st))
				require.Equal(t, dev, st.Dev)
				permit := l.exportPermit()
				f := &checkedSourceFixture{during: func() error {
					// A storage check may block. The journal commands cannot be
					// locked across it, and a concurrent drain must see the borrow.
					require.True(t, store.sourceCommands.TryLock())
					store.sourceCommands.Unlock()
					require.ErrorIs(t, g.drainExport(p.a.settlement, p.pin, p.booking.Target, p.signer().drain(t, p.scope)), ErrTransferBusy)
					switch scenario {
					case "storage rejected":
						return ErrTransferConflict
					case "canceled":
						cancel()
					}
					return nil
				}}
				var escaped ExportGuard
				err = permit.WithSource(ctx, store, p.scope, dev, func(a ExportGuard) error {
					escaped = a
					_, err := a.PinSource(store, p.scope, dev+1, d, m, paths)
					require.ErrorIs(t, err, ErrTransferConflict)
					marker := m
					if scenario == "capture failed" {
						marker = nil
					}
					pin, err := a.PinSource(store, p.scope, dev, d, marker, paths)
					if scenario == "capture failed" {
						require.Error(t, err)
						require.Zero(t, pin)
					} else {
						require.NoError(t, err)
					}
					_, err = a.PinSource(store, p.scope, dev, d, m, paths)
					require.ErrorIs(t, err, ErrTransferBusy)
					f.want = pin
					_, err = permit.attachSource(SourcePin{}, f)
					require.ErrorIs(t, err, ErrTransferConflict)
					_, err = l.exportPermit().attachSource(pin, f)
					require.ErrorIs(t, err, ErrTransferConflict)
					var missing *checkedSourceFixture
					_, err = permit.attachSource(pin, missing)
					require.ErrorIs(t, err, ErrTransferConflict)
					require.Zero(t, f.calls)
					if scenario == "capture failed" || scenario == "returned" {
						return nil
					}
					attached, err := permit.attachSource(pin, f)
					switch scenario {
					case "canceled":
						require.ErrorIs(t, err, context.Canceled)
						require.Zero(t, attached)
						return err
					case "storage rejected":
						require.ErrorIs(t, err, ErrTransferConflict)
						require.Zero(t, attached)
					default:
						require.NoError(t, err)
						if scenario == "attached cancellation" {
							// Expire during a journal recheck that would otherwise
							// classify the zero worker receipt as busy.
							child, stop := context.WithCancel(ctx)
							defer stop()
							opening := &sourceOpening{launch: pin.pinnedRead.readOrigin.launch,
								sourceWork: ctx, ctx: stopAfterSourceCheck{Context: child, stop: stop}}
							require.ErrorIs(t, opening.confirmSender(worker.CheckedExport{}), context.Canceled)
							require.ErrorIs(t, child.Err(), context.Canceled)
							cancel()
							checked, err := attached.checkExportReturn(worker.ExportReturn{})
							require.ErrorIs(t, err, context.Canceled)
							require.Zero(t, checked)
							require.Equal(t, 1, f.calls)
							return err
						}
						// A live pin and claimed journal alone must never enter
						// the final storage observation.
						checked, err := attached.checkExportReturn(worker.ExportReturn{})
						require.ErrorIs(t, err, ErrTransferBusy)
						require.Zero(t, checked)
						require.ErrorIs(t, attached.CheckExportClaim(ctx, x.senderLink, p.scope, worker.LaunchAttempt{}), ErrTransferBusy)
					}
					_, err = permit.attachSource(pin, f)
					require.ErrorIs(t, err, ErrTransferBusy)
					require.Equal(t, 1, f.calls)
					return nil
				})
				if scenario == "canceled" || scenario == "attached cancellation" {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.NoError(t, err)
				}
				before := f.calls
				_, err = escaped.PinSource(store, p.scope, dev, d, m, paths)
				require.Error(t, err)
				_, err = permit.attachSource(f.want, f)
				require.Error(t, err)
				require.Equal(t, before, f.calls)
				check()
				return nil
			}))
		})
	}
}
