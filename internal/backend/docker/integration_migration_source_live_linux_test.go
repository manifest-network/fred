//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
)

// A paired but unspent session must fail before entering the adapter.
func TestIntegration_XFS_SourceClosedBeforeDispatch(t *testing.T) {
	p := newTransferRig(t).prepare(t, 4, 32)
	require.NoError(t, p.closeExport())
	require.NoError(t, p.ctx.Err())
	p.reader.senderFor = func(transferPlan) shared.SendRetained {
		return func(context.Context, migration.Transfer, shared.SendPermit) (shared.PublishedSource, error) {
			t.Fatal("closed grant entered sender storage")
			return shared.PublishedSource{}, nil
		}
	}
	require.ErrorContains(t, p.runSender(), "migration stream does not match local peer policy")
	require.ErrorContains(t, p.checkSenderSpent(t), "migration stream does not match local peer policy")
	p.senderProbe.RequireIdle(t)
	p.unchanged(t)
}

// Close the original authenticated export while the unused borrow, pins,
// backend and caller are all still present. Closing a session also wakes
// its worker context via AfterFunc, so the direct grant check
// (ErrTransferConflict), the borrow domain check (ErrTransferBusy), or the
// context wake-up (context.Canceled) can win.
func TestIntegration_XFS_SourceGrantLoss(t *testing.T) {
	p := newTransferRig(t).prepare(t, 4, 32)
	b := p.source.backend
	store, device := b.retentionStore, p.retained.scannedVolumeRoot.Device
	var revoked, refused, storageErr error
	var dir, marker *os.File
	var reached bool
	err := p.runExport(func(ctx context.Context, scope migration.Transfer, permit shared.SendPermit) (shared.PublishedSource, error) {
		return permit.WithSender(ctx, store, scope, device, func(g shared.ExportGuard, _ shared.SourceSender) (shared.SentSource, error) {
			q := sourceSurvey{sourceGuard: g, sourceStore: store, surveyTransfer: scope, sourceDevice: device, surveyBackend: context.Context.Err}
			// Keep the independent, bounded storage context live even if
			// closing the grant wakes the worker immediately. Only the
			// final survey should refuse after healthy file rechecks.
			storageErr = b.withStoppedExport(p.ctx, p.retained, p.sourcePlan, q, func(pin shared.SourcePin, v pinnedExport) error {
				files := v.exportCheck.sourceObservation.sourceFiles
				dir, marker = files.stoppedDirectory, files.stoppedMarker
				require.NoError(t, v.CheckRetainedExport(ctx, pin))
				require.NoError(t, g.Check(store, scope, device))
				reached = true
				revoked = p.closeExport()
				refused = g.Check(store, scope, device)
				// Also exercise the owner's own check after storage returns.
				return nil
			})
			// An empty sent receipt would itself fail the outer permit check.
			if storageErr == nil {
				return shared.SentSource{}, errInspectionComplete
			}
			return shared.SentSource{}, storageErr
		})
	})
	require.True(t, reached, "sender failed before the assigned grant was closed: %v", err)
	require.NoError(t, revoked)
	require.NoError(t, p.ctx.Err())
	for _, f := range []*os.File{dir, marker} {
		require.NotNil(t, f)
		_, statErr := f.Stat()
		require.ErrorIs(t, statErr, os.ErrClosed)
	}
	for _, e := range []error{refused, storageErr, err} {
		require.True(t, errors.Is(e, shared.ErrTransferConflict) || errors.Is(e, shared.ErrTransferBusy) || errors.Is(e, context.Canceled), "unexpected export result: %v", e)
	}
	p.senderProbe.RequireIdle(t)
	require.ErrorContains(t, p.checkSenderSpent(t), "migration stream does not match local peer policy")
	p.unchanged(t)
}

// Prove the watch is live before running the sender. A refused source
// must not be opened for copying even if the peer subsequently fails.
func watchSourcePayload(t *testing.T, root string) func() {
	t.Helper()
	path := filepath.Join(root, "data", "state")
	watcher, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, unix.Close(watcher)) })
	watch, err := unix.InotifyAddWatch(watcher, path, unix.IN_OPEN)
	require.NoError(t, err)
	watched := map[int]string{watch: path}
	file, err := os.Open(path)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	require.Equal(t, map[string]bool{path: true}, openedVolumeRoots(t, watcher, watched))
	return func() {
		t.Helper()
		require.Empty(t, openedVolumeRoots(t, watcher, watched))
	}
}

// Exercise the production sender and receiver. Interrupt the source
// storage recheck after birth, before the worker can receive its root.
func TestIntegration_XFS_ActiveSourceRevocation(t *testing.T) {
	rig := newTransferRig(t)
	for _, fault := range []string{"marker", "quota", "grant", "caller", "shutdown"} {
		t.Run(fault, func(t *testing.T) {
			p := rig.prepare(t, 4, 32)
			b := p.source.backend
			stopCtx, stop := context.WithCancel(t.Context())
			defer stop()
			original := b.stopCtx
			b.stopCtx = stopCtx
			defer func() { b.stopCtx = original }()
			root := p.retained.HostPath(p.names[0].value())
			marker := filepath.Join(root, projectIDFile)
			checkUnopened := watchSourcePayload(t, root)
			project, err := readProjectIDFile(root)
			require.NoError(t, err)
			var active atomic.Bool
			var later atomic.Int32
			var injected error
			revoke := func(ctx context.Context) error {
				switch fault {
				case "marker":
					data, err := os.ReadFile(marker)
					if err != nil {
						return err
					}
					if err := os.Remove(marker); err != nil {
						return err
					}
					return os.WriteFile(marker, data, 0600)
				case "quota":
					return lowerTransferQuota(ctx, project, 3, rig.from)
				case "grant":
					return p.closeExport()
				case "caller":
					p.cancelSender()
				case "shutdown":
					stop()
				}
				return nil
			}
			verifier := b.storageVerifier
			installMutationTestVerifier(t, b, func(work context.Context) error {
				if active.Load() {
					later.Add(1)
				}
				if err := verifier.Verify(work); err != nil {
					return err
				}
				populated, err := p.senderProbe.Populated()
				if err != nil || !populated {
					return err
				}
				if active.CompareAndSwap(false, true) {
					injected = revoke(work)
					return injected
				}
				return nil
			})
			type result struct {
				receipt shared.PrivateImportReceipt
				err     error
			}
			done := make(chan result, 1)
			// Cancel and join on every exit, including receiver startup
			// failure, a failed assertion or a sender panic. The stores,
			// files and cgroups remain live until the dispatch has left.
			var group sync.WaitGroup
			defer group.Wait()
			defer p.cancelTransfer()
			group.Go(func() {
				got, err := p.runReceiver(p.preparer.receiverFor(p.destPlan))
				done <- result{got, err}
			})
			// Wait for a real receiver with its private stage allocated.
			// Surface early exit immediately, without a polling goroutine.
			tick := time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
			limit := time.After(5 * time.Second)
			for {
				yes, err := p.receiverProbe.Populated()
				require.NoError(t, err)
				if yes {
					break
				}
				select {
				case peer := <-done:
					t.Fatalf("receiver exited before startup: %v", peer.err)
				case <-limit:
					t.Fatal("receiver did not start")
				case <-tick.C:
				}
			}
			sendErr := p.runSender()
			var peer result
			select {
			case peer = <-done:
			case <-time.After(5 * time.Second):
				t.Fatalf("receiver stalled after sender failure %v", sendErr)
			}
			require.True(t, active.Load(), "sender returned before root submission: %v", sendErr)
			require.NoError(t, injected)
			require.NoError(t, p.ctx.Err())
			require.ErrorContains(t, sendErr, "migration root delivery failed")
			require.ErrorContains(t, peer.err, "migration root delivery failed")
			checkUnopened()
			require.Zero(t, peer.receipt)
			require.Zero(t, later.Load())
			p.senderProbe.RequireIdle(t)
			p.receiverProbe.RequireIdle(t)
			require.ErrorContains(t, p.checkSenderSpent(t), "migration stream does not match local peer policy")
			require.ErrorContains(t, p.checkReceiverSpent(t), "migration stream does not match local peer policy")
			dest, _ := p.stage(t)
			entries, err := os.ReadDir(dest)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.Equal(t, projectIDFile, entries[0].Name())
			p.unchanged(t)
		})
	}
}
