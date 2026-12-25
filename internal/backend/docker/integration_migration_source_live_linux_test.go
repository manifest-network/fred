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
	"github.com/manifest-network/fred/internal/migration"
)

// Close the original authenticated export while the unused borrow, pins,
// backend and caller are all still present. Closing a session also wakes
// its worker context via AfterFunc, so the direct grant check
// (ErrTransferConflict), the borrow domain check (ErrTransferBusy), or the
// context wake-up (context.Canceled) can win.
func TestIntegration_XFS_SourceGrantLoss(t *testing.T) {
	p := newTransferRig(t).prepare(t, 4, 32)
	b := p.source.backend
	store, device := b.retentionStore, p.retained.scannedVolumeRoot.Device
	var revoked, refused error
	var reached bool
	err := p.runExport(func(ctx context.Context, scope migration.Transfer, permit shared.SendPermit) (shared.PublishedSource, error) {
		return permit.WithSender(ctx, store, scope, device, func(g shared.ExportGuard, _ shared.SourceSender) (shared.SentSource, error) {
			q := sourceSurvey{sourceGuard: g, sourceStore: store, surveyTransfer: scope, sourceDevice: device, surveyBackend: context.Context.Err}
			err := b.withStoppedExport(ctx, p.retained, p.sourcePlan, q, func(pin shared.SourcePin, v pinnedExport) error {
				require.NoError(t, v.CheckRetainedExport(ctx, pin))
				require.NoError(t, g.Check(store, scope, device))
				reached = true
				revoked = p.closeExport()
				refused = g.Check(store, scope, device)
				// Also exercise the owner's own check after storage returns.
				return nil
			})
			return shared.SentSource{}, err
		})
	})
	require.True(t, reached, "sender failed before the assigned grant was closed: %v", err)
	require.NoError(t, revoked)
	require.NoError(t, p.ctx.Err())
	for _, e := range []error{refused, err} {
		require.True(t, errors.Is(e, shared.ErrTransferConflict) || errors.Is(e, shared.ErrTransferBusy) || errors.Is(e, context.Canceled), "unexpected export result: %v", e)
	}
	p.senderProbe.RequireIdle(t)
	require.ErrorContains(t, p.checkSenderSpent(t), "migration stream does not match local peer policy")
	p.unchanged(t)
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
				stage shared.ComparedStage
				err   error
			}
			done := make(chan result, 1)
			go func() {
				got, err := p.runReceiver(p.preparer.receiverFor(p.destPlan))
				done <- result{got, err}
			}()
			// Make sure this is a live peer with an allocated stage. It
			// cannot finish until the sender supplies the source root.
			require.Eventually(t, func() bool {
				yes, err := p.receiverProbe.Populated()
				return err == nil && yes
			}, 5*time.Second, 5*time.Millisecond)
			sendErr := p.runSender()
			var peer result
			select {
			case peer = <-done:
			case <-time.After(5 * time.Second):
				p.cancelTransfer()
				peer = <-done
				t.Fatalf("receiver stalled after sender failure %v: %v", sendErr, peer.err)
			}
			require.True(t, active.Load(), "sender returned before root submission: %v", sendErr)
			require.NoError(t, injected)
			require.NoError(t, p.ctx.Err())
			require.Error(t, sendErr)
			require.Error(t, peer.err)
			require.Zero(t, peer.stage)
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
