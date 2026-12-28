//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
)

// A fresh signed grant for the next member is a read-only probe of the
// durable prefix. No test-only journal access or raw worker evidence.
func (p transferTrial) checkReceiptProgress(t *testing.T, advanced bool) {
	t.Helper()
	b := p.destination
	inspect := func(volume int) error {
		scope := p.scope
		scope.Epoch++
		scope.Volume = volume
		cmd, err := b.verifier.VerifyImport(b.signed(t, migration.ImportPath, scope))
		require.NoError(t, err)
		got, err := b.backend.retentionStore.InspectRetainedImport(p.booking, cmd)
		if err == nil {
			require.Equal(t, scope, got)
		}
		return err
	}
	if advanced {
		require.ErrorIs(t, inspect(1), shared.ErrTransferConflict)
		require.NoError(t, inspect(2))
	} else {
		require.ErrorIs(t, inspect(1), shared.ErrTransferBusy)
		require.ErrorIs(t, inspect(2), shared.ErrTransferConflict)
	}
}

type pendingReceiptContext struct{ context.Context }

func TestIntegration_XFS_ImportReceipt(t *testing.T) {
	rig := newTransferRig(t)
	for _, tc := range []struct {
		name         string
		oldMB, newMB int64
		advanced     bool
	}{
		{"upgrade", 4, 32, true},
		{"downgrade", 32, 4, true},
		{"request-error", 4, 32, false},
		{"foreign-grant", 4, 32, false},
		{"cancel", 4, 32, false},
		{"late-caller", 4, 32, false},
		{"late-shutdown", 4, 32, false},
		{"release-caller", 4, 32, true},
		{"release-shutdown", 32, 4, true},
		{"quota", 4, 32, false},
		{"replace-marker", 4, 32, false},
		{"request-panic", 4, 32, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := rig.prepare(t, tc.oldMB, tc.newMB)
			ctx, cancel := context.WithCancel(p.ctx)
			defer cancel()
			caller := ctx
			originalShutdown := p.preparer.importShutdown
			shutdown, stop := context.WithCancel(t.Context())
			defer stop()
			switch tc.name {
			case "late-caller", "late-shutdown", "release-caller", "release-shutdown":
				caller = delayedAdapterStop{ctx}
				p.preparer.importShutdown = delayedAdapterStop{shutdown}
			}
			var saved heldImport
			var checks, requests, releases int
			receive := p.preparer.receivePrivate
			p.preparer.receivePrivate = func(work context.Context, delivery importDelivery, permit shared.ReceivePermit) (shared.ComparedStage, error) {
				held := &delivery.deliveryView
				saved = *held
				hold := held.holdDelivery
				held.holdDelivery = func(caller context.Context) (func(), error) {
					checks++
					release, err := hold(caller)
					if err == nil {
						// Delay delivery to the linked context as the storage
						// inspection returns. The journal must still see the
						// original lifetime before writing either row.
						switch tc.name {
						case "late-caller":
							cancel()
						case "late-shutdown":
							stop()
						}
						// After the journal append, cancellation must suppress
						// the reply without rolling back the durable prefix.
						return func() {
							release()
							releases++
							switch tc.name {
							case "release-caller":
								cancel()
							case "release-shutdown":
								stop()
							}
						}, nil
					}
					return release, err
				}
				return receive(work, delivery, permit)
			}
			refused := errors.New("drain unavailable")
			request := func(caller context.Context, scope migration.Transfer) (migration.DrainImport, error) {
				requests++
				require.Equal(t, p.scope, scope)
				require.NoError(t, caller.Err())
				require.NoError(t, saved.CheckDeliveredImport(caller, saved.setupFacts.stageBinding))
				var missing *pendingReceiptContext
				invalid, err := saved.HoldDeliveredImport(missing, saved.setupFacts.stageBinding)
				require.ErrorIs(t, err, errImportSetup)
				require.Nil(t, invalid)
				require.Zero(t, checks)
				p.checkReceiptProgress(t, false)
				root, id := p.stage(t)
				checkRetainedTree(t, root)
				switch tc.name {
				case "request-error":
					return migration.DrainImport{}, refused
				case "request-panic":
					panic(refused)
				case "foreign-grant":
					scope.Volume++
				case "cancel":
					cancel()
				case "quota":
					cmd := xfsLimitCmd(id, "31m", inodeHardFloor)
					require.NoError(t, exec.CommandContext(caller, "xfs_quota", xfsQuotaArgs(cmd, rig.to)...).Run())
				case "replace-marker":
					path := filepath.Join(root, projectIDFile)
					data, err := os.ReadFile(path)
					require.NoError(t, err)
					require.NoError(t, os.Remove(path))
					require.NoError(t, os.WriteFile(path, data, 0600))
				}
				b := p.destination
				return b.verifier.VerifyDrainImport(b.signed(t, migration.DrainImportPath, scope))
			}
			target := plannedReceiver{receiverPlan: p.destPlan, assignedReceiver: p.receiver}
			record := func() error {
				return p.preparer.receiveAndRecord(caller, target, request)
			}
			// Missing lifetime, dispatch or authorization must not spend the attempt.
			var missing *pendingReceiptContext
			require.ErrorIs(t, p.preparer.receiveAndRecord(missing, target, request), errImportSetup)
			require.Error(t, p.preparer.receiveAndRecord(ctx, plannedReceiver{receiverPlan: p.destPlan}, request))
			require.ErrorIs(t, p.preparer.receiveAndRecord(ctx, target, nil), shared.ErrTransferConflict)
			wrong := target
			wrong.receiverPlan = transferPlan{}
			require.ErrorIs(t, p.preparer.receiveAndRecord(ctx, wrong, request), shared.ErrTransferConflict)
			wrong = target
			wrong.receiverPlan.plannedLayout.layoutDigest[0] ^= 1
			require.ErrorIs(t, p.preparer.receiveAndRecord(ctx, wrong, request), shared.ErrTransferConflict)
			require.Zero(t, requests)
			done := make(chan error, 1)
			go func() { done <- p.runSender() }()
			var err error
			if tc.name == "request-panic" {
				require.PanicsWithValue(t, refused, func() { _ = record() })
			} else {
				err = record()
			}
			require.NoError(t, <-done, "receive failed with %v", err)
			require.Equal(t, 1, requests)
			switch tc.name {
			case "request-panic":
			case "request-error":
				require.ErrorIs(t, err, refused)
			case "cancel", "late-caller", "release-caller":
				require.ErrorIs(t, err, context.Canceled)
			case "late-shutdown", "release-shutdown":
				require.True(t, errors.Is(err, context.Canceled) || errors.Is(err, shared.ErrTransferConflict), "shutdown: %v", err)
			case "foreign-grant":
				require.ErrorIs(t, err, shared.ErrTransferConflict)
			case "quota":
				require.ErrorIs(t, err, errImportQuota)
			case "replace-marker":
				require.ErrorIs(t, err, errImportSetup)
			default:
				require.NoError(t, err)
			}
			if tc.advanced || tc.name == "quota" || tc.name == "replace-marker" || tc.name == "late-caller" || tc.name == "late-shutdown" {
				require.Equal(t, 1, checks)
			} else {
				require.Zero(t, checks)
			}
			if tc.advanced || tc.name == "late-caller" || tc.name == "late-shutdown" {
				require.Equal(t, 1, releases)
			} else {
				require.Zero(t, releases)
			}
			release, err := saved.HoldDeliveredImport(p.ctx, saved.setupFacts.stageBinding)
			require.ErrorIs(t, err, errImportSetup)
			require.Nil(t, release)
			// Use the live backend context for replay. A stopped adapter
			// would refuse even an unspent attempt.
			p.preparer.importShutdown = originalShutdown
			require.NoError(t, p.ctx.Err())
			replay := p.checkReceiverSpent(t)
			require.ErrorIs(t, replay, shared.ErrTransferConflict)
			require.NoError(t, checkAdapterLifetime(p.ctx, originalShutdown))
			require.NoError(t, p.preparer.importInspection.stillLocal(p.ctx))
			require.ErrorIs(t, p.preparer.receiveAndRecord(p.ctx, target, request), replay)
			require.Equal(t, 1, requests)
			p.checkReceiptProgress(t, tc.advanced)
			p.unchanged(t)
		})
	}
}

// Simulate expiry becoming visible before the timer delivers Done.
// The storage owner triggers it only after both original files close.
type receiptExpiry struct {
	context.Context
	elapsed atomic.Bool
}

func (c *receiptExpiry) Deadline() (time.Time, bool) {
	if c.elapsed.Load() {
		return time.Unix(1, 0), true
	}
	return c.Context.Deadline()
}

func TestIntegration_XFS_ReceiptReplyAfterClose(t *testing.T) {
	rig := newTransferRig(t)
	for _, fault := range []string{"caller-deadline", "shutdown-deadline", "lost-storage"} {
		t.Run(fault, func(t *testing.T) {
			p := rig.prepare(t, 32, 4)
			original := p.preparer
			caller := &receiptExpiry{Context: p.ctx}
			shutdown := &receiptExpiry{Context: t.Context()}
			p.preparer.importShutdown = shutdown
			var dir, marker *os.File
			p.preparer.preparePrivate = func(ctx context.Context, selected plannedInstance, permit shared.StagePermit, files *importFiles) (freshImport, error) {
				stage, err := original.preparePrivate(ctx, selected, permit, files)
				if err == nil {
					dir, marker = files.heldDirectory, files.heldMarker
				}
				return stage, err
			}
			lost := errors.New("storage ownership lost after close")
			var closedChecks int
			p.preparer.importInspection.stillLocal = func(ctx context.Context) error {
				if err := original.importInspection.stillLocal(ctx); err != nil {
					return err
				}
				if dir == nil {
					return nil
				}
				_, err := dir.Stat()
				if err == nil {
					return nil
				}
				require.ErrorIs(t, err, os.ErrClosed)
				_, err = marker.Stat()
				require.ErrorIs(t, err, os.ErrClosed)
				closedChecks++
				switch fault {
				case "caller-deadline":
					caller.elapsed.Store(true)
				case "shutdown-deadline":
					shutdown.elapsed.Store(true)
				case "lost-storage":
					return lost
				}
				return nil
			}
			target := plannedReceiver{receiverPlan: p.destPlan, assignedReceiver: p.receiver}
			requests := 0
			request := func(ctx context.Context, scope migration.Transfer) (migration.DrainImport, error) {
				requests++
				require.NoError(t, ctx.Err())
				require.Equal(t, p.scope, scope)
				b := p.destination
				return b.verifier.VerifyDrainImport(b.signed(t, migration.DrainImportPath, scope))
			}
			done := make(chan error, 1)
			go func() { done <- p.runSender() }()
			err := p.preparer.receiveAndRecord(caller, target, request)
			require.NoError(t, <-done)
			require.Equal(t, 1, closedChecks)
			require.NoError(t, caller.Err())
			require.NoError(t, shutdown.Err())
			switch fault {
			case "caller-deadline":
				require.ErrorIs(t, err, context.DeadlineExceeded)
			case "shutdown-deadline":
				require.ErrorIs(t, err, shared.ErrTransferConflict)
			case "lost-storage":
				require.ErrorIs(t, err, lost)
			}
			p.checkReceiptProgress(t, true)
			replay := p.checkReceiverSpent(t)
			require.ErrorIs(t, replay, shared.ErrTransferConflict)
			require.NoError(t, checkAdapterLifetime(p.ctx, original.importShutdown))
			require.NoError(t, original.importInspection.stillLocal(p.ctx))
			require.ErrorIs(t, original.receiveAndRecord(p.ctx, target, request), replay)
			require.Equal(t, 1, requests)
			p.unchanged(t)
		})
	}
}
