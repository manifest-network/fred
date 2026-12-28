//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backendidentity"
)

// Stop at the handoff between the real preparation and delivery steps.
// Only a callback scoped to this attempt can observe the open handles.
func (p transferTrial) inspectPreparation(t *testing.T, inspect func(context.Context, heldImport)) shared.StagePin {
	t.Helper()
	stop := errors.New("stop after observing the private stage")
	var saved heldImport
	builder := p.preparer
	builder.receivePrivate = func(ctx context.Context, delivery importDelivery, _ shared.ReceivePermit) (shared.ComparedStage, error) {
		saved = delivery.deliveryView
		inspect(ctx, saved)
		return shared.ComparedStage{}, stop
	}
	result, err := p.runReceiver(builder.receiverFor(p.destPlan))
	require.ErrorIs(t, err, stop)
	require.Zero(t, result)
	pin := saved.setupFacts.stageBinding
	require.True(t, pin != (shared.StagePin{}))
	require.ErrorIs(t, saved.CheckEmptyImport(p.ctx, pin), errImportSetup)
	require.ErrorIs(t, saved.CheckDeliveredImport(p.ctx, pin), errImportSetup)
	p.unchanged(t)
	return pin
}

func TestIntegration_XFS_StagePinLifetime(t *testing.T) {
	rig := newTransferRig(t)
	first := rig.prepare(t, 4, 32)
	foreign := first.inspectPreparation(t, func(ctx context.Context, h heldImport) {
		require.NoError(t, h.CheckEmptyImport(ctx, h.setupFacts.stageBinding))
	})

	next := rig.prepare(t, 4, 32)
	rejected := errors.New("destination no longer owned")
	var calls []string
	var observing bool
	failAt := 0
	check := func(name string, fn func(context.Context) error) func(context.Context) error {
		return func(ctx context.Context) error {
			if !observing {
				return fn(ctx)
			}
			calls = append(calls, name)
			if err := fn(ctx); err != nil {
				return err
			}
			if len(calls) == failAt {
				return rejected
			}
			return nil
		}
	}
	v := &next.preparer.importInspection
	v.stillLocal = check("local", v.stillLocal)
	v.refreshBackend = check("refresh", v.refreshBackend)
	next.inspectPreparation(t, func(ctx context.Context, h heldImport) {
		observing = true
		pin := h.setupFacts.stageBinding
		require.True(t, pin != (shared.StagePin{}) && pin != foreign)
		require.ErrorIs(t, h.CheckEmptyImport(ctx, shared.StagePin{}), errImportSetup)
		require.ErrorIs(t, h.CheckDeliveredImport(ctx, shared.StagePin{}), errImportSetup)
		require.ErrorIs(t, h.CheckEmptyImport(ctx, foreign), errImportSetup)
		require.ErrorIs(t, h.CheckDeliveredImport(ctx, foreign), errImportSetup)
		require.Empty(t, calls)

		order := []string{"local", "refresh", "local"}
		for _, verify := range []func(context.Context, shared.StagePin) error{h.CheckEmptyImport, h.CheckDeliveredImport} {
			// Delivered data must exist before the final local check.
			for _, at := range []int{1, 2} {
				calls, failAt = nil, at
				require.ErrorIs(t, verify(ctx, pin), rejected)
				require.Equal(t, order[:at], calls)
			}
		}
		calls, failAt = nil, 3
		require.ErrorIs(t, h.CheckEmptyImport(ctx, pin), rejected)
		require.Equal(t, order, calls)
		calls, failAt = nil, 0
		require.ErrorIs(t, h.CheckDeliveredImport(ctx, pin), errImportQuota)
		require.Equal(t, order[:2], calls)
		calls = nil
		require.NoError(t, h.CheckEmptyImport(ctx, pin))
		require.Equal(t, order, calls)
		calls = nil
	})
	// Even a genuine matching pin cannot trigger a backend read on return.
	require.Empty(t, calls)
}

// Observe the real sync result, separately from the adapter's
// storage postcheck. Earlier successful pin reads cannot imply sync.
func observeImportSync(d *importDelivery, synced *atomic.Bool) {
	receive := d.receiveAndSync
	d.receiveAndSync = func(bound context.Context, receiver shared.StageReceiver) (shared.SyncedStage, error) {
		got, err := receive(bound, receiver)
		synced.Store(err == nil)
		return got, err
	}
}

func TestIntegration_XFS_TransferQuotaLoss(t *testing.T) {
	rig := newTransferRig(t)
	p := rig.prepare(t, 4, 32)
	receive := p.preparer.receivePrivate
	var changed, synced atomic.Bool
	var postcheck error
	var saved heldImport
	p.preparer.receivePrivate = func(ctx context.Context, delivery importDelivery, permit shared.ReceivePermit) (shared.ComparedStage, error) {
		observeImportSync(&delivery, &synced)
		h := &delivery.deliveryView
		saved = *h
		observe := h.observeImport
		h.observeImport = func(work context.Context, phase importContents) error {
			// The independent reader runs under its own mutation deadline.
			// Change a real limit only once the adapter returns to the outer
			// session for its final inspection of the populated stage.
			if phase != importDelivered || !synced.Load() {
				return observe(work, phase)
			}
			if err := observe(work, phase); err != nil {
				return err
			}
			id := h.setupFacts.freshName.importID
			if err := lowerTransferQuota(work, id, 31, rig.to); err != nil {
				return err
			}
			changed.Store(true)
			postcheck = observe(work, phase)
			return postcheck
		}
		return receive(ctx, delivery, permit)
	}
	got, sendErr, recvErr := p.exchange()
	require.NoError(t, sendErr, "receiver error %v", recvErr)
	require.True(t, changed.Load(), "receiver error %v", recvErr)
	require.ErrorIs(t, postcheck, errImportQuota)
	require.ErrorIs(t, recvErr, errImportQuota)
	require.Zero(t, got)
	require.NoError(t, p.ctx.Err())
	require.ErrorIs(t, p.checkReceiverReleased(t, saved), shared.ErrTransferConflict)
	dest, id := p.stage(t)
	require.Equal(t, id, saved.setupFacts.freshName.importID)
	checkRetainedTree(t, dest)
	p.unchanged(t)
}

// Require the postcheck to be the only cause. RunStep joins any error
// from the actual mutation with the postcheck. errors.Is alone would
// accept a failed receive followed by the expected attestation loss.
func onlyAttestationFailure(err, latched error) bool {
	for err != nil {
		if err == latched {
			return true
		}
		switch e := err.(type) {
		case interface{ Unwrap() []error }:
			children := e.Unwrap()
			if len(children) != 1 {
				return false
			}
			err = children[0]
		default:
			err = errors.Unwrap(err)
		}
	}
	return false
}

func (p transferTrial) checkReceiverReleased(t *testing.T, saved heldImport) error {
	t.Helper()
	p.senderProbe.RequireIdle(t)
	p.receiverProbe.RequireIdle(t)
	pin := saved.setupFacts.stageBinding
	require.NotZero(t, pin)
	require.ErrorIs(t, saved.CheckEmptyImport(t.Context(), pin), errImportSetup)
	require.ErrorIs(t, saved.CheckDeliveredImport(t.Context(), pin), errImportSetup)
	return p.checkReceiverSpent(t)
}

// The first independent postcheck runs after allocating the private
// stage. The second runs only after the receiving step has returned.
func TestIntegration_XFS_ImportAttestationLoss(t *testing.T) {
	rig := newTransferRig(t)
	for _, at := range []string{"setup", "comparison"} {
		t.Run(at, func(t *testing.T) {
			p := rig.prepare(t, 32, 4)
			b := p.destination.backend
			outer, ok := p.ctx.Deadline()
			require.True(t, ok)
			// The mandatory postcheck uses a fresh read budget. Make
			// it distinguishable from every session-bounded read.
			b.recoveryDockerReadTimeout = time.Hour
			verifier := b.storageVerifier
			var postchecks, delivered atomic.Int32
			var synced, afterStep atomic.Bool
			fault := int32(1)
			if at == "comparison" {
				fault = 2
			}
			lost := errors.New("private receiver postcheck unavailable")
			installMutationTestVerifier(t, b, func(ctx context.Context) error {
				if err := verifier.Verify(ctx); err != nil {
					return err
				}
				if by, ok := ctx.Deadline(); ok && by.After(outer) && postchecks.Add(1) == fault {
					return lost
				}
				return nil
			})
			var saved heldImport
			var dir, marker *os.File
			prepare := p.preparer.preparePrivate
			p.preparer.preparePrivate = func(ctx context.Context, selected plannedInstance, permit shared.StagePermit, files *importFiles) (freshImport, error) {
				stage, err := prepare(ctx, selected, permit, files)
				dir, marker = files.heldDirectory, files.heldMarker
				return stage, err
			}
			receive := p.preparer.receivePrivate
			p.preparer.receivePrivate = func(ctx context.Context, delivery importDelivery, permit shared.ReceivePermit) (shared.ComparedStage, error) {
				observeImportSync(&delivery, &synced)
				h := &delivery.deliveryView
				saved = *h
				observe := h.observeImport
				h.observeImport = func(work context.Context, phase importContents) error {
					err := observe(work, phase)
					if phase == importDelivered && synced.Load() {
						afterStep.Store(true)
					}
					if phase == importDelivered && err == nil {
						delivered.Add(1)
					}
					return err
				}
				return receive(ctx, delivery, permit)
			}
			var got shared.PrivateImportReceipt
			var recvErr error
			if at == "setup" {
				// Allocation never needs its peer. No sender is launched.
				got, recvErr = p.runReceiver(p.preparer.receiverFor(p.destPlan))
			} else {
				var sendErr error
				got, sendErr, recvErr = p.exchange()
				require.NoError(t, sendErr, "receiver error %v", recvErr)
			}
			require.NoError(t, p.ctx.Err())
			require.Equal(t, fault, postchecks.Load())
			require.Equal(t, at == "comparison", synced.Load())
			require.False(t, afterStep.Load())
			require.ErrorIs(t, recvErr, lost)
			latched := b.terminalStorageAuthorityError()
			require.ErrorIs(t, latched, backendidentity.ErrMutationOutcomeAmbiguous)
			require.True(t, onlyAttestationFailure(recvErr, latched), "unexpected action failure %v", recvErr)
			require.False(t, onlyAttestationFailure(errors.Join(context.Canceled, recvErr), latched))
			require.Zero(t, got)
			for _, file := range []*os.File{dir, marker} {
				require.NotNil(t, file)
				_, err := file.Stat()
				require.ErrorIs(t, err, os.ErrClosed)
			}
			if at == "setup" {
				require.Zero(t, saved)
				require.Zero(t, delivered.Load())
				p.receiverProbe.RequireIdle(t)
				require.ErrorIs(t, p.checkReceiverSpent(t), latched)
			} else {
				// Reader launch, submission, comparison and checked
				// return all ran. No post-attestation observation ran.
				require.Equal(t, int32(4), delivered.Load())
				require.ErrorIs(t, p.checkReceiverReleased(t, saved), latched)
				dest, _ := p.stage(t)
				checkRetainedTree(t, dest)
			}
			p.checkRetained(t, true)
		})
	}
}

// Revoke real custody while the receiver worker is already populated in its
// private cgroup, before it can receive the root descriptor. Covers quota,
// on-disk pin, and backend storage revocation on the active writer plus quota
// revocation on the active reader.
func TestIntegration_XFS_ActiveReceiverQuotaLoss(t *testing.T) {
	rig := newTransferRig(t)
	storageLost := errors.New("destination storage authority lost during active transfer")
	cases := []struct {
		name       string
		phase      importContents
		expectErr  error
		expectData bool
	}{
		{name: "writer-quota", phase: importEmpty, expectErr: errImportQuota},
		{name: "writer-pins", phase: importEmpty, expectErr: errImportSetup},
		{name: "writer-storage", phase: importEmpty, expectErr: storageLost},
		{name: "reader-quota", phase: importDelivered, expectErr: errImportQuota, expectData: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := rig.prepare(t, 4, 32)
			var denyStorage atomic.Bool
			if tc.name == "writer-storage" {
				b := p.destination.backend
				outer, ok := p.ctx.Deadline()
				require.True(t, ok)
				// Keep postcheck reads distinguishable from session-bounded checks
				// so only the active-worker storage read fails here.
				b.recoveryDockerReadTimeout = time.Hour
				verifier := b.storageVerifier
				installMutationTestVerifier(t, b, func(ctx context.Context) error {
					if err := verifier.Verify(ctx); err != nil {
						return err
					}
					if denyStorage.Load() {
						if by, ok := ctx.Deadline(); !ok || !by.After(outer) {
							return storageLost
						}
					}
					return nil
				})
			}
			receive := p.preparer.receivePrivate
			var saved heldImport
			var revoked atomic.Bool
			var postRevocation, delivered atomic.Int32
			var rejection error
			p.preparer.receivePrivate = func(ctx context.Context, delivery importDelivery, permit shared.ReceivePermit) (shared.ComparedStage, error) {
				h := &delivery.deliveryView
				saved = *h
				observe := h.observeImport
				h.observeImport = func(work context.Context, phase importContents) error {
					if revoked.Load() {
						postRevocation.Add(1)
					}
					if phase == importDelivered {
						delivered.Add(1)
					}
					if err := observe(work, phase); err != nil || phase != tc.phase {
						return err
					}
					active, err := p.receiverProbe.Populated()
					if err != nil || !active {
						return err
					}
					if !revoked.CompareAndSwap(false, true) {
						return tc.expectErr
					}
					id := h.setupFacts.freshName.importID
					switch tc.name {
					case "writer-quota", "reader-quota":
						if err := lowerTransferQuota(work, id, 31, rig.to); err != nil {
							return err
						}
					case "writer-pins":
						markerPath := filepath.Join(p.staging.dataPath, h.setupFacts.freshName.value(), projectIDFile)
						if err := os.Remove(markerPath); err != nil {
							return err
						}
						if err := os.WriteFile(markerPath, []byte(fmt.Sprintf("%d\n", id)), 0o600); err != nil {
							return err
						}
					case "writer-storage":
						denyStorage.Store(true)
					}
					rejection = observe(work, phase)
					return rejection
				}
				return receive(ctx, delivery, permit)
			}
			done := make(chan error, 1)
			go func() { done <- p.runSender() }()
			got, recvErr := p.runReceiver(p.preparer.receiverFor(p.destPlan))
			// The sender may still be waiting for the peer. Wake it and
			// join its dispatch before checking either kernel lock.
			stalled := p.ctx.Err()
			p.cancelTransfer()
			sendErr := <-done
			require.NoError(t, stalled, "receiver error %v", recvErr)
			require.True(t, revoked.Load(), "receiver error %v", recvErr)
			require.ErrorIs(t, rejection, tc.expectErr)
			require.Zero(t, postRevocation.Load(), "unexpected storage check after active revocation")
			require.ErrorContains(t, recvErr, "migration root delivery failed")
			if !tc.expectData {
				require.Error(t, sendErr)
				require.Zero(t, delivered.Load(), "writer revocation must not advance to delivered checks")
			}
			require.Zero(t, got)
			require.ErrorContains(t, p.checkReceiverReleased(t, saved), "migration stream does not match local peer policy")
			dest, id := p.stage(t)
			require.Equal(t, id, saved.setupFacts.freshName.importID)
			if tc.expectData {
				checkRetainedTree(t, dest)
			} else {
				entries, err := os.ReadDir(dest)
				require.NoError(t, err)
				require.Len(t, entries, 1)
				require.Equal(t, projectIDFile, entries[0].Name())
			}
			p.unchanged(t)
		})
	}
}

func lowerTransferQuota(ctx context.Context, id uint32, limitMB int, mount string) error {
	cmd := xfsLimitCmd(id, fmt.Sprintf("%dm", limitMB), inodeHardFloor)
	if out, err := exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs(cmd, mount)...).CombinedOutput(); err != nil {
		return fmt.Errorf("lower test quota: %w (%s)", err, out)
	}
	return nil
}
