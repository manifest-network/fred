//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"os/exec"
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
	failAt := 0
	check := func(name string, fn func(context.Context) error) func(context.Context) error {
		return func(ctx context.Context) error {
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
		pin := h.setupFacts.stageBinding
		require.True(t, pin != (shared.StagePin{}) && pin != foreign)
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

func TestIntegration_XFS_TransferQuotaLoss(t *testing.T) {
	rig := newTransferRig(t)
	p := rig.prepare(t, 4, 32)
	receive := p.preparer.receivePrivate
	var changed bool
	var postcheck error
	var saved heldImport
	p.preparer.receivePrivate = func(ctx context.Context, delivery importDelivery, permit shared.ReceivePermit) (shared.ComparedStage, error) {
		h := &delivery.deliveryView
		saved = *h
		observe := h.observeImport
		h.observeImport = func(work context.Context, phase importContents) error {
			// The independent reader runs under its own mutation deadline.
			// Change a real limit only once the adapter returns to the outer
			// session for its final inspection of the populated stage.
			if phase != importDelivered || work != ctx {
				return observe(work, phase)
			}
			if err := observe(work, phase); err != nil {
				return err
			}
			id := h.setupFacts.freshName.importID
			cmd := xfsLimitCmd(id, "31m", inodeHardFloor)
			if err := exec.CommandContext(work, "xfs_quota", xfsQuotaArgs(cmd, rig.to)...).Run(); err != nil {
				return err
			}
			changed = true
			postcheck = observe(work, phase)
			return postcheck
		}
		return receive(ctx, delivery, permit)
	}
	got, sendErr, recvErr := p.exchange()
	require.NoError(t, sendErr)
	require.True(t, changed, "receiver error %v", recvErr)
	require.ErrorIs(t, postcheck, errImportQuota)
	require.ErrorIs(t, recvErr, errImportQuota)
	require.Zero(t, got)
	require.NoError(t, p.ctx.Err())
	require.ErrorIs(t, saved.CheckDeliveredImport(p.ctx, saved.setupFacts.stageBinding), errImportSetup)
	dest, id := p.stage(t)
	require.Equal(t, id, saved.setupFacts.freshName.importID)
	checkRetainedTree(t, dest)
	p.unchanged(t)
}

// Complete a real write and comparison, then fail the independent
// storage attestation on return from the second mutation step. The
// first postcheck covers allocation and must still succeed.
func TestIntegration_XFS_ImportAttestationLoss(t *testing.T) {
	p := newTransferRig(t).prepare(t, 32, 4)
	b := p.destination.backend
	outer, ok := p.ctx.Deadline()
	require.True(t, ok)
	// RunStep's postcheck has its own read budget. Giving it a later
	// deadline distinguishes it from calls bounded by the session,
	// without sleeping or counting the worker's internal inspections.
	b.recoveryDockerReadTimeout = time.Hour
	verifier := b.storageVerifier
	var postchecks int
	lost := errors.New("private receiver postcheck unavailable")
	installMutationTestVerifier(t, b, func(ctx context.Context) error {
		if err := verifier.Verify(ctx); err != nil {
			return err
		}
		if by, ok := ctx.Deadline(); ok && by.After(outer) {
			postchecks++
			if postchecks == 2 {
				return lost
			}
		}
		return nil
	})
	receive := p.preparer.receivePrivate
	var synced, afterStep bool
	p.preparer.receivePrivate = func(ctx context.Context, delivery importDelivery, permit shared.ReceivePermit) (shared.ComparedStage, error) {
		receiveAndSync := delivery.receiveAndSync
		delivery.receiveAndSync = func(bound context.Context, receiver shared.StageReceiver) (shared.SyncedStage, error) {
			got, err := receiveAndSync(bound, receiver)
			synced = err == nil
			return got, err
		}
		h := &delivery.deliveryView
		observe := h.observeImport
		h.observeImport = func(work context.Context, phase importContents) error {
			if phase == importDelivered && work == ctx {
				afterStep = true
			}
			return observe(work, phase)
		}
		return receive(ctx, delivery, permit)
	}
	got, sendErr, recvErr := p.exchange()
	require.NoError(t, sendErr)
	require.NoError(t, p.ctx.Err())
	require.Equal(t, 2, postchecks)
	require.True(t, synced)
	require.False(t, afterStep)
	require.ErrorIs(t, recvErr, lost)
	require.ErrorIs(t, recvErr, backendidentity.ErrMutationOutcomeAmbiguous)
	require.ErrorIs(t, b.terminalStorageAuthorityError(), backendidentity.ErrMutationOutcomeAmbiguous)
	require.Zero(t, got)
	dest, _ := p.stage(t)
	checkRetainedTree(t, dest)
	// The ambiguous write freezes accounting while retaining every charge.
	p.checkRetained(t, true)
}
