//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
)

// Stop at the pin handoff inside a real source borrow. The test can
// inspect the files and fail the call. It cannot issue a send receipt.
func (p transferTrial) inspectSource(use func(context.Context, shared.SourcePin, pinnedExport) error) error {
	b := p.source.backend
	dev := p.retained.scannedVolumeRoot.Device
	return p.runExport(func(ctx context.Context, scope migration.Transfer, permit shared.SendPermit) (shared.PublishedSource, error) {
		return permit.WithSender(ctx, b.retentionStore, scope, dev, func(g shared.ExportGuard, _ shared.SourceSender) (shared.SentSource, error) {
			q := sourceSurvey{sourceGuard: g, sourceStore: b.retentionStore, sourceDevice: dev, surveyTransfer: scope, surveyBackend: context.Context.Err}
			err := b.withStoppedExport(ctx, p.retained, p.sourcePlan, q, func(v pinnedExport) error {
				return use(ctx, v.exportCheck.exportBinding, v)
			})
			if err == nil {
				err = errors.New("source inspection unexpectedly completed")
			}
			return shared.SentSource{}, err
		})
	})
}

func TestIntegration_XFS_SourcePinLifetime(t *testing.T) {
	rig := newTransferRig(t)
	first := rig.prepare(t, 4, 32)
	var foreign shared.SourcePin
	stop := errors.New("stop during source use")
	err := first.inspectSource(func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
		foreign = pin
		require.True(t, pin != (shared.SourcePin{}))
		require.NoError(t, v.CheckRetainedExport(ctx, pin))
		return stop
	})
	require.ErrorIs(t, err, stop)
	first.unchanged(t)

	p := rig.prepare(t, 4, 32)
	lost := errors.New("storage lost on return from source use")
	var saved pinnedExport
	var current shared.SourcePin
	calls := 0
	err = p.inspectSource(func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
		saved, current = v, pin
		require.True(t, pin != (shared.SourcePin{}) && pin != foreign)
		refresh := v.exportCheck.refreshSource
		v.exportCheck.refreshSource = func(ctx context.Context) error {
			calls++
			if err := refresh(ctx); err != nil {
				return err
			}
			if calls == 2 {
				return lost
			}
			return nil
		}
		require.ErrorIs(t, v.CheckRetainedExport(ctx, foreign), errExportStorage)
		require.Zero(t, calls)
		require.NoError(t, saved.CheckRetainedExport(ctx, current))
		require.Equal(t, 1, calls)
		return nil
	})
	require.ErrorIs(t, err, lost)
	require.ErrorIs(t, saved.CheckRetainedExport(p.ctx, current), errExportStorage)
	require.Equal(t, 2, calls)
	p.unchanged(t)
}

func (p transferTrial) awaitSource(t *testing.T, signal <-chan error) error {
	t.Helper()
	select {
	case err := <-signal:
		return err
	case <-p.ctx.Done():
		t.Fatal("source did not return before the session deadline")
		return p.ctx.Err()
	}
}

func TestIntegration_XFS_SourceInspectionDrain(t *testing.T) {
	rig := newTransferRig(t)
	p := rig.prepare(t, 4, 32)
	entered, returning, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	pending, result := make(chan error, 1), make(chan error, 1)
	stop := errors.New("finish while another source check holds the files")
	var saved pinnedExport
	var current shared.SourcePin
	go func() {
		result <- p.inspectSource(func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
			saved, current = v, pin
			refresh := v.exportCheck.refreshSource
			v.exportCheck.refreshSource = func(ctx context.Context) error {
				close(entered)
				select {
				case <-release:
					return refresh(ctx)
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			go func() { pending <- saved.CheckRetainedExport(ctx, current) }()
			select {
			case <-entered:
				close(returning)
				return stop
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-returning:
	case err := <-result:
		close(release)
		t.Fatalf("source returned before the check entered: %v", err)
	case <-p.ctx.Done():
		close(release)
		t.Fatal(p.ctx.Err())
	}
	// The source callback is leaving with an error. Neither its caller
	// nor the copied checker can release the handles during the refresh.
	select {
	case err := <-result:
		close(release)
		t.Fatalf("source returned during the in-flight recheck: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	require.NoError(t, p.awaitSource(t, pending))
	require.ErrorIs(t, p.awaitSource(t, result), stop)
	require.ErrorIs(t, saved.CheckRetainedExport(p.ctx, current), errExportStorage)
	p.unchanged(t)
}

func TestIntegration_XFS_SourceWaitLoss(t *testing.T) {
	rig := newTransferRig(t)
	for _, gate := range []string{"namespace", "directory"} {
		t.Run(gate, func(t *testing.T) {
			p := rig.prepare(t, 4, 32)
			b := p.source.backend
			var listed atomic.Bool
			b.docker = &mockDockerClient{ListVolumeWritersFn: func(context.Context) ([]ContainerInfo, error) {
				listed.Store(true)
				return nil, nil
			}}
			access := &b.volumeAccess
			id, err := fsidentity.InspectDirectory(p.retained.HostPath(p.names[1].value()))
			require.NoError(t, err)
			var release func()
			if gate == "namespace" {
				release, err = access.retainNamespace(p.ctx, p.names)
				require.NoError(t, err)
			} else {
				held, err := access.reserve(p.ctx, []fsidentity.Identity{id})
				require.NoError(t, err)
				release = held.release
			}
			defer release()
			result := make(chan error, 1)
			go func() { result <- p.runSender() }()
			require.Eventually(t, func() bool {
				access.mu.Lock()
				defer access.mu.Unlock()
				if gate == "namespace" {
					entry := access.scopes[p.scope.Source.Intent.SourceLease]
					return entry != nil && entry.users == 2
				}
				entry := access.active[id]
				return entry != nil && entry.users == 2
			}, 10*time.Second, 5*time.Millisecond)
			// A rescan no longer identifies the root captured at admission.
			// The original context is live, so cancellation cannot mask a
			// missing survey between the wait and the inventory read.
			p.retained.mu.Lock()
			p.retained.scannedVolumeRoot = p.staging.scannedVolumeRoot
			p.retained.mu.Unlock()
			release()
			require.ErrorIs(t, p.awaitSource(t, result), errExportStorage)
			require.NoError(t, p.ctx.Err())
			require.False(t, listed.Load())
			p.unchanged(t)
		})
	}
}

func TestIntegration_XFS_SourceLateLaunch(t *testing.T) {
	rig := newTransferRig(t)
	p := rig.prepare(t, 4, 32)
	b := p.source.backend
	callbacks := b.callbackStore
	journal, err := shared.NewVolumeLaunchJournal(callbacks)
	require.NoError(t, err)
	operations, err := shared.NewOperationSettlement(callbacks, b.releaseStore)
	require.NoError(t, err)
	launch := volumeDispatchForJournal(t, callbacks, operations)
	second, err := fsidentity.InspectDirectory(p.retained.HostPath(p.names[1].value()))
	require.NoError(t, err)
	pending, err := journal.PendingCount()
	require.NoError(t, err)
	require.Zero(t, pending)
	started := false
	b.docker = &mockDockerClient{ListVolumeWritersFn: func(context.Context) ([]ContainerInfo, error) {
		// Another lease registered this directory after the first check.
		// It has no visible container yet. Only the second journal read
		// can prevent a seemingly clean listing from authorizing a send.
		launch.execute(t, func(_ context.Context, q *quiescedVolumes) error {
			_, err := journal.Begin(q.mutations.volumeLaunchOrigin(), []fsidentity.Identity{second})
			if err != nil {
				return err
			}
			started = true
			return nil
		})
		return nil, nil
	}}
	err = p.runSender()
	require.True(t, started, "sender returned %v", err)
	require.ErrorIs(t, err, shared.ErrTransferBusy)
	pending, err = journal.PendingCount()
	require.NoError(t, err)
	require.Equal(t, 1, pending)
	require.NoError(t, journal.CheckNamespace(p.scope.Source.Intent.SourceLease))
	require.NoError(t, p.ctx.Err())
	p.unchanged(t)
}
