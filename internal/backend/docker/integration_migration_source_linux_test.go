//go:build integration && amd64

package docker

import (
	"context"
	"errors"
	"sync"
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
var errInspectionComplete = errors.New("stopped after successful source inspection")

func (p transferTrial) inspectSource(local func(context.Context) error, use func(context.Context, shared.SourcePin, pinnedExport) error) error {
	b := p.source.backend
	dev := p.retained.scannedVolumeRoot.Device
	return p.runExport(func(ctx context.Context, scope migration.Transfer, permit shared.SendPermit) (shared.PublishedSource, error) {
		return permit.WithSender(ctx, b.retentionStore, scope, dev, func(g shared.ExportGuard, _ shared.SourceSender) (shared.SentSource, error) {
			q := sourceSurvey{sourceGuard: g, sourceStore: b.retentionStore, sourceDevice: dev, surveyTransfer: scope, surveyBackend: local}
			err := b.withStoppedExport(ctx, p.retained, p.sourcePlan, q, func(pin shared.SourcePin, v pinnedExport) error {
				return use(ctx, pin, v)
			})
			if err == nil {
				err = errInspectionComplete
			}
			return shared.SentSource{}, err
		})
	})
}

type nilPinContext struct{ context.Context }

func TestIntegration_XFS_SourcePinLifetime(t *testing.T) {
	rig := newTransferRig(t)
	first := rig.prepare(t, 4, 32)
	var foreign shared.SourcePin
	var old pinnedExport
	stop := errors.New("stop during source use")
	err := first.inspectSource(context.Context.Err, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
		foreign, old = pin, v
		require.True(t, pin != (shared.SourcePin{}))
		require.NoError(t, v.CheckRetainedExport(ctx, pin))
		return stop
	})
	require.ErrorIs(t, err, stop)
	require.ErrorIs(t, old.CheckRetainedExport(first.ctx, foreign), errExportStorage)
	first.unchanged(t)

	for _, tc := range []struct {
		name  string
		other shared.SourcePin
	}{
		{"empty", shared.SourcePin{}},
		{"foreign", foreign},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := rig.prepare(t, 4, 32)
			var saved pinnedExport
			var current shared.SourcePin
			calls := 0
			local := func(ctx context.Context) error {
				calls++
				return ctx.Err()
			}
			err := p.inspectSource(local, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
				saved, current = v, pin
				require.True(t, pin != (shared.SourcePin{}) && pin != foreign)
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				// An unrelated caller cannot run a storage check or consume the
				// owner's view, even by presenting an unusable context.
				for _, probe := range []context.Context{ctx, canceled, nil, (*nilPinContext)(nil)} {
					before := calls
					require.ErrorIs(t, v.CheckRetainedExport(probe, tc.other), errExportStorage)
					require.Equal(t, before, calls)
					require.NoError(t, saved.CheckRetainedExport(ctx, current))
					require.Greater(t, calls, before)
				}
				return nil
			})
			require.ErrorIs(t, err, errInspectionComplete)
			before := calls
			require.ErrorIs(t, saved.CheckRetainedExport(p.ctx, current), errExportStorage)
			require.Equal(t, before, calls)
			p.unchanged(t)
		})
	}
}

func TestIntegration_XFS_SourcePinRetirement(t *testing.T) {
	rig := newTransferRig(t)
	lost := errors.New("local storage unavailable")
	for _, name := range []string{"canceled", "nil-context", "typed-nil", "storage", "panic"} {
		t.Run(name, func(t *testing.T) {
			p := rig.prepare(t, 4, 32)
			calls := 0
			inject := false
			local := func(ctx context.Context) error {
				calls++
				if inject {
					inject = false // A retry would succeed if the failed view were restored.
					if name == "panic" {
						panic(lost)
					}
					return lost
				}
				return ctx.Err()
			}
			var saved pinnedExport
			var current shared.SourcePin
			after := 0
			err := p.inspectSource(local, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
				saved, current = v, pin
				require.NoError(t, saved.CheckRetainedExport(ctx, pin))
				before := calls
				switch name {
				case "canceled":
					stopped, cancel := context.WithCancel(ctx)
					cancel()
					require.ErrorIs(t, v.CheckRetainedExport(stopped, pin), context.Canceled)
					require.Equal(t, before, calls)
				case "nil-context", "typed-nil":
					var absent context.Context
					if name == "typed-nil" {
						absent = (*nilPinContext)(nil)
					}
					require.ErrorIs(t, v.CheckRetainedExport(absent, pin), errExportStorage)
					require.Equal(t, before, calls)
				case "storage":
					inject = true
					require.ErrorIs(t, v.CheckRetainedExport(ctx, pin), lost)
					require.Equal(t, before+1, calls)
				case "panic":
					inject = true
					require.PanicsWithValue(t, lost, func() { _ = v.CheckRetainedExport(ctx, pin) })
					require.Equal(t, before+1, calls)
				}
				after = calls
				require.ErrorIs(t, saved.CheckRetainedExport(ctx, pin), errExportStorage)
				require.Equal(t, after, calls)
				return nil // Suppressing the original failure must not allow completion.
			})
			require.Positive(t, after)
			require.ErrorIs(t, err, errExportStorage)
			require.ErrorIs(t, saved.CheckRetainedExport(p.ctx, current), errExportStorage)
			require.Equal(t, after, calls)
			p.unchanged(t)
		})
	}
}

func TestIntegration_XFS_SourcePinCallerPanic(t *testing.T) {
	p := newTransferRig(t).prepare(t, 4, 32)
	stop := errors.New("panic during source use")
	var saved pinnedExport
	var current shared.SourcePin
	calls := 0
	local := func(ctx context.Context) error {
		calls++
		return ctx.Err()
	}
	require.PanicsWithValue(t, stop, func() {
		_ = p.inspectSource(local, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
			saved, current = v, pin
			require.NoError(t, v.CheckRetainedExport(ctx, pin))
			panic(stop)
		})
	})
	before := calls
	require.ErrorIs(t, saved.CheckRetainedExport(p.ctx, current), errExportStorage)
	require.Equal(t, before, calls)
	p.unchanged(t)
}

func TestIntegration_XFS_SourcePinReturn(t *testing.T) {
	p := newTransferRig(t).prepare(t, 4, 32)
	lost := errors.New("storage lost on return from source use")
	var saved pinnedExport
	var current shared.SourcePin
	returning := false
	checked := false
	local := func(ctx context.Context) error {
		if returning {
			// The owner's final check runs privately, after revocation.
			require.True(t, saved.exportCheck.inspectionClosing.Load())
			require.ErrorIs(t, saved.CheckRetainedExport(ctx, current), errExportStorage)
			checked = true
			return lost
		}
		return ctx.Err()
	}
	err := p.inspectSource(local, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
		saved, current = v, pin
		require.NoError(t, v.CheckRetainedExport(ctx, pin))
		returning = true
		return nil
	})
	require.ErrorIs(t, err, lost)
	require.True(t, checked)
	require.ErrorIs(t, saved.CheckRetainedExport(p.ctx, current), errExportStorage)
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
	stop := errors.New("finish while another source check holds the files")
	for _, tc := range []struct {
		name           string
		callback, want error
	}{
		{"success", nil, errExportStorage},
		{"failure", stop, stop},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := rig.prepare(t, 4, 32)
			entered, release := make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(release) })
			defer resume()
			pending, result := make(chan error, 1), make(chan error, 1)
			var saved pinnedExport
			var current shared.SourcePin
			var block atomic.Bool
			local := func(ctx context.Context) error {
				if block.Swap(false) {
					close(entered)
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return ctx.Err()
			}
			go func() {
				result <- p.inspectSource(local, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
					saved, current = v, pin
					block.Store(true)
					go func() { pending <- v.CheckRetainedExport(ctx, pin) }()
					select {
					case <-entered:
						return tc.callback
					case <-ctx.Done():
						return ctx.Err()
					}
				})
			}()
			select {
			case <-entered:
			case err := <-result:
				t.Fatalf("source returned before the check entered: %v", err)
			case <-p.ctx.Done():
				t.Fatal(p.ctx.Err())
			}
			// Wait for actual revocation. A second copy must be rejected
			// even while the first still holds the inspection lock.
			require.Eventually(t, saved.exportCheck.inspectionClosing.Load, 10*time.Second, time.Millisecond)
			retry := make(chan error, 1)
			go func() { retry <- saved.CheckRetainedExport(p.ctx, current) }()
			require.ErrorIs(t, p.awaitSource(t, retry), errExportStorage)
			select {
			case err := <-result:
				t.Fatalf("source returned during the in-flight recheck: %v", err)
			default:
			}
			resume()
			require.ErrorIs(t, p.awaitSource(t, pending), errExportStorage)
			require.ErrorIs(t, p.awaitSource(t, result), tc.want)
			require.ErrorIs(t, saved.CheckRetainedExport(p.ctx, current), errExportStorage)
			p.unchanged(t)
		})
	}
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
