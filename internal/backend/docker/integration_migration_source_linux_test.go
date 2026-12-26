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
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
)

// Stop at the pin handoff inside a real source borrow. The test can
// inspect the files and fail the call. It cannot issue a send receipt.
var errInspectionComplete = errors.New("stopped after successful source inspection")

func (p transferTrial) inspectSource(t *testing.T, local func(context.Context) error, use func(context.Context, shared.SourcePin, pinnedExport) error) error {
	t.Helper()
	b := p.source.backend
	dev := p.retained.scannedVolumeRoot.Device
	return p.runExport(func(ctx context.Context, scope migration.Transfer, permit shared.SendPermit) (shared.PublishedSource, error) {
		return permit.WithSender(ctx, b.retentionStore, scope, dev, func(g shared.ExportGuard, _ shared.SourceSender) (shared.SentSource, error) {
			q := sourceSurvey{sourceGuard: g, sourceStore: b.retentionStore, sourceDevice: dev, surveyTransfer: scope, surveyBackend: local}
			err := b.withStoppedExport(ctx, p.retained, p.sourcePlan, q, func(pin shared.SourcePin, v pinnedExport) error {
				// Capture both originals before the test can copy the reader.
				files := v.exportCheck.sourceObservation.sourceFiles
				dir, marker := files.stoppedDirectory, files.stoppedMarker
				t.Cleanup(func() {
					for _, f := range []*os.File{dir, marker} {
						_, err := f.Stat()
						require.ErrorIs(t, err, os.ErrClosed)
					}
				})
				return use(ctx, pin, v)
			})
			if err == nil {
				err = errInspectionComplete
			}
			return shared.SentSource{}, err
		})
	})
}

func (p transferTrial) checkSourceSpent(t *testing.T) {
	t.Helper()
	p.senderProbe.RequireIdle(t)
	require.ErrorIs(t, p.checkSenderSpent(t), shared.ErrTransferConflict)
	p.unchanged(t)
}

type nilPinContext struct{ context.Context }

func TestIntegration_XFS_SourcePinLifetime(t *testing.T) {
	rig := newTransferRig(t)
	first := rig.prepare(t, 4, 32)
	var foreign shared.SourcePin
	var old pinnedExport
	stop := errors.New("stop during source use")
	err := first.inspectSource(t, context.Context.Err, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
		foreign, old = pin, v
		require.True(t, pin != (shared.SourcePin{}))
		require.NoError(t, v.CheckRetainedExport(ctx, pin))
		return stop
	})
	require.ErrorIs(t, err, stop)
	require.ErrorIs(t, old.CheckRetainedExport(first.ctx, foreign), errExportStorage)
	first.checkSourceSpent(t)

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
			var calls, beforeReturn int
			local := func(ctx context.Context) error {
				calls++
				return ctx.Err()
			}
			err := p.inspectSource(t, local, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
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
					require.Equal(t, before+2, calls)
				}
				beforeReturn = calls
				return nil
			})
			require.ErrorIs(t, err, errInspectionComplete)
			// Two checks bracket the private file read. The independent
			// reservation survey must not stand in for either one.
			require.Equal(t, beforeReturn+3, calls)
			before := calls
			require.ErrorIs(t, saved.CheckRetainedExport(p.ctx, current), errExportStorage)
			require.Equal(t, before, calls)
			p.checkSourceSpent(t)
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
			err := p.inspectSource(t, local, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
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
			p.checkSourceSpent(t)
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
		_ = p.inspectSource(t, local, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
			saved, current = v, pin
			require.NoError(t, v.CheckRetainedExport(ctx, pin))
			panic(stop)
		})
	})
	before := calls
	require.ErrorIs(t, saved.CheckRetainedExport(p.ctx, current), errExportStorage)
	require.Equal(t, before, calls)
	p.checkSourceSpent(t)
}

func TestIntegration_XFS_SourcePinReturn(t *testing.T) {
	p := newTransferRig(t).prepare(t, 4, 32)
	lost := errors.New("storage lost on return from source use")
	var saved pinnedExport
	var current shared.SourcePin
	returning := false
	checks := 0
	local := func(ctx context.Context) error {
		if returning {
			// The owner's final check runs privately, after revocation.
			require.True(t, saved.exportCheck.inspectionClosing.Load())
			require.ErrorIs(t, saved.CheckRetainedExport(ctx, current), errExportStorage)
			// Fail the post-read check. TestIntegration_XFS_SourcePinLifetime
			// counts both calls around the read and the later reservation
			// survey, which could otherwise supply the second call here.
			checks++
			if checks == 2 {
				return lost
			}
		}
		return ctx.Err()
	}
	err := p.inspectSource(t, local, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
		saved, current = v, pin
		require.NoError(t, v.CheckRetainedExport(ctx, pin))
		returning = true
		return nil
	})
	require.ErrorIs(t, err, lost)
	require.Equal(t, 2, checks)
	require.ErrorIs(t, saved.CheckRetainedExport(p.ctx, current), errExportStorage)
	p.checkSourceSpent(t)
}

func TestIntegration_XFS_SourcePinFinalMarker(t *testing.T) {
	p := newTransferRig(t).prepare(t, 4, 32)
	marker := filepath.Join(p.retained.HostPath(p.names[p.scope.Volume-1].value()), projectIDFile)
	before, err := os.Stat(marker)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), before.Mode().Perm())
	restore := sync.OnceFunc(func() { require.NoError(t, os.Chmod(marker, before.Mode().Perm())) })
	defer restore()

	changed := false
	err = p.inspectSource(t, context.Context.Err, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
		require.NoError(t, v.CheckRetainedExport(ctx, pin))
		// Leave the same device, inode, contents and grant in place. Only
		// a fresh inspection of the selected XFS marker can see the loss.
		require.NoError(t, os.Chmod(marker, 0400))
		changed = true
		return nil
	})
	require.True(t, changed)
	require.ErrorIs(t, err, errExportStorage)
	require.NoError(t, p.ctx.Err())
	restore()
	p.checkSourceSpent(t)
}

func (p transferTrial) awaitSource(t *testing.T, signal <-chan error) error {
	t.Helper()
	select {
	case err := <-signal:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("source check did not drain")
		return context.DeadlineExceeded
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
			var group sync.WaitGroup
			defer group.Wait()
			defer p.cancelSender()
			resume := sync.OnceFunc(func() { close(release) })
			defer resume()
			pending, result := make(chan error, 1), make(chan error, 1)
			var saved pinnedExport
			var current shared.SourcePin
			var block, resumed atomic.Bool
			local := func(ctx context.Context) error {
				if block.Swap(false) {
					close(entered)
					select {
					case <-release:
						resumed.Store(true)
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return ctx.Err()
			}
			group.Go(func() {
				err := p.inspectSource(t, local, func(ctx context.Context, pin shared.SourcePin, v pinnedExport) error {
					saved, current = v, pin
					block.Store(true)
					group.Go(func() { pending <- v.CheckRetainedExport(ctx, pin) })
					select {
					case <-entered:
						return tc.callback
					case <-ctx.Done():
						return ctx.Err()
					}
				})
				if !resumed.Load() {
					t.Errorf("source released before the in-flight storage check resumed (returned %v)", err)
				}
				result <- err
			})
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
			group.Go(func() { retry <- saved.CheckRetainedExport(p.ctx, current) })
			require.ErrorIs(t, p.awaitSource(t, retry), errExportStorage)
			select {
			case err := <-result:
				t.Fatalf("source returned during the in-flight recheck: %v", err)
			case <-time.After(50 * time.Millisecond):
			}
			resume()
			require.ErrorIs(t, p.awaitSource(t, pending), errExportStorage)
			require.ErrorIs(t, p.awaitSource(t, result), tc.want)
			require.ErrorIs(t, saved.CheckRetainedExport(p.ctx, current), errExportStorage)
			p.checkSourceSpent(t)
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
			original := b.storageAuthority
			defer func() { b.storageAuthority = original }()
			var group sync.WaitGroup
			defer group.Wait()
			// Keep the physical reservation blocked as well. A missing
			// namespace recheck would now enter a second wait and could
			// otherwise be hidden by the survey after that wait.
			var releaseNamespace func()
			if gate == "namespace" {
				releaseNamespace, err = access.retainNamespace(p.ctx, p.names)
				require.NoError(t, err)
				defer releaseNamespace()
			}
			held, err := access.reserve(p.ctx, []fsidentity.Identity{id})
			require.NoError(t, err)
			defer held.release()
			defer p.cancelSender()
			result := make(chan error, 1)
			group.Go(func() { result <- p.runSender() })
			waiting := func() bool {
				access.mu.Lock()
				defer access.mu.Unlock()
				if gate == "namespace" {
					entry := access.scopes[p.scope.Source.Intent.SourceLease]
					return entry != nil && entry.users == 2
				}
				entry := access.active[id]
				return entry != nil && entry.users == 2
			}
			tick := time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
			deadline := time.After(10 * time.Second)
			for !waiting() {
				select {
				case err := <-result:
					t.Fatalf("sender returned before the %s wait: %v", gate, err)
				case <-deadline:
					t.Fatalf("sender did not reach the %s wait", gate)
				case <-tick.C:
				}
			}
			// The waiter is behind the held reservation. Change only the
			// backend binding in the directory case. The allocator index
			// stays valid, so writerInventory cannot hide a missed survey.
			want := errExportStorage
			if gate == "namespace" {
				p.retained.mu.Lock()
				p.retained.scannedVolumeRoot = p.staging.scannedVolumeRoot
				p.retained.mu.Unlock()
				releaseNamespace()
			} else {
				want = shared.ErrTransferConflict
				b.storageAuthority = p.destination.backend.storageAuthority
				held.release()
			}
			select {
			case err := <-result:
				b.storageAuthority = original
				require.ErrorIs(t, err, want)
				require.NotErrorIs(t, err, fsidentity.ErrDirectoryIdentityChanged)
			case <-time.After(5 * time.Second):
				t.Fatalf("sender kept waiting after the %s survey lost authority", gate)
			}
			held.release()
			require.NoError(t, p.ctx.Err())
			require.False(t, listed.Load())
			p.checkSourceSpent(t)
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
	// Reaching measurement would open the first volume's project marker.
	// Exercise the watch once, then demand no further opens by the sender.
	marker := filepath.Join(p.retained.HostPath(p.names[0].value()), projectIDFile)
	watcher, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	require.NoError(t, err)
	defer func() { _ = unix.Close(watcher) }()
	watch, err := unix.InotifyAddWatch(watcher, marker, unix.IN_OPEN)
	require.NoError(t, err)
	watched := map[int]string{watch: marker}
	control, err := os.Open(marker)
	require.NoError(t, err)
	require.NoError(t, control.Close())
	require.Equal(t, map[string]bool{marker: true}, openedVolumeRoots(t, watcher, watched))
	err = p.runSender()
	require.Empty(t, openedVolumeRoots(t, watcher, watched))
	require.True(t, started, "sender returned %v", err)
	require.ErrorIs(t, err, shared.ErrTransferBusy)
	pending, err = journal.PendingCount()
	require.NoError(t, err)
	require.Equal(t, 1, pending)
	require.NoError(t, journal.CheckNamespace(p.scope.Source.Intent.SourceLease))
	require.NoError(t, p.ctx.Err())
	p.checkSourceSpent(t)
}
