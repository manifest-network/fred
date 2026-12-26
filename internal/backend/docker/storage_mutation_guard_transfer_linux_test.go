package docker

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
)

// A child context's cancellation notification can lag behind its parent.
// Retain the synchronous Err result but delay all notifications until
// after the operation has detached.
type delayedAdapterStop struct{ context.Context }

func (delayedAdapterStop) Value(any) any                { return nil }
func (delayedAdapterStop) AfterFunc(func()) func() bool { return func() bool { return true } }

func TestImportAdapterLifetime(t *testing.T) {
	for _, fault := range []string{"ok", "stopped", "store-entry", "setup", "waiting", "late-stop", "late-store", "late-caller", "panic"} {
		t.Run(fault, func(t *testing.T) {
			b, _ := newBackendWithRetention(t)
			original := b.retentionStore
			defer func() { b.retentionStore = original }()
			caller, cancelCall := context.WithCancel(t.Context())
			defer cancelCall()
			shutdown, stop := context.WithCancel(t.Context())
			defer stop()
			b.stopCtx = shutdown
			if fault == "late-stop" {
				b.stopCtx = delayedAdapterStop{shutdown}
			}
			x := newXFSVolumeManager(t.TempDir(), "", 0, slog.Default())
			p, err := newImportPreparer(storageMutationOperations{backend: b, volumes: x})
			require.NoError(t, err)
			f := planCase(t)
			plan, err := f.layout()
			require.NoError(t, err)
			scope := f.scope(t)
			var opened *importFiles
			var waiting context.Context
			var entered bool
			p.preparePrivate = func(_ context.Context, _ plannedInstance, _ shared.StagePermit, files *importFiles) (freshImport, error) {
				opened = files
				files.heldDirectory, err = os.Open(t.TempDir())
				require.NoError(t, err)
				files.heldMarker, err = os.Open(os.DevNull)
				require.NoError(t, err)
				if fault == "setup" {
					b.retentionStore = nil
				}
				return freshImport{}, nil
			}
			p.receivePrivate = func(ctx context.Context, _ importDelivery, _ shared.ReceivePermit) (shared.ComparedStage, error) {
				entered = true
				waiting = ctx
				require.NoError(t, ctx.Err())
				switch fault {
				case "waiting":
					stop()
					select {
					case <-ctx.Done():
						return shared.ComparedStage{}, ctx.Err()
					case <-time.After(2 * time.Second):
						t.Fatal("backend stop did not wake the adapter")
					}
				case "late-stop":
					stop()
				case "late-store":
					b.retentionStore = nil
				case "late-caller":
					cancelCall()
				case "panic":
					panic("abandoned receiver")
				}
				return shared.ComparedStage{}, nil
			}
			receive := p.receiverFor(plan)
			require.NotNil(t, receive)
			if fault == "stopped" {
				stop()
			}
			if fault == "store-entry" {
				b.retentionStore = nil
			}
			call := func() {
				got, err := receive(delayedAdapterStop{caller}, scope, shared.ReceivePermit{})
				require.Zero(t, got)
				switch fault {
				case "ok":
					require.NoError(t, err)
				case "late-caller", "waiting":
					require.ErrorIs(t, err, context.Canceled)
				default:
					require.ErrorIs(t, err, shared.ErrTransferConflict)
				}
			}
			if fault == "panic" {
				require.PanicsWithValue(t, "abandoned receiver", call)
			} else {
				call()
			}
			if fault == "stopped" || fault == "store-entry" {
				require.Nil(t, opened)
				return
			}
			require.NotNil(t, opened)
			require.True(t, opened.pinsReturned)
			_, e := opened.heldDirectory.Stat()
			require.ErrorIs(t, e, os.ErrClosed)
			_, e = opened.heldMarker.Stat()
			require.ErrorIs(t, e, os.ErrClosed)
			require.Equal(t, fault != "setup", entered)
			if entered {
				require.ErrorIs(t, waiting.Err(), context.Canceled)
			}
		})
	}
}

// Deliver cancellation exactly as the shutdown callback is detached.
// Err on the original context changes before the derived work wakes.
type adapterDetachStop struct {
	delayedAdapterStop
	detached func()
}

func (s adapterDetachStop) AfterFunc(func()) func() bool {
	return func() bool { s.detached(); return true }
}

type passedAdapterDeadline struct{ context.Context }

func (passedAdapterDeadline) Deadline() (time.Time, bool) { return time.Unix(1, 0), true }

func TestTransferAdapterDetachment(t *testing.T) {
	for _, fault := range []string{"ok", "caller", "shutdown", "during-check", "expired"} {
		t.Run(fault, func(t *testing.T) {
			caller, cancel := context.WithCancel(t.Context())
			defer cancel()
			backend, stop := context.WithCancel(t.Context())
			defer stop()
			var entered, detached bool
			shutdown := adapterDetachStop{delayedAdapterStop{backend}, func() {
				detached = true
				switch fault {
				case "caller":
					cancel()
				case "shutdown":
					stop()
				}
			}}
			var parent context.Context = delayedAdapterStop{caller}
			if fault == "expired" {
				parent = passedAdapterDeadline{parent}
			}
			result, err := withAdapterLifetime(parent, shutdown, func(work context.Context) error {
				if entered {
					require.True(t, detached)
					if fault == "during-check" {
						cancel()
						// Force the caller to check again after this wait.
						return nil
					}
				}
				return work.Err()
			}, func(context.Context) (shared.PublishedSource, error) {
				entered = true
				return shared.PublishedSource{}, nil
			})
			require.True(t, detached)
			require.Equal(t, fault != "expired", entered)
			require.Zero(t, result)
			switch fault {
			case "ok":
				require.NoError(t, err)
			case "shutdown":
				require.ErrorIs(t, err, shared.ErrTransferConflict)
			case "expired":
				require.ErrorIs(t, err, context.DeadlineExceeded)
			default:
				require.ErrorIs(t, err, context.Canceled)
			}
		})
	}
}

// Neither callback wakes the linked context in this schedule. A journal
// check inside the scope must close Done and wake existing children.
func TestAdapterWorkSeesDelayedCancellation(t *testing.T) {
	for _, source := range []string{"caller", "backend"} {
		t.Run(source, func(t *testing.T) {
			caller, cancel := context.WithCancel(t.Context())
			defer cancel()
			backend, stop := context.WithCancel(t.Context())
			defer stop()
			got, err := withAdapterLifetime(delayedAdapterStop{caller}, delayedAdapterStop{backend}, func(work context.Context) error {
				return work.Err()
			}, func(work context.Context) (shared.PublishedSource, error) {
				child, finish := context.WithCancel(work)
				defer finish()
				require.NoError(t, work.Err())
				if source == "caller" {
					cancel()
				} else {
					stop()
				}
				require.ErrorIs(t, work.Err(), context.Canceled)
				select {
				case <-work.Done():
				default:
					t.Fatal("Err reported cancellation with Done still open")
				}
				require.ErrorIs(t, child.Err(), context.Canceled)
				return shared.PublishedSource{}, work.Err()
			})
			require.Zero(t, got)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

// The deadline is fixed at construction. Unlike a real timer, this
// clock cannot deliver cancellation, even after the deadline passes.
type unsignaledDeadline struct {
	delayedAdapterStop
	by time.Time
}

func (c unsignaledDeadline) Deadline() (time.Time, bool) { return c.by, true }

func TestAdapterWorkDeadline(t *testing.T) {
	for _, kind := range []string{"pending-timer", "pending-notification", "explicit-cancel", "backend-deadline"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				deadline := time.Now().Add(time.Second)
				caller := ctx
				var shutdown context.Context
				want := context.DeadlineExceeded
				switch kind {
				case "pending-timer":
					caller = unsignaledDeadline{delayedAdapterStop{ctx}, deadline}
				case "pending-notification":
					timed, stop := context.WithDeadline(ctx, deadline)
					defer stop()
					caller = delayedAdapterStop{timed}
				case "backend-deadline":
					shutdown = unsignaledDeadline{delayedAdapterStop{ctx}, deadline}
					want = context.Canceled
				case "explicit-cancel":
					// A cancellation cause alone must not reclassify Err.
					want = context.Canceled
				}
				err := withAdapterScope(caller, shutdown, func(c context.Context) error { return c.Err() }, func(work context.Context) error {
					require.NoError(t, work.Err())
					child, finish := context.WithCancel(work)
					defer finish()
					notified := make(chan error, 1)
					detach := context.AfterFunc(work, func() { notified <- work.Err() })
					defer detach()
					if kind == "explicit-cancel" {
						cancel(context.DeadlineExceeded)
					} else {
						time.Sleep(2 * time.Second)
					}
					if kind == "pending-notification" {
						require.ErrorIs(t, caller.Err(), context.DeadlineExceeded)
					}
					if kind == "pending-timer" {
						require.NoError(t, caller.Err())
					}
					const readers = 8
					answers := make(chan error, readers)
					for range readers {
						go func() {
							got := work.Err()
							select {
							case <-work.Done():
								answers <- got
							default:
								answers <- nil
							}
						}()
					}
					for range readers {
						require.Equal(t, want, <-answers)
					}
					synctest.Wait()
					select {
					case seen := <-notified:
						require.Equal(t, want, seen)
					default:
						t.Fatal("work cancellation failed to notify callback")
					}
					select {
					case <-child.Done():
						require.Error(t, child.Err())
					default:
						t.Fatal("child still waiting after owner stopped")
					}
					if want == context.DeadlineExceeded {
						require.ErrorIs(t, context.Cause(work), want)
						require.ErrorIs(t, context.Cause(child), want)
					}
					cancel(nil)
					return work.Err()
				})
				require.Equal(t, want, err)
			})
		})
	}
}
