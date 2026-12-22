//go:build integration

package shared

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

// Keep a real cgroup lock and a paired mTLS connection while exercising
// the journal. The storage action is deliberately inert.
func TestIntegration_WorkerPreparationSpend(t *testing.T) {
	p := newAdmissionPair(t)
	_, y := p.paired(t)
	enter := liveWorker(t, p.scope.Source.Intent.Destination)
	require.NoError(t, enter(func(g workerGuard) error {
		launch, err := g.claimImport(y)
		require.NoError(t, err)
		s := p.b.store
		dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
		other := p.scope
		other.Epoch++
		check := p.unchanged(t)
		var count atomic.Int32
		var escaped StageGuard
		permit := launch.stagePermit()
		copied := launch
		second := copied.stagePermit()
		op := func(StageGuard) error { count.Add(1); return nil }
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, permit.rejectedStage(t, ctx, s, p.scope, dev, op), context.Canceled)
		require.ErrorIs(t, permit.rejectedStage(t, pastClaimDeadline{t.Context()}, s, p.scope, dev, op), context.DeadlineExceeded)
		require.ErrorIs(t, permit.rejectedStage(t, t.Context(), s, other, dev, op), ErrTransferConflict)
		require.ErrorIs(t, permit.rejectedStage(t, t.Context(), p.a.stores.retentions, p.scope, dev, op), ErrTransferConflict)
		require.ErrorIs(t, permit.rejectedStage(t, t.Context(), s, p.scope, dev+1, op), ErrTransferConflict)
		require.ErrorIs(t, permit.rejectedStage(t, t.Context(), s, p.scope, dev, nil), ErrTransferConflict)
		require.NoError(t, g.idleGroup.WithExclusive(p.scope.Source.Intent.Destination, g.volumeDevice, func(worker.Exclusive) error {
			require.ErrorIs(t, permit.rejectedStage(t, t.Context(), s, p.scope, dev, op), ErrTransferBusy)
			return nil
		}))
		require.False(t, launch.preparationSpent.Load())
		require.Zero(t, count.Load())
		check()
		drain := func() error { return g.drainRetainedImport(s, p.reservation, p.b.drain(t, p.scope)) }
		stop := errors.New("disk failure")
		err = permit.rejectedStage(t, t.Context(), s, p.scope, dev, func(guard StageGuard) error {
			escaped = guard
			count.Add(1)
			require.NoError(t, guard.Check(s, p.scope, dev))
			require.ErrorIs(t, guard.Check(s, other, dev), ErrTransferConflict)
			require.ErrorIs(t, guard.Check(s, p.scope, dev+1), ErrTransferConflict)
			require.ErrorIs(t, guard.Check(p.a.stores.retentions, p.scope, dev), ErrTransferConflict)
			// Both operations take the pool mutex and open a transaction.
			// Neither may block behind synchronous storage work here.
			require.ErrorIs(t, drain(), ErrTransferBusy)
			check()
			done := make(chan error, 1)
			go func() { done <- second.rejectedStage(t, t.Context(), s, p.scope, dev, op) }()
			require.ErrorIs(t, <-done, ErrTransferBusy)
			require.NoError(t, guard.Check(s, p.scope, dev))
			return stop
		})
		require.ErrorIs(t, err, stop)
		require.ErrorIs(t, escaped.Check(s, p.scope, dev), ErrTransferBusy)
		require.ErrorIs(t, second.rejectedStage(t, t.Context(), s, p.scope, dev, op), ErrTransferBusy)
		require.Equal(t, int32(1), count.Load())
		check()
		return drain()
	}))
}

func TestIntegration_WorkerPreparationRevocation(t *testing.T) {
	for _, fault := range []string{"drained", "closed", "escaped", "canceled", "disconnect", "panic"} {
		t.Run(fault, func(t *testing.T) {
			p := newAdmissionPair(t)
			_, y := p.paired(t)
			enter := liveWorker(t, p.scope.Source.Intent.Destination)
			var permit StagePermit
			var dev uint64
			s := p.b.store
			var entered int
			fn := func(StageGuard) error { entered++; return nil }
			require.NoError(t, enter(func(g workerGuard) error {
				launch, err := g.claimImport(y)
				require.NoError(t, err)
				permit = launch.stagePermit()
				dev = unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
				drain := func() error { return g.drainRetainedImport(s, p.reservation, p.b.drain(t, p.scope)) }
				want := ErrTransferBusy
				switch fault {
				case "escaped":
					return nil
				case "drained":
					want = ErrTransferConflict
					require.NoError(t, drain())
				case "closed":
					want = ErrTransferConflict
					require.NoError(t, y.importAttemptReceipt.pulling.channel.Close())
				case "canceled":
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					err := permit.rejectedStage(t, ctx, s, p.scope, dev, func(x StageGuard) error {
						cancel()
						return x.Check(s, p.scope, dev)
					})
					require.ErrorIs(t, err, context.Canceled)
				case "disconnect":
					err := permit.rejectedStage(t, t.Context(), s, p.scope, dev, func(x StageGuard) error {
						require.NoError(t, x.Check(s, p.scope, dev))
						require.NoError(t, y.importAttemptReceipt.pulling.channel.Close())
						return x.Check(s, p.scope, dev)
					})
					require.ErrorIs(t, err, ErrTransferConflict)
				case "panic":
					require.PanicsWithValue(t, "setup", func() {
						_ = permit.rejectedStage(t, t.Context(), s, p.scope, dev, func(StageGuard) error { panic("setup") })
					})
				}
				check := p.unchanged(t)
				require.ErrorIs(t, permit.rejectedStage(t, t.Context(), s, p.scope, dev, fn), want)
				// Refusal after entry must consume the attempt even
				// before the enclosing worker lease is revoked.
				require.ErrorIs(t, permit.rejectedStage(t, t.Context(), s, p.scope, dev, fn), ErrTransferBusy)
				check()
				return drain()
			}))
			check := p.unchanged(t)
			require.ErrorIs(t, permit.rejectedStage(t, t.Context(), s, p.scope, dev, fn), ErrTransferBusy)
			require.Zero(t, entered)
			check()
		})
	}
}

func TestIntegration_WorkerPreparationConcurrentRevocation(t *testing.T) {
	p := newAdmissionPair(t)
	_, y := p.paired(t)
	enter := liveWorker(t, p.scope.Source.Intent.Destination)
	s := p.b.store
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	inside := make(chan struct{})
	leaving := make(chan struct{})
	outcome := make(chan error, 1)
	var finished atomic.Bool
	require.NoError(t, enter(func(g workerGuard) error {
		launch, err := g.claimImport(y)
		require.NoError(t, err)
		dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
		check := p.unchanged(t)
		stop := p.b.drain(t, p.scope)
		defer close(leaving)
		go func() {
			outcome <- launch.stagePermit().rejectedStage(t, ctx, s, p.scope, dev, func(x StageGuard) error {
				defer finished.Store(true)
				close(inside)
				select {
				case <-leaving:
				case <-ctx.Done():
					return ctx.Err()
				}
				// The surrounding callback returns while the storage
				// action still owns the borrow. Its next check must fail.
				for {
					if err := x.Check(s, p.scope, dev); err != nil {
						return err
					}
					time.Sleep(time.Millisecond)
				}
			})
		}()
		select {
		case <-inside:
		case err := <-outcome:
			t.Fatalf("action did not enter: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		drained := make(chan error, 1)
		go func() { drained <- g.drainRetainedImport(s, p.reservation, stop) }()
		select {
		case err := <-drained:
			require.ErrorIs(t, err, ErrTransferBusy)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		check()
		return nil
	}))
	require.True(t, finished.Load(), "kernel lease released during action")
	require.ErrorIs(t, <-outcome, ErrTransferBusy)
	require.NoError(t, enter(func(g workerGuard) error {
		return g.drainRetainedImport(s, p.reservation, p.b.drain(t, p.scope))
	}))
}

func (p StagePermit) rejectedStage(t *testing.T, ctx context.Context, s *RetentionStore, scope migration.Transfer, dev uint64, run func(StageGuard) error) error {
	t.Helper()
	receipt, err := p.WithStage(ctx, s, scope, dev, run)
	if receipt != (StageReceipt{}) {
		t.Error("refused stage issued a receipt")
	}
	return err
}

// Use the original TLS pair and a real group lock. A missing command
// reaches the final kernel check only while the exact claim is current.
// After drain the very same request must fail at the durable phase.
func TestIntegration_WorkerCustody(t *testing.T) {
	p := newAdmissionPair(t)
	x, y := p.paired(t)
	foreign := newAdmissionPair(t)
	foreignSource, foreignTarget := foreign.paired(t)
	var prior StageReceipt
	require.NoError(t, liveWorker(t, foreign.scope.Source.Intent.Destination)(func(g workerGuard) error {
		l, err := g.claimImport(foreignTarget)
		require.NoError(t, err)
		dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
		prior, err = l.stagePermit().WithStage(t.Context(), foreign.b.store, foreign.scope, dev, func(StageGuard) error { return nil })
		return err
	}))
	missing := worker.LaunchAttempt{}
	next := p.scope
	next.Epoch++
	runSource := liveWorker(t, p.scope.Source.Intent.Source)
	runTarget := liveWorker(t, p.scope.Source.Intent.Destination)
	require.NoError(t, runSource(func(g workerGuard) error {
		send, err := g.claimExport(x)
		require.NoError(t, err)
		check := p.unchanged(t)
		require.ErrorIs(t, send.checkExportJournal(t.Context(), stream.SenderLink{}, p.scope, worker.Exclusive{}, missing), ErrTransferConflict)
		require.ErrorIs(t, send.checkExportJournal(t.Context(), foreignSource.senderLink, p.scope, worker.Exclusive{}, missing), ErrTransferConflict)
		require.ErrorIs(t, send.checkExportJournal(t.Context(), x.senderLink, next, worker.Exclusive{}, missing), ErrTransferConflict)
		require.ErrorIs(t, send.checkExportJournal(t.Context(), x.senderLink, p.scope, worker.Exclusive{}, missing), ErrTransferBusy)
		check()
		require.NoError(t, g.drainExport(p.a.settlement, p.pin, p.booking.Target, p.signer().drain(t, p.scope)))
		check = p.unchanged(t)
		require.ErrorIs(t, send.checkExportJournal(t.Context(), x.senderLink, p.scope, worker.Exclusive{}, missing), ErrTransferConflict)
		check()
		return nil
	}))
	// Reopen the same group so a matching domain stamp cannot hide
	// an execution claim from the previous lock lifetime.
	var stale worker.LaunchClaim
	var stamp string
	require.NoError(t, runTarget(func(g workerGuard) error {
		var err error
		stale, stamp, err = g.idleGroup.ReserveLaunch(p.scope.Source.Intent.Destination, g.volumeDevice)
		return err
	}))
	require.NoError(t, runTarget(func(g workerGuard) error {
		current, err := g.checkWorker(p.scope.Source.Intent.Destination)
		require.NoError(t, err)
		require.Equal(t, stamp, current)
		l, err := g.claimImport(y)
		require.NoError(t, err)
		s := p.b.store
		dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
		check := p.unchanged(t)
		type nilContext struct{ context.Context }
		unexpected := func(StageGuard) error { t.Fatal("entered without a live, unused permit"); return nil }
		err = l.stagePermit().rejectedStage(t, (*nilContext)(nil), s, p.scope, dev, unexpected)
		require.ErrorIs(t, err, ErrTransferConflict)
		_, err = l.afterSetup(StageReceipt{})
		require.ErrorIs(t, err, ErrTransferConflict)
		r, err := l.stagePermit().WithStage(t.Context(), s, p.scope, dev, func(guard StageGuard) error {
			a := guard.activePreparation
			old := *a.launch
			old.executionClaim = stale
			wrong := StageGuard{activePreparation: &preparationScope{ctx: a.ctx, launch: &old, borrow: a.borrow}}
			require.ErrorIs(t, wrong.Check(s, p.scope, dev), ErrTransferBusy)
			return guard.Check(s, p.scope, dev)
		})
		require.NoError(t, err)
		require.ErrorIs(t, l.stagePermit().rejectedStage(t, t.Context(), s, p.scope, dev, unexpected), ErrTransferBusy)
		_, err = l.afterSetup(prior)
		require.ErrorIs(t, err, ErrTransferConflict)
		other := l
		other.preparationSpent = new(atomic.Bool)
		other.preparationSpent.Store(true)
		_, err = other.afterSetup(r)
		require.ErrorIs(t, err, ErrTransferConflict)
		other = l
		other.transfer = next
		_, err = other.afterSetup(r)
		require.ErrorIs(t, err, ErrTransferConflict)
		receive, err := l.afterSetup(r)
		require.NoError(t, err)
		visits := 0
		observe := func(domain claimedWorkerDomain) error {
			visits++
			return domain.requireDomain(g.checkWorker(p.scope.Source.Intent.Destination))
		}
		require.ErrorIs(t, receive.withImportOwner(y.receiverLink, p.scope, nil), ErrTransferConflict)
		require.ErrorIs(t, receive.withImportOwner(foreignTarget.receiverLink, p.scope, observe), ErrTransferConflict)
		require.ErrorIs(t, receive.withImportOwner(y.receiverLink, next, observe), ErrTransferConflict)
		require.Zero(t, visits)
		require.NoError(t, receive.withImportOwner(y.receiverLink, p.scope, observe))
		require.Equal(t, 1, visits)
		func() {
			pool, err := s.destinationPool()
			require.NoError(t, err)
			pool.mu.Lock()
			defer pool.mu.Unlock()
			done := make(chan error, 1)
			go func() { done <- receive.withImportOwner(y.receiverLink, p.scope, observe) }()
			select {
			case err := <-done:
				require.ErrorIs(t, err, ErrTransferBusy)
			case <-time.After(5 * time.Second):
				t.Fatal("custody waited on competing pool owner")
			}
			require.Equal(t, 1, visits)
		}()
		require.ErrorIs(t, receive.checkImportJournal(t.Context(), stream.ReceiverLink{}, p.scope, missing), ErrTransferConflict)
		require.ErrorIs(t, receive.checkImportJournal(t.Context(), foreignTarget.receiverLink, p.scope, missing), ErrTransferConflict)
		require.ErrorIs(t, receive.checkImportJournal(t.Context(), y.receiverLink, next, missing), ErrTransferConflict)
		require.ErrorIs(t, receive.checkImportJournal(t.Context(), y.receiverLink, p.scope, missing), ErrTransferBusy)
		check()
		require.NoError(t, g.drainRetainedImport(s, p.reservation, p.b.drain(t, p.scope)))
		check = p.unchanged(t)
		require.ErrorIs(t, receive.checkImportJournal(t.Context(), y.receiverLink, p.scope, missing), ErrTransferConflict)
		require.ErrorIs(t, receive.withImportOwner(y.receiverLink, p.scope, observe), ErrTransferConflict)
		require.Equal(t, 1, visits)
		check()
		return nil
	}))
}

func TestIntegration_WorkerPreparationFinalCheck(t *testing.T) {
	for _, fault := range []string{"closed", "canceled"} {
		t.Run(fault, func(t *testing.T) {
			p := newAdmissionPair(t)
			_, y := p.paired(t)
			run := liveWorker(t, p.scope.Source.Intent.Destination)
			require.NoError(t, run(func(g workerGuard) error {
				l, err := g.claimImport(y)
				require.NoError(t, err)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s := p.b.store
				dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
				check := p.unchanged(t)
				count := 0
				r, err := l.stagePermit().WithStage(ctx, s, p.scope, dev, func(StageGuard) error {
					count++
					if fault == "closed" {
						require.NoError(t, y.importAttemptReceipt.pulling.channel.Close())
					} else {
						cancel()
					}
					return nil
				})
				require.Equal(t, 1, count)
				if fault == "closed" {
					require.ErrorIs(t, err, ErrTransferConflict)
				} else {
					require.ErrorIs(t, err, context.Canceled)
				}
				require.Zero(t, r)
				require.ErrorIs(t, l.stagePermit().rejectedStage(t, t.Context(), s, p.scope, dev, func(StageGuard) error {
					count++
					return nil
				}), ErrTransferBusy)
				require.Equal(t, 1, count)
				_, err = l.afterSetup(r)
				require.ErrorIs(t, err, ErrTransferConflict)
				check()
				return g.drainRetainedImport(s, p.reservation, p.b.drain(t, p.scope))
			}))
		})
	}
}

// Never wait behind a competing pool owner while holding a preparation
// borrow. The attempt stays spent and the booking remains charged.
func TestIntegration_WorkerPreparationPoolContention(t *testing.T) {
	p := newAdmissionPair(t)
	_, y := p.paired(t)
	s := p.b.store
	pool, err := s.destinationPool()
	require.NoError(t, err)
	run := liveWorker(t, p.scope.Source.Intent.Destination)
	require.NoError(t, run(func(g workerGuard) error {
		l, err := g.claimImport(y)
		require.NoError(t, err)
		device := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
		check := p.unchanged(t)
		entered := false
		r, err := l.stagePermit().WithStage(t.Context(), s, p.scope, device, func(guard StageGuard) error {
			entered = true
			pool.mu.Lock()
			done := make(chan error, 1)
			go func() { done <- guard.Check(s, p.scope, device) }()
			select {
			case err := <-done:
				pool.mu.Unlock()
				return err
			case <-time.After(3 * time.Second):
				pool.mu.Unlock()
				<-done
				return errors.New("storage waited on a competing pool owner")
			}
		})
		require.True(t, entered)
		require.ErrorIs(t, err, ErrTransferBusy)
		require.Zero(t, r)
		require.True(t, l.preparationSpent.Load())
		check()
		return g.drainRetainedImport(s, p.reservation, p.b.drain(t, p.scope))
	}))
}

// Simulate delayed timer delivery without changing the deadline
// between calls. The context stays uncanceled until the test returns.
type delayedDomainTimer struct {
	context.Context
	by time.Time
}

func (c delayedDomainTimer) Deadline() (time.Time, bool) { return c.by, true }

func TestIntegration_WorkerStorageDeadline(t *testing.T) {
	for _, at := range []string{"sender", "source", "setup", "mutation"} {
		t.Run(at, func(t *testing.T) {
			p := newAdmissionPair(t)
			x, y := p.paired(t)
			charge := p.b.pool.destinations.total
			peer := p.scope.Source.Intent.Destination
			if at == "sender" || at == "source" {
				peer = p.scope.Source.Intent.Source
			}
			domain := delayedDomainTimer{Context: t.Context(), by: time.Now().Add(4 * time.Second)}
			expire := func() {
				t.Helper()
				time.Sleep(time.Until(domain.by))
				require.NoError(t, domain.Err())
				require.ErrorIs(t, checkClaimContext(domain), context.DeadlineExceeded)
			}
			run := liveWorkerContext(t, domain, peer)
			require.NoError(t, run(func(g workerGuard) error {
				dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
				adapter := context.WithoutCancel(domain)
				entered := false
				if at == "sender" || at == "source" {
					l, err := g.claimExport(x)
					require.NoError(t, err)
					unchanged := p.unchanged(t)
					if at == "source" {
						store := p.a.stores.retentions
						err = l.exportPermit().WithSource(adapter, store, p.scope, dev, func(guard ExportGuard) error {
							entered = true
							require.NoError(t, guard.Check(store, p.scope, dev))
							expire()
							assert.ErrorIs(t, guard.Check(store, p.scope, dev), context.DeadlineExceeded)
							return nil
						})
						require.True(t, entered)
						require.ErrorIs(t, err, context.DeadlineExceeded)
						unchanged()
						return nil
					}
					expire()
					result, err := l.sendPermit().WithSender(adapter, p.a.stores.retentions, p.scope, dev, func(ExportGuard, SourceSender) (SentSource, error) {
						entered = true
						return SentSource{}, nil
					})
					require.False(t, entered)
					require.Zero(t, result)
					require.ErrorIs(t, err, context.DeadlineExceeded)
					unchanged()
					return nil
				}
				l, err := g.claimImport(y)
				require.NoError(t, err)
				unchanged := p.unchanged(t)
				if at == "setup" {
					expire()
				}
				r, err := l.stagePermit().WithStage(adapter, p.b.store, p.scope, dev, func(guard StageGuard) error {
					entered = true
					if at == "mutation" {
						require.NoError(t, guard.Check(p.b.store, p.scope, dev))
						expire()
						assert.ErrorIs(t, guard.Check(p.b.store, p.scope, dev), context.DeadlineExceeded)
					}
					return nil
				})
				assert.Equal(t, at == "mutation", entered)
				assert.Zero(t, r)
				assert.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, charge, p.b.pool.destinations.total)
				unchanged()
				return nil
			}))
		})
	}
}
