//go:build integration

package shared

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
)

// Read the authoritative owner again after losing a claim reply or
// reopening the store. Do not reconstruct the old process's permissions.
func (f *receivedFixture) pendingRead(t *testing.T) pendingReader {
	t.Helper()
	s := f.b.store
	v := f.receipt
	r, err := s.recordedOwner(t.Context(), v.issuer, v.bookingKey, v.bookingFence)
	require.NoError(t, err)
	p, err := r.readerAt(s)
	require.NoError(t, err)
	return p
}

func TestIntegration_WorkerRecordedReader(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	f.submit(t)
	s := f.b.store
	ctx := t.Context()
	observed, err := s.RecordedRetainedImport(ctx, f.receipt, 1)
	require.NoError(t, err)
	local := f.scope.Source.Intent.Destination
	original, other := liveWorker(t, local), liveWorker(t, local)
	charge, budget := f.b.pool.destinations.total, f.b.pool.destinations.budget
	var active pendingReader
	var copied workerGuard
	require.NoError(t, original(func(g workerGuard) error {
		copied = g
		hold := f.b.pool.HoldUnaccountedFootprint()
		f.expectRefusal(t, func() error {
			p, err := g.claimRecordedReader(ctx, observed)
			require.ErrorIs(t, err, ErrResourceAccountingIncomplete)
			require.Zero(t, p)
			return err
		})
		hold.Release()
		active, err = g.claimRecordedReader(ctx, observed)
		require.NoError(t, err)
		require.Equal(t, f.scope, active.pendingScope)
		require.Equal(t, uint64(1), active.pendingRevision)
		require.Equal(t, f.pendingRead(t), active)
		require.NotEqual(t, observed.recordedChecksum, active.pendingChecksum)
		f.expectRefusal(t, func() error {
			_, err := g.claimRecordedReader(ctx, observed)
			require.ErrorIs(t, err, ErrTransferBusy)
			return err
		})
		// A borrowed worker cannot establish vacancy, even when no
		// process has started yet.
		return g.idleGroup.WithExclusive(local, g.volumeDevice, func(worker.Exclusive) error {
			require.ErrorIs(t, g.retireRecordedReader(ctx, active), ErrTransferBusy)
			return nil
		})
	}))
	_, err = s.CheckRecordedImport(ctx, observed)
	require.ErrorIs(t, err, ErrTransferBusy)
	f.denyRefund(t)
	f.expectRefusal(t, func() error { return copied.retireRecordedReader(ctx, active) })
	f.expectRefusal(t, func() error {
		return other(func(g workerGuard) error { return g.retireRecordedReader(ctx, active) })
	})
	require.NoError(t, original(func(g workerGuard) error {
		for _, change := range []func(*pendingReader){
			func(p *pendingReader) { p.pendingRevision += 2 },
			func(p *pendingReader) { p.pendingHold.DeviceMinor++ },
			func(p *pendingReader) { p.pendingHold.GroupSHA256 = strings.Repeat("c", 64) },
			func(p *pendingReader) { p.pendingChecksum = observed.recordedChecksum },
			func(p *pendingReader) { p.pendingScope.Volume++ },
		} {
			bad := active
			change(&bad)
			f.expectRefusal(t, func() error { return g.retireRecordedReader(ctx, bad) })
		}
		hold := f.b.pool.HoldUnaccountedFootprint()
		require.ErrorIs(t, g.retireRecordedReader(ctx, active), ErrResourceAccountingIncomplete)
		hold.Release()
		return g.retireRecordedReader(ctx, active)
	}))
	_, err = s.CheckRecordedImport(ctx, observed)
	require.ErrorIs(t, err, ErrTransferConflict)
	fresh, err := s.RecordedRetainedImport(ctx, f.receipt, 1)
	require.NoError(t, err)
	require.Equal(t, observed.recordedMember, fresh.recordedMember)
	require.NotEqual(t, observed.recordedChecksum, fresh.recordedChecksum)
	var second pendingReader
	require.NoError(t, original(func(g workerGuard) error {
		p, err := g.claimRecordedReader(ctx, observed)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, p)
		second, err = g.claimRecordedReader(ctx, fresh)
		require.NoError(t, err)
		require.Equal(t, uint64(3), second.pendingRevision)
		require.Equal(t, active.pendingHold, second.pendingHold)
		require.NotEqual(t, active.pendingChecksum, second.pendingChecksum)
		f.expectRefusal(t, func() error { return g.retireRecordedReader(ctx, active) })
		return nil
	}))
	f.reopen(t)
	current := f.pendingRead(t)
	require.Equal(t, second.pendingChecksum, current.pendingChecksum)
	require.NotSame(t, s, current.pendingStore)
	require.NoError(t, original(func(g workerGuard) error {
		require.Error(t, g.retireRecordedReader(ctx, second))
		return g.retireRecordedReader(ctx, current)
	}))
	f.reopen(t)
	rechecked, err := f.b.store.RecordedRetainedImport(ctx, f.receipt, 1)
	require.NoError(t, err)
	require.Equal(t, observed.recordedMember, rechecked.recordedMember)
	require.Equal(t, charge, f.b.pool.destinations.total)
	require.Equal(t, budget, f.b.pool.destinations.budget)
	f.denyRefund(t)
}

func TestIntegration_WorkerReaderLostReply(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	f.submit(t)
	first := f.scope
	f.scope.Epoch++
	require.NoError(t, f.b.store.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
	run := liveWorker(t, first.Source.Intent.Destination)
	ctx := t.Context()
	for _, remaining := range []int{2, 3} {
		s := f.b.store
		observed, err := s.RecordedRetainedImport(ctx, f.receipt, 1)
		require.NoError(t, err)
		require.Equal(t, first, observed.recordedScope)
		deadline := func() context.Context {
			parent, cancel := context.WithCancel(ctx)
			t.Cleanup(cancel)
			return &receiptDeadline{Context: parent, cancel: cancel, remaining: remaining}
		}
		require.NoError(t, run(func(g workerGuard) error {
			p, err := g.claimRecordedReader(deadline(), observed)
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, p)
			return nil
		}))
		f.reopen(t)
		if remaining == 2 {
			// Cancellation before publication must roll both rows back.
			now, err := f.b.store.RecordedRetainedImport(ctx, f.receipt, 1)
			require.NoError(t, err)
			require.Equal(t, observed.recordedChecksum, now.recordedChecksum)
			continue
		}
		active := f.pendingRead(t)
		require.Equal(t, first, active.pendingScope)
		require.NoError(t, run(func(g workerGuard) error {
			require.ErrorIs(t, g.retireRecordedReader(deadline(), active), context.Canceled)
			return nil
		}))
		f.reopen(t)
		after, err := f.b.store.RecordedRetainedImport(ctx, f.receipt, 1)
		require.NoError(t, err)
		require.Equal(t, first, after.recordedScope)
		require.NotEqual(t, observed.recordedChecksum, after.recordedChecksum)
	}
}

func TestIntegration_WorkerBoundReader(t *testing.T) {
	f, _, bound := newDirtyBoundFixture(t)
	s := f.b.store
	require.NoError(t, s.recordPrivateImport(f.inspected(t)))
	v, err := s.RecordedBoundImport(t.Context(), bound, 1)
	require.NoError(t, err)
	run := liveWorker(t, f.scope.Source.Intent.Destination)
	require.NoError(t, run(func(g workerGuard) error {
		active, err := g.claimRecordedReader(t.Context(), v)
		require.NoError(t, err)
		f.expectRefusal(t, func() error { return s.recordPrivateImport(f.inspected(t)) })
		_, err = s.RecordedBoundImport(t.Context(), bound, 1)
		require.ErrorIs(t, err, ErrTransferBusy)
		return g.retireRecordedReader(t.Context(), active)
	}))
	current, err := s.RecordedBoundImport(t.Context(), bound, 1)
	require.NoError(t, err)
	require.Equal(t, v.recordedScope, current.recordedScope)
	require.NotEqual(t, v.recordedChecksum, current.recordedChecksum)
}

// A store restart discards both live reservations. Reacquire the typed
// owner and re-open the administrative group independently. No live
// comparison or allocation is recovered by clearing the reader hold.
func TestIntegration_WorkerReconcileReader(t *testing.T) {
	for _, bound := range []bool{false, true} {
		name := "retained"
		if bound {
			name = "bound"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			var f *receivedFixture
			var v RecordedImport
			var err error
			var restart func()
			var stale, current func(context.Context, worker.Domain) error
			var lookup func() (RecordedImport, error)
			if bound {
				fixture, req, old := newDirtyBoundFixture(t)
				f = fixture
				require.NoError(t, f.b.store.recordPrivateImport(f.inspected(t)))
				v, err = f.b.store.RecordedBoundImport(ctx, old, 1)
				restart = func() {
					b := f.b
					b.reopen(t, testDestinationConfig())
					order, _ := b.liveCommands(t, req)
					held, e := b.store.ReserveRunningDestination(order)
					require.NoError(t, e)
					fresh, e := b.store.BindRunningDestination(held, b.bind(t, old.boundCohort))
					require.NoError(t, e)
					stale = func(c context.Context, d worker.Domain) error { return b.store.ReconcileBoundReader(c, old, d) }
					current = func(c context.Context, d worker.Domain) error { return b.store.ReconcileBoundReader(c, fresh, d) }
					lookup = func() (RecordedImport, error) { return b.store.RecordedBoundImport(ctx, fresh, 1) }
					wrong := fresh
					wrong.boundCohort.RetentionFence++
					f.expectRefusal(t, func() error {
						e := b.store.ReconcileBoundReader(ctx, wrong, worker.Domain{})
						require.ErrorIs(t, e, ErrTransferConflict)
						return e
					})
				}
			} else {
				f = newReceivedFixture(t)
				f.dirty(t)
				f.submit(t)
				old := f.receipt
				v, err = f.b.store.RecordedRetainedImport(ctx, old, 1)
				restart = func() {
					f.reopen(t)
					s := f.b.store
					stale = func(c context.Context, d worker.Domain) error { return s.ReconcileRetainedReader(c, old, d) }
					current = func(c context.Context, d worker.Domain) error { return s.ReconcileRetainedReader(c, f.receipt, d) }
					lookup = func() (RecordedImport, error) { return s.RecordedRetainedImport(ctx, f.receipt, 1) }
				}
			}
			require.NoError(t, err)
			charge, budget := f.b.pool.destinations.total, f.b.pool.destinations.budget.bytes
			local := v.recordedScope.Source.Intent.Destination
			policy := liveWorkerPolicy(t)
			open := func(p worker.Policy) worker.Domain {
				t.Helper()
				d, err := worker.Open(local, p)
				require.NoError(t, err)
				return d
			}
			require.NoError(t, withinWorkerDomain(ctx, open(policy), local, policy.Device, func(g workerGuard) error {
				_, err := g.claimRecordedReader(ctx, v)
				return err
			}))
			restart()
			group := open(policy)
			f.expectRefusal(t, func() error { return stale(ctx, group) })
			f.expectRefusal(t, func() error { return current(ctx, open(liveWorkerPolicy(t))) })
			f.expectRefusal(t, func() error {
				off, cancel := context.WithCancel(ctx)
				cancel()
				e := current(off, group)
				require.ErrorIs(t, e, context.Canceled)
				return e
			})
			require.NoError(t, withinWorkerDomain(ctx, group, local, policy.Device, func(workerGuard) error {
				f.expectRefusal(t, func() error {
					e := current(ctx, open(policy))
					require.ErrorIs(t, e, worker.ErrOccupied)
					return e
				})
				return nil
			}))
			_, err = lookup()
			require.ErrorIs(t, err, ErrTransferBusy)
			require.NoError(t, current(ctx, group))
			f.expectRefusal(t, func() error { return current(ctx, group) })
			fresh, err := lookup()
			require.NoError(t, err)
			require.Equal(t, v.recordedMember, fresh.recordedMember)
			require.Equal(t, v.recordedScope, fresh.recordedScope)
			require.NotEqual(t, v.recordedChecksum, fresh.recordedChecksum)
			require.Equal(t, charge, f.b.pool.destinations.total)
			require.Equal(t, budget, f.b.pool.destinations.budget.bytes)
		})
	}
}

// Cancel the domain independently while the operation context is
// checked. The kernel check has already returned when the second
// operation check fires. A lost acknowledgment leaves the actual
// committed revision authoritative after reopening the journal.
func TestIntegration_WorkerReaderContexts(t *testing.T) {
	for _, retire := range []bool{false, true} {
		type edge struct {
			name      string
			at        int
			domain    bool
			committed bool
		}
		cases := []edge{
			{"domain-entry", 1, true, false},
			{"domain-refused-write", 2, true, false},
			{"caller-refused-write", 2, false, false},
			{"domain-before-write", 2, true, false},
			{"caller-before-write", 2, false, false},
			{"domain-after-write", 3, true, true},
			{"caller-after-write", 3, false, true},
		}
		name := "claim"
		if retire {
			name = "retire"
		} else {
			// First reject a dead worker before readback. recordedOwner
			// then checks the operation on both sides of the view.
			cases = append(cases, edge{"domain-after-read", 5, true, true},
				edge{"domain-after-compare", 6, true, true}, edge{"caller-after-compare", 6, false, true})
		}
		for _, c := range cases {
			t.Run(name+"/"+c.name, func(t *testing.T) {
				f := newReceivedFixture(t)
				f.dirty(t)
				f.submit(t)
				ctx := t.Context()
				s := f.b.store
				v, err := s.RecordedRetainedImport(ctx, f.receipt, 1)
				require.NoError(t, err)
				local := v.recordedScope.Source.Intent.Destination
				domain, cancelDomain := context.WithCancel(ctx)
				defer cancelDomain()
				run := liveWorkerContext(t, domain, local)
				var active pendingReader
				if retire {
					require.NoError(t, run(func(g workerGuard) error {
						var claimErr error
						active, claimErr = g.claimRecordedReader(ctx, v)
						return claimErr
					}))
				}
				charge, budget := f.b.pool.destinations.total, f.b.pool.destinations.budget
				op, cancelOp := context.WithCancel(ctx)
				defer cancelOp()
				trip := &receiptDeadline{Context: op, cancel: cancelOp, remaining: c.at}
				if c.domain {
					trip.cancel = cancelDomain
				}
				require.NoError(t, run(func(g workerGuard) error {
					// Hold accounting through the change. Observe cancellation
					// either before the attempted write or on its failed return.
					if c.name == "domain-entry" || strings.HasSuffix(c.name, "-refused-write") {
						defer f.b.pool.HoldUnaccountedFootprint().Release()
					}
					if retire {
						require.ErrorIs(t, g.retireRecordedReader(trip, active), context.Canceled)
					} else {
						got, err := g.claimRecordedReader(trip, v)
						require.ErrorIs(t, err, context.Canceled)
						require.Zero(t, got)
					}
					return nil
				}))
				if c.name == "domain-after-write" {
					require.Zero(t, trip.remaining, "a canceled worker continued into readback")
				}
				if c.domain {
					require.ErrorIs(t, domain.Err(), context.Canceled)
					require.NoError(t, op.Err())
				} else {
					require.NoError(t, domain.Err())
					require.ErrorIs(t, op.Err(), context.Canceled)
				}
				f.reopen(t)
				require.Equal(t, charge, f.b.pool.destinations.total)
				require.Equal(t, budget, f.b.pool.destinations.budget)
				if retire != c.committed {
					p := f.pendingRead(t)
					require.Equal(t, v.recordedScope, p.pendingScope)
					require.Equal(t, uint64(1), p.pendingRevision)
					if retire {
						require.Equal(t, active.pendingChecksum, p.pendingChecksum)
					}
					return
				}
				now, err := f.b.store.RecordedRetainedImport(ctx, f.receipt, 1)
				require.NoError(t, err)
				require.Equal(t, v.recordedMember, now.recordedMember)
				require.Equal(t, v.recordedScope, now.recordedScope)
				if retire {
					require.NotEqual(t, v.recordedChecksum, now.recordedChecksum)
				} else {
					require.Equal(t, v.recordedChecksum, now.recordedChecksum)
				}
			})
		}
	}
}

// Cancel independently on the return from ReserveRecheck and from an
// unsuccessful match check. A failed worker observation must not mask
// cancellation. A committed hold is still authoritative on restart.
func TestIntegration_WorkerReaderReturn(t *testing.T) {
	for _, edge := range []string{"reserve", "failed-reserve", "match", "refused-read"} {
		for _, parent := range []string{"caller", "domain"} {
			t.Run(edge+"/"+parent, func(t *testing.T) {
				f := newReceivedFixture(t)
				f.dirty(t)
				f.submit(t)
				ctx := t.Context()
				v, err := f.b.store.RecordedRetainedImport(ctx, f.receipt, 1)
				require.NoError(t, err)
				charge, budget := f.b.pool.destinations.total, f.b.pool.destinations.budget
				domain, stop := context.WithCancel(ctx)
				defer stop()
				op, cancel := context.WithCancel(ctx)
				defer cancel()
				trip := &receiptDeadline{Context: op, cancel: cancel}
				if parent == "domain" {
					trip.cancel = stop
				}
				run := liveWorkerContext(t, domain, v.recordedScope.Source.Intent.Destination)
				require.NoError(t, run(func(g workerGuard) error {
					inspect := func(context.Context) error {
						t.Fatal("a reservation alone cannot read storage")
						return nil
					}
					if edge == "reserve" {
						// Entry, six claim checks and the return from the
						// one-use worker reservation.
						trip.remaining = 8
						got, err := g.startRecordedCheck(trip, v, inspect)
						require.ErrorIs(t, err, context.Canceled)
						require.Zero(t, got)
						return nil
					}
					live, err := g.startRecordedCheck(op, v, inspect)
					require.NoError(t, err)
					switch edge {
					case "failed-reserve":
						// Use a real lease with the wrong device. Both parents
						// remain live until the check of the failed kernel reply.
						claim, stamp, failed := g.idleGroup.ReserveRecheck(live.localRecord, worker.Device{})
						require.ErrorIs(t, failed, worker.ErrDomain)
						require.Empty(t, stamp)
						require.Zero(t, claim)
						hold := live.committedReader.pendingHold
						require.ErrorIs(t, g.checkReaderStamp(op, hold, stamp, failed), ErrTransferBusy)
						trip.remaining = 1
						require.ErrorIs(t, g.checkReaderStamp(trip, hold, stamp, failed), context.Canceled)
						return nil
					case "refused-read":
						defer f.b.pool.HoldUnaccountedFootprint().Release()
						require.ErrorIs(t, live.currentReader(op), ErrResourceAccountingIncomplete)
						// Entry, both sides of the owner lookup, then the outer
						// guard after the refused read. Keep both checks live.
						trip.remaining = 4
						require.ErrorIs(t, live.currentReader(trip), context.Canceled)
						return nil
					}
					require.ErrorIs(t, live.verifyLocalMatch(op, worker.LocalMatch{}), ErrTransferBusy)
					trip.remaining = 2
					require.ErrorIs(t, live.verifyLocalMatch(trip, worker.LocalMatch{}), context.Canceled)
					return nil
				}))
				require.Zero(t, trip.remaining)
				if parent == "domain" {
					require.ErrorIs(t, domain.Err(), context.Canceled)
					require.NoError(t, op.Err())
				} else {
					require.ErrorIs(t, op.Err(), context.Canceled)
					require.NoError(t, domain.Err())
				}
				f.reopen(t)
				pending := f.pendingRead(t)
				require.Equal(t, v.recordedScope, pending.pendingScope)
				require.Equal(t, uint64(1), pending.pendingRevision)
				require.Equal(t, charge, f.b.pool.destinations.total)
				require.Equal(t, budget, f.b.pool.destinations.budget)
			})
		}
	}
}
