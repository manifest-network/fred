//go:build integration

package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

func TestIntegration_WorkerBirthMembership(t *testing.T) {
	f := testutil.ConfigureWorkerGroup(t)
	local := migration.Peer{Backend: "test", StorageID: uuid.NewString()}
	p := testPolicy()
	p.Group, p.Device = f.Name, Device{Major: f.Major, Minor: f.Minor}
	d, err := Open(local, p)
	require.NoError(t, err)
	group, err := openGroup(p.Group)
	require.NoError(t, err)
	defer group.Close()
	var stale birthSlot
	var prior Exclusive
	forbidden := func(birthSlot) error { t.Fatal("reentered launch"); return nil }
	require.NoError(t, d.WithIdle(t.Context(), local, p.Device, func(i Idle) error {
		stamp, err := i.Check(local, p.Device)
		require.NoError(t, err)
		childPath := filepath.Join(p.Group, "nested")
		nested := filepath.Join(groupRoot, childPath)
		require.NoError(t, os.Mkdir(nested, 0755))
		t.Cleanup(func() { _ = os.Remove(nested) })
		// An empty subtree permits an idle drain check. Launch still
		// requires a leaf, even before any child has joined the group.
		got, err := i.Check(local, p.Device)
		require.NoError(t, err)
		require.Equal(t, stamp, got)
		require.NoError(t, i.WithExclusive(local, p.Device, func(x Exclusive) error {
			prior = x
			require.ErrorIs(t, x.withBirth(local, p.Device, forbidden), ErrDomain)
			subgroup, err := openGroup(childPath)
			require.NoError(t, err)
			cmd, _ := liveProcessFixture(t, subgroup)
			require.NoError(t, subgroup.Close())
			require.ErrorIs(t, x.withBirth(local, p.Device, forbidden), ErrDomain)
			require.NoError(t, cmd.Process.Kill())
			require.Error(t, cmd.Wait())
			require.NoError(t, os.Remove(nested))
			require.ErrorIs(t, x.withBirth(local, Device{}, forbidden), ErrDomain)
			require.ErrorIs(t, x.withBirth(migration.Peer{}, p.Device, forbidden), ErrDomain)
			require.ErrorIs(t, x.withBirth(local, p.Device, nil), ErrDomain)
			require.NoError(t, x.withBirth(local, p.Device, func(s birthSlot) error {
				stale = s
				ref, err := s.vacantBirth()
				require.NoError(t, err)
				require.Equal(t, stamp, ref)
				_, err = x.Check(local, p.Device)
				require.ErrorIs(t, err, ErrOccupied)
				require.ErrorIs(t, x.withBirth(local, p.Device, forbidden), ErrOccupied)
				_, err = s.occupiedBirth(loaderProcess{})
				require.ErrorIs(t, err, ErrDomain)
				childDir := filepath.Join(groupRoot, p.Group, "other")
				require.NoError(t, os.Mkdir(childDir, 0755))
				_, err = s.vacantBirth()
				require.NoError(t, os.Remove(childDir))
				require.ErrorIs(t, err, ErrDomain)
				leader, child := liveProcessFixture(t, group)
				child.bornUnder = &birthLease{}
				_, err = s.occupiedBirth(child)
				require.ErrorIs(t, err, ErrDomain)
				child.bornUnder = s.retainedBirth
				_, err = s.vacantBirth()
				require.ErrorIs(t, err, ErrOccupied)
				ref, err = s.occupiedBirth(child)
				require.NoError(t, err)
				require.Equal(t, stamp, ref)
				outsider, wrong := liveProcessFixture(t, nil)
				wrong.bornUnder = s.retainedBirth
				_, err = s.occupiedBirth(wrong)
				require.ErrorIs(t, err, ErrDomain)
				swapped := child
				swapped.loaderPIDFD = wrong.loaderPIDFD
				_, err = s.occupiedBirth(swapped)
				require.ErrorIs(t, err, ErrDomain)
				require.NoError(t, outsider.Process.Kill())
				require.Error(t, outsider.Wait())
				require.NoError(t, os.Mkdir(childDir, 0755))
				_, err = s.occupiedBirth(child)
				require.NoError(t, os.Remove(childDir))
				require.ErrorIs(t, err, ErrDomain)
				f.ChangePIDs("13")
				_, err = s.occupiedBirth(child)
				f.Restore()
				require.ErrorIs(t, err, ErrDomain)
				competitor, _ := liveProcessFixture(t, group)
				_, err = s.occupiedBirth(child)
				require.ErrorIs(t, err, ErrDomain)
				require.NoError(t, competitor.Process.Kill())
				require.Error(t, competitor.Wait())
				_, err = s.occupiedBirth(child)
				require.NoError(t, err)
				require.NoError(t, leader.Process.Kill())
				require.Eventually(t, func() bool { return !child.liveLoader() }, time.Second, time.Millisecond)
				_, err = s.occupiedBirth(child)
				require.ErrorIs(t, err, ErrDomain)
				// Even the exit observation cannot take Wait from its owner.
				require.Error(t, leader.Wait())
				require.NotNil(t, leader.ProcessState)
				require.Equal(t, leader.Process.Pid, leader.ProcessState.Pid())
				return nil
			}))
			_, err = stale.vacantBirth()
			require.ErrorIs(t, err, ErrDomain)
			require.ErrorIs(t, x.withBirth(local, p.Device, forbidden), ErrOccupied)
			return nil
		}))
		require.Eventually(t, func() bool { _, err := i.Check(local, p.Device); return err == nil }, time.Second, time.Millisecond)
		return i.WithExclusive(local, p.Device, func(x Exclusive) error {
			require.ErrorIs(t, prior.withBirth(local, p.Device, forbidden), ErrDomain)
			_, err := stale.vacantBirth()
			require.ErrorIs(t, err, ErrDomain)
			return x.withBirth(local, p.Device, func(s birthSlot) error {
				_, err := s.vacantBirth()
				return err
			})
		})
	}))
}

func TestIntegration_WorkerBirthRetainsBorrow(t *testing.T) {
	d, local, dev := exclusiveDomain(t)
	entered := make(chan birthSlot, 1)
	release := make(chan struct{})
	done, outer := make(chan error, 1), make(chan error, 1)
	ctx := t.Context()
	go func() {
		outer <- d.WithIdle(ctx, local, dev, func(i Idle) error {
			return i.WithExclusive(local, dev, func(x Exclusive) error {
				ready := make(chan struct{})
				go func() {
					done <- x.withBirth(local, dev, func(s birthSlot) error {
						entered <- s
						close(ready)
						select {
						case <-release:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					})
				}()
				select {
				case <-ready:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		})
	}()
	var s birthSlot
	select {
	case s = <-entered:
	case err := <-outer:
		t.Fatalf("early return %v", err)
	case err := <-done:
		t.Fatalf("missing slot %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("entry blocked")
	}
	require.Eventually(t, func() bool { _, err := s.vacantBirth(); return errors.Is(err, ErrDomain) }, time.Second, time.Millisecond)
	select {
	case err := <-outer:
		t.Fatalf("released during the callback %v", err)
	default:
	}
	require.ErrorIs(t, d.WithIdle(ctx, local, dev, func(Idle) error { t.Fatal("admitted a second borrower"); return nil }), ErrOccupied)
	// A live sole child still cannot revive a retiring borrow.
	group, err := openGroup(d.assigned.policy.Group)
	require.NoError(t, err)
	cmd, child := liveProcessFixture(t, group)
	require.NoError(t, group.Close())
	child.bornUnder = s.retainedBirth
	require.True(t, child.liveLoader())
	stamp, err := s.occupiedBirth(child)
	require.ErrorIs(t, err, ErrDomain)
	require.Empty(t, stamp)
	require.NoError(t, cmd.Process.Kill())
	require.Error(t, cmd.Wait())
	close(release)
	require.NoError(t, <-done)
	require.NoError(t, <-outer)
	require.NoError(t, d.WithIdle(ctx, local, dev, func(Idle) error { return nil }))
}

// Cancel at the final observation. The initial and final context checks
// in boundLocked must already have returned successfully so that we
// exercise the checks after reading occupancy and the live pidfd.
type cancelAtBirthObservation struct {
	context.Context
	stop         context.CancelFunc
	remaining    atomic.Int32
	observations atomic.Int32
}

func (c *cancelAtBirthObservation) Err() error {
	c.observations.Add(1)
	if c.remaining.Load() > 0 && c.remaining.Add(-1) == 0 {
		c.stop()
	}
	return c.Context.Err()
}

func TestIntegration_WorkerBirthCancellation(t *testing.T) {
	for _, phase := range []string{"vacant", "occupied"} {
		t.Run(phase, func(t *testing.T) {
			d, local, dev := exclusiveDomain(t)
			work, stop := context.WithCancel(t.Context())
			defer stop()
			guard := &cancelAtBirthObservation{Context: work, stop: stop}
			err := d.WithIdle(guard, local, dev, func(i Idle) error {
				return i.WithExclusive(local, dev, func(x Exclusive) error {
					return x.withBirth(local, dev, func(s birthSlot) error {
						check := s.vacantBirth
						if phase == "occupied" {
							cmd, child := liveProcessFixture(t, i.idleLease.directory)
							defer func() {
								require.NoError(t, cmd.Process.Kill())
								require.Error(t, cmd.Wait())
							}()
							child.bornUnder = s.retainedBirth
							check = func() (string, error) { return s.occupiedBirth(child) }
						}
						before := guard.observations.Load()
						stamp, err := check()
						require.NoError(t, err)
						require.NotEmpty(t, stamp)
						// Calibrate against the successful path. A new observation
						// inside boundLocked must not silently move this fault.
						count := guard.observations.Load() - before
						require.Equal(t, int32(3), count)
						guard.remaining.Store(count)
						stamp, err = check()
						require.Empty(t, stamp)
						require.Equal(t, context.Canceled, err)
						require.Equal(t, context.Canceled, work.Err())
						return nil
					})
				})
			})
			require.NoError(t, err)
		})
	}
}
