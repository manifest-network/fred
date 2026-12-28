//go:build integration

package worker

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

func TestIntegration_WorkerLaunchClaim(t *testing.T) {
	f := testutil.ConfigureWorkerGroup(t)
	local := migration.Peer{Backend: "test", StorageID: uuid.NewString()}
	p := testPolicy()
	p.Group, p.Device = f.Name, Device{Major: f.Major, Minor: f.Minor}
	d, err := Open(local, p)
	require.NoError(t, err)
	dev := unix.Mkdev(p.Device.Major, p.Device.Minor)
	refuse := func(v LaunchClaim, a LaunchAttempt) {
		t.Helper()
		got, err := v.CheckAttempt(a, local, p.Device)
		require.ErrorIs(t, err, ErrDomain)
		require.Empty(t, got)
		called := false
		err = v.checkCustodyAttempt(a, func() error {
			called = true
			return nil
		})
		require.ErrorIs(t, err, ErrDomain)
		require.False(t, called, "a stale or foreign attempt reached the owner")
	}
	try := func(i Idle, check func(birthSlot, LaunchAttempt)) {
		t.Helper()
		require.NoError(t, i.WithExclusive(local, p.Device, func(x Exclusive) error {
			return x.withBirth(local, p.Device, func(s birthSlot) error {
				c, _, err := s.reserveCommand(local, dev)
				require.NoError(t, err)
				_, _, err = i.ReserveLaunch(local, p.Device)
				require.ErrorIs(t, err, ErrOccupied)
				check(s, LaunchAttempt{checkingCommand: c})
				require.Nil(t, c.privateCommand)
				return nil
			})
		}))
	}

	var spent, unused LaunchClaim
	var old LaunchAttempt
	var recorded string
	require.NoError(t, d.WithIdle(t.Context(), local, p.Device, func(i Idle) error {
		v, stamp, err := i.ReserveLaunch(local, p.Device)
		require.NoError(t, err)
		spent, recorded = v, stamp
		unused, _, err = i.ReserveLaunch(local, p.Device)
		require.NoError(t, err)
		try(i, func(s birthSlot, a LaunchAttempt) {
			old = a
			refuse(v, a)
			c := a.checkingCommand
			require.True(t, s.spendCreation(c))
			_, err = v.CheckAttempt(a, migration.Peer{}, p.Device)
			require.ErrorIs(t, err, ErrDomain)
			_, err = v.CheckAttempt(a, local, Device{})
			require.ErrorIs(t, err, ErrDomain)
			impostor := LaunchAttempt{checkingCommand: &loaderCommand{commandBirth: c.commandBirth,
				commandStamp: stamp, creationSpent: true}}
			refuse(v, impostor)
			require.Nil(t, v.claimBinding.boundCommand)
			for _, copyOfClaim := range []LaunchClaim{v, spent} {
				got, err := copyOfClaim.CheckAttempt(a, local, p.Device)
				require.NoError(t, err)
				require.Equal(t, stamp, got)
			}
			refuse(unused, a)
			require.Nil(t, unused.claimBinding.boundCommand)
			refuse(spent, impostor)
		})
		// No Start occurred. Even this outcome binds all copies.
		require.NoError(t, i.WithExclusive(local, p.Device, func(x Exclusive) error {
			got, err := v.CheckBorrow(x, local, p.Device)
			require.ErrorIs(t, err, ErrDomain)
			require.Empty(t, got)
			_, err = unused.CheckBorrow(x, local, p.Device)
			return err
		}))
		refuse(v, old)
		try(i, func(s birthSlot, a LaunchAttempt) {
			require.True(t, s.spendCreation(a.checkingCommand))
			refuse(spent, a)
			refuse(v, old)
		})
		return nil
	}))
	// Reopen the very same directory. An unused claim from the
	// previous lock must fail despite an identical journal stamp.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, d.WithIdle(ctx, local, p.Device, func(i Idle) error {
		fresh, stamp, err := i.ReserveLaunch(local, p.Device)
		require.NoError(t, err)
		require.Equal(t, recorded, stamp)
		var previous Exclusive
		require.NoError(t, i.WithExclusive(local, p.Device, func(x Exclusive) error {
			previous = x
			got, err := fresh.CheckBorrow(x, local, p.Device)
			require.NoError(t, err)
			require.Equal(t, stamp, got)
			for _, stale := range []LaunchClaim{{}, unused, spent} {
				got, err := stale.CheckBorrow(x, local, p.Device)
				require.ErrorIs(t, err, ErrDomain)
				require.Empty(t, got)
			}
			return x.withBirth(local, p.Device, func(birthSlot) error {
				_, err := fresh.CheckBorrow(x, local, p.Device)
				require.ErrorIs(t, err, ErrOccupied)
				return nil
			})
		}))
		require.NoError(t, i.WithExclusive(local, p.Device, func(x Exclusive) error {
			_, err := fresh.CheckBorrow(previous, local, p.Device)
			require.ErrorIs(t, err, ErrDomain)
			_, err = fresh.CheckBorrow(x, local, p.Device)
			return err
		}))
		try(i, func(s birthSlot, a LaunchAttempt) {
			require.True(t, s.spendCreation(a.checkingCommand))
			refuse(unused, a)
			refuse(spent, a)
			refuse(fresh, old)
			// The old and current borrows refer to the very same open
			// group. A mismatch must not bind the command to the claim.
			for _, stale := range []Exclusive{{}, previous} {
				got, err := fresh.CheckSendingAttempt(stale, a, local, p.Device)
				require.ErrorIs(t, err, ErrDomain)
				require.Empty(t, got)
				require.Nil(t, fresh.claimBinding.boundCommand)
			}
			current := Exclusive{activeBorrow: s.retainedBirth.birthOwner}
			got, err := fresh.CheckSendingAttempt(current, a, local, p.Device)
			require.NoError(t, err)
			require.Equal(t, stamp, got)
			got, err = fresh.CheckAttempt(a, local, p.Device)
			require.NoError(t, err)
			require.Equal(t, stamp, got)
			// Even a bound command must lose custody when its owner
			// cancels the lease while the callback is running.
			called := false
			err = fresh.checkCustodyAttempt(a, func() error {
				called = true
				cancel()
				return nil
			})
			require.True(t, called)
			require.ErrorIs(t, err, ErrDomain)
			refuse(fresh, a)
		})
		return nil
	}))
}

// Two custody checks for the same birth can arrive concurrently.
// Exactly one claim may bind the command. Copies of the winner remain
// valid and the other claim remains untouched.
func TestIntegration_WorkerCompetingClaims(t *testing.T) {
	d, local, device := exclusiveDomain(t)
	dev := unix.Mkdev(device.Major, device.Minor)
	require.NoError(t, d.WithIdle(t.Context(), local, device, func(i Idle) error {
		first, stamp, err := i.ReserveLaunch(local, device)
		require.NoError(t, err)
		second, same, err := i.ReserveLaunch(local, device)
		require.NoError(t, err)
		require.Equal(t, stamp, same)
		return i.WithExclusive(local, device, func(x Exclusive) error {
			return x.withBirth(local, device, func(slot birthSlot) error {
				cmd, _, err := slot.reserveCommand(local, dev)
				require.NoError(t, err)
				require.True(t, slot.spendCreation(cmd))
				attempt := LaunchAttempt{checkingCommand: cmd}

				type result struct {
					claim LaunchClaim
					stamp string
					err   error
				}
				start := make(chan struct{})
				done := make(chan result, 2)
				for _, claim := range []LaunchClaim{first, second} {
					go func() {
						<-start
						got, err := claim.CheckSendingAttempt(x, attempt, local, device)
						done <- result{claim, got, err}
					}()
				}
				close(start)
				winner, loser := <-done, <-done
				if winner.err != nil {
					winner, loser = loser, winner
				}
				require.NoError(t, winner.err)
				require.Equal(t, stamp, winner.stamp)
				require.ErrorIs(t, loser.err, ErrDomain)
				require.Empty(t, loser.stamp)

				got, err := loser.claim.CheckAttempt(attempt, local, device)
				require.ErrorIs(t, err, ErrDomain)
				require.Empty(t, got)
				require.Nil(t, loser.claim.claimBinding.boundCommand)
				got, err = winner.claim.CheckAttempt(attempt, local, device)
				require.NoError(t, err)
				require.Equal(t, stamp, got)
				require.Same(t, cmd, winner.claim.claimBinding.boundCommand)
				require.Same(t, winner.claim.claimBinding, cmd.boundClaim)
				require.Nil(t, cmd.privateCommand)
				return nil
			})
		})
	}))
}
