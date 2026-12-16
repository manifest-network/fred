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
			refuse(spent, impostor)
		})
		// No Start occurred. Even this outcome binds all copies.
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
			cancel()
			refuse(fresh, a)
		})
		return nil
	}))
}
