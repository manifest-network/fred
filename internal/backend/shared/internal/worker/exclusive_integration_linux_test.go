//go:build integration

package worker

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

func exclusiveDomain(t *testing.T) (Domain, migration.Peer, Device) {
	t.Helper()
	f := testutil.ConfigureWorkerGroup(t)
	local := migration.Peer{Backend: "test", StorageID: uuid.NewString()}
	p := testPolicy()
	p.Group, p.Device = f.Name, Device{Major: f.Major, Minor: f.Minor}
	d, err := Open(local, p)
	require.NoError(t, err)
	return d, local, p.Device
}

func TestIntegration_WorkerExclusiveBorrow(t *testing.T) {
	d, local, dev := exclusiveDomain(t)
	var old Exclusive
	var idleCopy Idle
	var calls int
	bypass := func(Exclusive) error { calls++; return nil }
	require.NoError(t, d.WithIdle(t.Context(), local, dev, func(idle Idle) error {
		idleCopy = idle
		ref, err := idle.Check(local, dev)
		require.NoError(t, err)
		require.ErrorIs(t, idle.WithExclusive(local, Device{}, bypass), ErrDomain)
		require.ErrorIs(t, idle.WithExclusive(migration.Peer{}, dev, bypass), ErrDomain)
		require.ErrorIs(t, idle.WithExclusive(local, dev, nil), ErrDomain)
		denied := errors.New("operation refused")
		require.ErrorIs(t, idle.WithExclusive(local, dev, func(x Exclusive) error {
			old = x
			stamp, err := x.Check(local, dev)
			require.NoError(t, err)
			require.Equal(t, ref, stamp)
			_, err = idleCopy.Check(local, dev)
			require.ErrorIs(t, err, ErrOccupied)
			require.ErrorIs(t, idleCopy.WithExclusive(local, dev, bypass), ErrOccupied)
			_, err = x.Check(local, Device{})
			require.ErrorIs(t, err, ErrDomain)
			return denied
		}), denied)
		require.Panics(t, func() {
			_ = idle.WithExclusive(local, dev, func(x Exclusive) error {
				_, err := old.Check(local, dev)
				require.ErrorIs(t, err, ErrDomain)
				old = x
				panic("guard release")
			})
		})
		stamp, err := idle.Check(local, dev)
		require.NoError(t, err)
		require.Equal(t, ref, stamp)
		_, err = old.Check(local, dev)
		require.ErrorIs(t, err, ErrDomain)
		return nil
	}))
	require.ErrorIs(t, idleCopy.WithExclusive(local, dev, bypass), ErrDomain)
	require.Zero(t, calls)
}

func TestIntegration_WorkerCallbackWaitsForBorrow(t *testing.T) {
	d, local, dev := exclusiveDomain(t)
	inside := make(chan Exclusive, 1)
	release := make(chan struct{})
	outer, inner := make(chan error, 1), make(chan error, 1)
	go func() {
		outer <- d.WithIdle(t.Context(), local, dev, func(i Idle) error {
			ready := make(chan struct{})
			go func() {
				inner <- i.WithExclusive(local, dev, func(x Exclusive) error {
					inside <- x
					close(ready)
					select {
					case <-release:
						return nil
					case <-t.Context().Done():
						return t.Context().Err()
					}
				})
			}()
			select {
			case <-ready:
				return nil
			case <-t.Context().Done():
				return t.Context().Err()
			}
		})
	}()
	var current Exclusive
	select {
	case current = <-inside:
	case err := <-outer:
		t.Fatalf("guard returned before borrower entered %v", err)
	case err := <-inner:
		t.Fatalf("borrow failed %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("borrow did not start")
	}
	// Callback exit must revoke new checks immediately. The borrower
	// stands in for a syscall awaiting kernel completion.
	require.Eventually(t, func() bool {
		_, err := current.Check(local, dev)
		return errors.Is(err, ErrDomain)
	}, time.Second, time.Millisecond)
	select {
	case err := <-outer:
		t.Fatalf("callback released before kernel completion %v", err)
	default:
	}
	action := func(Idle) error { return nil }
	require.ErrorIs(t, d.WithIdle(t.Context(), local, dev, action), ErrOccupied)
	close(release)
	require.NoError(t, <-inner)
	require.NoError(t, <-outer)
	require.NoError(t, d.WithIdle(t.Context(), local, dev, action))
}
