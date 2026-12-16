package worker

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/migration"
)

func TestWorkerExclusiveNeedsLiveBorrow(t *testing.T) {
	var entered int
	act := func(Exclusive) error { entered++; return nil }
	local := migration.Peer{}
	for _, i := range []Idle{{}, {idleLease: &lease{}}, {idleLease: &lease{closing: true}}} {
		require.ErrorIs(t, i.WithExclusive(local, Device{}, act), ErrDomain)
	}
	require.Zero(t, entered)
	_, err := (Exclusive{}).Check(local, Device{})
	require.ErrorIs(t, err, ErrDomain)
}

func TestWorkerBusySlotChecksBindingFirst(t *testing.T) {
	dir, err := os.Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dir.Close()) })
	local := migration.Peer{Backend: "a", StorageID: "worker"}
	dev := Device{Major: 8, Minor: 1}
	l := &lease{directory: dir, owner: &assignment{local: local, policy: Policy{Device: dev}}, ctx: t.Context()}
	l.borrower = &borrow{slot: l}
	i := Idle{idleLease: l}
	calls := 0
	act := func(Exclusive) error { calls++; return nil }
	check := func(p migration.Peer, device Device, expected error) {
		t.Helper()
		stamp, err := i.Check(p, device)
		require.Empty(t, stamp)
		require.ErrorIs(t, err, expected)
		require.ErrorIs(t, i.WithExclusive(p, device, act), expected)
	}
	check(local, dev, ErrOccupied)
	check(migration.Peer{}, dev, ErrDomain)
	check(local, Device{}, ErrDomain)
	l.closing = true
	check(local, dev, ErrDomain)
	require.Zero(t, calls)
}
