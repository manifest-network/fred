package worker

import (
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
