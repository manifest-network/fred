package worker

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestOnlyBoundedReleaseInputs(t *testing.T) {
	for _, size := range []int64{-1, 0, 1, maxRuntimeBytes, maxRuntimeBytes + 1} {
		st := unix.Stat_t{Mode: unix.S_IFREG | 0555, Nlink: 1, Size: size}
		require.Equal(t, size > 0 && size <= maxRuntimeBytes, loaderEntry(st))
	}
	dir, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer dir.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var release loaderRelease
	pin, err := release.pinLoader(t.Context(), dir)
	require.ErrorIs(t, err, errIsolation)
	require.Zero(t, pin)
	release.loaderSHA256[0] = 1
	for _, bad := range []context.Context{nil, ctx, t.Context()} {
		pin, err = release.pinLoader(bad, dir)
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, pin)
		pin.closeLoader()
	}
	pin, err = release.pinLoader(t.Context(), nil)
	require.ErrorIs(t, err, errIsolation)
	require.Zero(t, pin)
}
