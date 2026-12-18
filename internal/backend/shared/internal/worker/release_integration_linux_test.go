//go:build integration && amd64

package worker

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIntegration_WorkerReleaseBinding(t *testing.T) {
	bare, local, dev := exclusiveDomain(t)
	dir, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer dir.Close()
	pins := sampleRelease()
	var first, second Domain
	claim := func(d Domain, run func(LaunchClaim)) {
		t.Helper()
		require.NoError(t, d.WithIdle(t.Context(), local, dev, func(i Idle) error {
			locked, stamp, err := i.ReserveLaunch(local, dev)
			require.NoError(t, err)
			require.Equal(t, bare.assigned.stamp, stamp)
			run(locked)
			return nil
		}))
	}
	claim(bare, func(empty LaunchClaim) {
		first, err = bare.BindRelease(dir, pins)
		require.NoError(t, err)
		got, err := empty.releaseFor(stoppedTree)
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, got)
	})
	check := func(locked LaunchClaim, want ReleasePins) {
		t.Helper()
		for role, expected := range map[treeSide][32]byte{stoppedTree: want.SenderSHA256, stagedTree: want.ReceiverSHA256} {
			installed, err := locked.releaseFor(role)
			require.NoError(t, err)
			require.True(t, installed.installedFor(role))
			require.Same(t, dir, installed.releaseDir)
			require.Equal(t, want.LoaderSHA256, installed.staticRelease.loaderSHA256)
			require.Equal(t, expected, installed.qualifiedImage.imageDigest)
			require.Equal(t, want.ServiceUID, installed.serviceUID)
			require.Equal(t, want.ServiceGID, installed.serviceGID)
		}
	}
	claim(first, func(frozen LaunchClaim) {
		wrong, err := frozen.releaseFor(0)
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, wrong)
		check(frozen, sampleRelease())
		pins.ServiceUID++
		pins.ServiceGID++
		pins.LoaderSHA256[1]++
		pins.SenderSHA256[1]++
		pins.ReceiverSHA256[1]++
		invalid, err := first.BindRelease(dir, pins)
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, invalid)
		second, err = bare.BindRelease(dir, pins)
		require.NoError(t, err)
		require.NotSame(t, first.assigned, second.assigned)
		check(frozen, sampleRelease())
	})
	claim(second, func(next LaunchClaim) { check(next, pins) })
}
