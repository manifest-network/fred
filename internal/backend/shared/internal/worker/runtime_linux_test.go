package worker

import (
	"crypto/sha256"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestRuntimeClosedLayout(t *testing.T) {
	for name, want := range map[string]string{
		"rsync": "rsync", "bridge": "bridge",
		"ld-linux-x86-64.so.2": "lib64/ld-linux-x86-64.so.2",
		"libc.so.6":            "usr/lib/libc.so.6",
		"libstdc++.so.6":       "usr/lib/libstdc++.so.6",
		"libX-1_2.so.8.0":      "usr/lib/libX-1_2.so.8.0",
	} {
		require.Equal(t, want, runtimePath(name))
	}
	for _, name := range []string{
		"", "lib/../libc.so.6", ".", "..", "volume", "empty-file", "empty-dir",
		"libc.so.6/boot", "libc.so.6\x00", "libc.so.6\n", "lib.so.1", "libc.so", "libc.so.",
		"ld.so.preload", "usr/lib/libc.so.6", "/rsync", "libé.so.1", strings.Repeat("lib", 84) + ".so.1",
	} {
		require.Empty(t, runtimePath(name), "%q", name)
	}
}

func TestRuntimeRequiresTargetAndLoader(t *testing.T) {
	for _, target := range []runtimeTarget{{}, {imageRole: stoppedTree}, {imageDigest: sha256.Sum256(nil)}} {
		h, err := target.runtimeHash()
		require.ErrorIs(t, err, errIsolation)
		require.Nil(t, h)
	}
	bundle, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer bundle.Close()
	for _, s := range []loaderSpace{{}, {loaderThread: &isolatedThread{loaderTID: -1}}} {
		draft, err := s.runtimeMount()
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, draft)
		require.False(t, draft.freezeRuntime())
		require.ErrorIs(t, draft.populateRuntime(bundle, sha256.New()), errIsolation)
		image, err := s.buildRuntime(bundle, runtimeTarget{imageRole: stagedTree, imageDigest: sha256.Sum256(nil)})
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, image)
		require.False(t, image.belongsTo(s, stagedTree))
		if s.loaderThread != nil {
			require.False(t, s.loaderThread.imageSpent.Load())
			require.False(t, s.loaderThread.volumeSpent.Load())
		}
	}
	_, err = bundle.Stat()
	require.NoError(t, err)
}

func TestRuntimeAllocation(t *testing.T) {
	page := int64(os.Getpagesize())
	for size, want := range map[int64]int64{-1: 0, 0: 0, 1: page, page: page, page + 1: 2 * page, maxRuntimeBytes: maxRuntimeBytes, maxRuntimeBytes + 1: 0} {
		require.Equal(t, want, runtimeCharge(size))
	}
	// Four entries fitting in raw bytes can still need another page.
	require.Greater(t, runtimeCharge(maxRuntimeBytes-3)+3*runtimeCharge(1), int64(maxRuntimeBytes))
}

func TestRuntimeRestrictions(t *testing.T) {
	const good = unix.ST_RDONLY | unix.ST_NODEV | unix.ST_NOSUID
	require.True(t, runtimeRestricted(unix.Statfs_t{Flags: good}))
	for _, fs := range []unix.Statfs_t{{Flags: good &^ unix.ST_RDONLY}, {Flags: good &^ unix.ST_NODEV}, {Flags: good &^ unix.ST_NOSUID}, {Flags: good | unix.ST_NOEXEC}} {
		require.False(t, runtimeRestricted(fs))
	}
}
