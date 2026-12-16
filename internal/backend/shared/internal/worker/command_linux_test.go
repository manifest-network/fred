package worker

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
)

func TestLoaderInstallRequiresLocalIdentity(t *testing.T) {
	cfg := loaderInstall{
		releaseDir:     os.Stdin,
		staticRelease:  loaderRelease{loaderSHA256: [32]byte{1}},
		qualifiedImage: runtimeTarget{imageRole: stoppedTree, imageDigest: [32]byte{2}},
		serviceUID:     64731, serviceGID: 64731,
	}
	require.True(t, cfg.installedFor(stoppedTree))
	require.False(t, cfg.installedFor(stagedTree))
	for _, change := range []func(*loaderInstall){
		func(c *loaderInstall) { c.releaseDir = nil },
		func(c *loaderInstall) { c.staticRelease = loaderRelease{} },
		func(c *loaderInstall) { c.qualifiedImage.imageDigest = [32]byte{} },
		func(c *loaderInstall) { c.qualifiedImage.imageRole = 0 },
		func(c *loaderInstall) { c.serviceUID = 0 },
		func(c *loaderInstall) { c.serviceGID = 0 },
		func(c *loaderInstall) { c.serviceUID = math.MaxUint32 },
		func(c *loaderInstall) { c.serviceGID = math.MaxUint32 },
	} {
		bad := cfg
		change(&bad)
		require.False(t, bad.installedFor(bad.qualifiedImage.imageRole))
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	dead, stop := context.WithCancel(ctx)
	stop()
	past, end := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer end()
	a := observeAnchor(t, treeFixture(t))
	scope := sampleTransfer(t)
	var s birthSlot
	for _, bad := range []context.Context{nil, context.Background(), past, dead} {
		got, err := s.prepareCommand(bad, cfg, stoppedTree, scope, a)
		require.ErrorIs(t, err, errIsolation)
		require.Nil(t, got)
	}
	_, err := s.prepareCommand(ctx, cfg, stagedTree, scope, a)
	require.ErrorIs(t, err, errIsolation)
	_, err = s.prepareCommand(ctx, cfg, stoppedTree, migration.Transfer{}, a)
	require.ErrorIs(t, err, errIsolation)
	_, err = s.prepareCommand(ctx, cfg, stoppedTree, scope, treeAnchor{})
	require.ErrorIs(t, err, errIsolation)
	got, err := s.prepareCommand(ctx, cfg, stoppedTree, scope, a)
	require.ErrorIs(t, err, ErrDomain)
	require.Nil(t, got)
	got.discardCommand()
	got.closeInheritance()
	require.False(t, (rootDelivery{}).pinnedXFS())
}

func TestLoaderBundleRejectsInvalidSlot(t *testing.T) {
	dir := t.TempDir()
	d, err := os.Open(dir)
	require.NoError(t, err)
	cfg := loaderInstall{releaseDir: d}
	refuse := func() {
		t.Helper()
		file, err := cfg.inheritBundle(unix.Stat_t{})
		require.ErrorIs(t, err, errIsolation)
		require.Nil(t, file)
	}
	refuse()
	path := filepath.Join(dir, "runtime")
	require.NoError(t, os.WriteFile(path, []byte("file"), 0600))
	refuse()
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Symlink(t.TempDir(), path))
	refuse()
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Mkdir(path, 0700))
	require.NoError(t, os.Chmod(path, 0777))
	refuse()
	require.NoError(t, d.Close())
	refuse()
}
