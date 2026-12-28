//go:build integration

package docker

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/testutil"
)

func TestIntegration_XFS_TransferParentCapabilities(t *testing.T) {
	mount := testutil.SetupXFSLoopback(t)
	path, err := os.MkdirTemp(mount, "pair-")
	require.NoError(t, err)
	x := importTestManager(t, mount, path)
	root, parent, err := openXFSRootCapabilities(path)
	require.NoError(t, err)
	defer func() { _ = root.Close(); _ = parent.Close() }()

	// Open a second pair on a bind of the very same inode. Detach it
	// before the check, so the path once again selects the scanned mount.
	require.NoError(t, unix.Mount(path, path, "", unix.MS_BIND, ""))
	otherRoot, otherParent, openErr := openXFSRootCapabilities(path)
	require.NoError(t, unix.Unmount(path, unix.MNT_DETACH))
	require.NoError(t, openErr)
	defer func() { _ = otherRoot.Close(); _ = otherParent.Close() }()
	require.Equal(t, parent.Identity(), otherParent.Identity())
	require.NoError(t, otherParent.VerifyPath())
	require.NoError(t, x.VerifyIdentityRoot())
	dir, err := x.openTransferDevice(root, parent)
	require.NoError(t, err)
	require.True(t, x.sameTransferMount(dir))
	require.NoError(t, dir.Close())

	dir, err = x.openTransferDevice(root, otherParent)
	require.ErrorIs(t, err, errImportSetup)
	require.Nil(t, dir)
	dir, err = x.openTransferDevice(otherRoot, parent)
	require.ErrorIs(t, err, errImportSetup)
	require.Nil(t, dir)
	dir, err = x.openTransferDevice(otherRoot, otherParent)
	require.ErrorIs(t, err, errImportSetup)
	require.Nil(t, dir)

	dir, err = x.openTransferDevice(root, parent)
	require.NoError(t, err)
	require.NoError(t, dir.Close())
}
