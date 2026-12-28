//go:build integration

package docker

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/fsidentity"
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

	require.False(t, (*transferParent)(nil).currentTransferParent())
	require.False(t, (&transferParent{}).currentTransferParent())
	mountID, err := statxPathMountID(path)
	require.NoError(t, err)
	require.Equal(t, mountID, x.scannedVolumeMount)
	if mountID == 0 {
		base, err := x.openTransferParent()
		defer base.closeTransferParent()
		require.ErrorIs(t, err, errImportSetup)
		require.Nil(t, base)
		return
	}

	// Open a second pair on a bind of the very same inode. Detach it
	// before the check, so the path once again selects the scanned mount.
	require.NoError(t, unix.Mount(path, path, "", unix.MS_BIND, ""))
	otherRoot, otherParent, openErr := openXFSRootCapabilities(path)
	if openErr == nil {
		defer func() { _ = otherRoot.Close(); _ = otherParent.Close() }()
	}
	require.NoError(t, unix.Unmount(path, unix.MNT_DETACH))
	require.NoError(t, openErr)
	require.Equal(t, parent.Identity(), otherParent.Identity())
	require.NoError(t, otherParent.VerifyPath())
	require.NoError(t, x.VerifyIdentityRoot())
	dir, err := x.openTransferDevice(root, parent)
	if dir != nil {
		defer func() { require.NoError(t, dir.Close()) }()
	}
	require.NoError(t, err)
	require.True(t, x.sameTransferMount(dir))

	// Also challenge the inode check without changing filesystems or mounts.
	sibling, err := os.MkdirTemp(mount, "sibling-")
	require.NoError(t, err)
	siblingRoot, siblingParent, err := openXFSRootCapabilities(sibling)
	require.NoError(t, err)
	defer func() { _ = siblingRoot.Close(); _ = siblingParent.Close() }()
	require.NotEqual(t, parent.Identity(), siblingParent.Identity())
	for _, tc := range []struct {
		name   string
		root   *os.Root
		parent *fsidentity.Directory
	}{
		{"bind-parent", root, otherParent},
		{"bind-root", otherRoot, parent},
		{"bind-both", otherRoot, otherParent},
		{"sibling-parent", root, siblingParent},
		{"sibling-root", siblingRoot, parent},
		{"sibling-both", siblingRoot, siblingParent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := x.openTransferDevice(tc.root, tc.parent)
			if got != nil {
				defer func() { _ = got.Close() }()
			}
			require.ErrorIs(t, err, errImportSetup)
			require.Nil(t, got)
		})
	}

	// Between acquisition and a later handoff the path can drift on
	// the original mount. Returning to that same mount is insufficient.
	base, err := x.openTransferParent()
	require.NoError(t, err)
	defer base.closeTransferParent()
	require.True(t, base.currentTransferParent())
	require.False(t, base.currentTransferParent(nil))
	require.NoError(t, os.Rename(path, path+"-old"))
	require.NoError(t, os.Mkdir(path, 0700))
	require.False(t, base.currentTransferParent())
	refused, err := x.openTransferParent()
	defer refused.closeTransferParent()
	require.ErrorIs(t, err, errImportSetup)
	require.Nil(t, refused)
}
