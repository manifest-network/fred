//go:build integration

package worker

import (
	"os"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/testutil"
)

// With CAP_SYS_ADMIN, XFS exposes the same ACL in the POSIX namespace
// and as a filesystem-private trusted.SGI_ACL_* attribute. Compare only
// the kernel's POSIX representation even when both names are present.
func TestIntegration_MetadataXFSACLs(t *testing.T) {
	root := testutil.SetupXFSLoopback(t)
	// Tenant roots are subdirectories. A filesystem root can have its
	// own trusted attributes (for example trusted.xfs:autofsck).
	tree, err := os.MkdirTemp(root, "volume")
	require.NoError(t, err)
	dir, err := os.Open(tree)
	require.NoError(t, err)
	defer dir.Close()
	f, err := os.CreateTemp(tree, "sample")
	require.NoError(t, err)
	defer f.Close()
	for _, tc := range []struct {
		f          *os.File
		key, alias string
	}{
		{f, "system.posix_acl_access", xfsAccessACL},
		{dir, "system.posix_acl_default", xfsDefaultACL},
		{dir, "system.posix_acl_access", xfsAccessACL},
	} {
		fd := int(tc.f.Fd())
		require.NoError(t, unix.Fsetxattr(fd, tc.key, fixtureACL(4), 0))
		raw := make([]byte, maxAttrBytes)
		n, err := unix.Flistxattr(fd, raw)
		require.NoError(t, err)
		names, err := attributeNames(raw[:n], tc.f == dir)
		require.NoError(t, err)
		require.True(t, slices.Contains(names, tc.key))
		if slices.Contains(names, tc.alias) {
			t.Log("exercising the privileged XFS alias for", tc.key)
		}
		first := observeMetadata(t, tc.f)
		// POSIX representations define the digest even if the kernel exposes
		// its backing keys.
		h, err := metadataHash(fileStat(t, tc.f))
		require.NoError(t, err)
		logical := slices.DeleteFunc(names, func(key string) bool { return key == xfsAccessACL || key == xfsDefaultACL })
		writeNumber(h, uint64(len(logical)))
		for _, key := range logical {
			buf := make([]byte, maxAttrBytes)
			size, err := unix.Fgetxattr(fd, key, buf)
			require.NoError(t, err)
			writeField(h, []byte(key))
			writeField(h, buf[:size])
		}
		require.Equal(t, h.Sum(nil), first.metadataSHA256[:])
		mode := fileStat(t, tc.f).Mode
		require.NoError(t, unix.Fsetxattr(fd, tc.key, fixtureACL(6), 0))
		require.Equal(t, mode, fileStat(t, tc.f).Mode)
		require.NotEqual(t, first, observeMetadata(t, tc.f))

		require.NoError(t, unix.Fsetxattr(fd, tc.alias+"_extra", []byte("private"), unix.XATTR_CREATE))
		rejected, err := newAttributeReader().readMetadata(t.Context(), fd, fileStat(t, tc.f))
		require.ErrorIs(t, err, errMetadata)
		require.Zero(t, rejected)
		require.NoError(t, unix.Fremovexattr(fd, tc.alias+"_extra"))
	}
}

// The same spelling on another filesystem denotes independent data.
func TestIntegration_MetadataXFSRejectLookalike(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("trusted xattrs require root")
	}
	dir := t.TempDir()
	if err := unix.Mount("tmpfs", dir, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, "size=1m"); err == unix.EPERM {
		t.Skip("tmpfs mount requires CAP_SYS_ADMIN")
	} else {
		require.NoError(t, err)
	}
	defer func() { require.NoError(t, unix.Unmount(dir, 0)) }()
	f, err := os.CreateTemp(dir, "sample")
	require.NoError(t, err)
	defer f.Close()
	parent, err := os.Open(dir)
	require.NoError(t, err)
	defer parent.Close()
	for _, tc := range []struct {
		f          *os.File
		key, alias string
	}{
		{f, "system.posix_acl_access", xfsAccessACL},
		{parent, "system.posix_acl_default", xfsDefaultACL},
	} {
		t.Run(tc.key, func(t *testing.T) {
			fd := int(tc.f.Fd())
			require.NoError(t, unix.Fsetxattr(fd, tc.key, fixtureACL(4), 0))
			_ = observeMetadata(t, tc.f)
			require.NoError(t, unix.Fsetxattr(fd, tc.alias, []byte("independent"), 0))
			st := fileStat(t, tc.f)
			got, err := newAttributeReader().readMetadata(t.Context(), fd, st)
			require.ErrorIs(t, err, errMetadata)
			require.Zero(t, got)
			require.Equal(t, st, fileStat(t, tc.f))
		})
	}
}
