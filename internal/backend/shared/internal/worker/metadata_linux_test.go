package worker

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func observeMetadata(t *testing.T, f *os.File) inodeMetadata {
	t.Helper()
	got, err := newAttributeReader().readMetadata(t.Context(), int(f.Fd()), fileStat(t, f))
	require.NoError(t, err)
	require.NotZero(t, got)
	return got
}

func TestMetadataNumericIdentityAndSafety(t *testing.T) {
	before := fileStat(t, openFixture(t, 41))
	digest := func(st unix.Stat_t) string {
		t.Helper()
		h, err := metadataHash(st)
		require.NoError(t, err)
		return string(h.Sum(nil))
	}
	want := digest(before)
	for _, change := range []func(*unix.Stat_t){
		func(s *unix.Stat_t) { s.Uid++ },
		func(s *unix.Stat_t) { s.Gid++ },
		func(s *unix.Stat_t) { s.Mode ^= 0100 },
		func(s *unix.Stat_t) { s.Mtim.Sec++ },
		func(s *unix.Stat_t) { s.Mtim.Nsec ^= 1 },
		func(s *unix.Stat_t) { s.Mode = unix.S_IFDIR | unix.S_ISGID | 0770 },
		func(s *unix.Stat_t) { s.Mode = unix.S_IFLNK | 0777 },
	} {
		after := before
		change(&after)
		require.NotEqual(t, want, digest(after))
	}
	after := before
	after.Ino++
	after.Dev++
	after.Ctim.Sec++
	after.Atim.Sec++
	after.Blocks++
	require.Equal(t, want, digest(after))
	for _, mode := range []uint32{0, unix.S_IFSOCK, unix.S_IFIFO, unix.S_IFBLK, unix.S_IFCHR, unix.S_IFREG | unix.S_ISUID, unix.S_IFREG | unix.S_ISGID, unix.S_IFDIR | unix.S_ISUID} {
		st := before
		st.Mode = mode
		h, err := metadataHash(st)
		require.ErrorIs(t, err, errMetadata)
		require.Nil(t, h)
	}
}

func TestMetadataAttributesCanonical(t *testing.T) {
	f := openFixture(t, 0)
	fd := int(f.Fd())
	none := observeMetadata(t, f)
	set := func(name, value string) {
		t.Helper()
		require.NoError(t, unix.Fsetxattr(fd, name, []byte(value), 0))
	}
	set("user.z", "")
	empty := observeMetadata(t, f)
	require.NotEqual(t, none, empty)
	set("user.a", "b\xff\x00")
	ordered := observeMetadata(t, f)
	require.NotEqual(t, empty, ordered)
	require.NoError(t, unix.Fremovexattr(fd, "user.z"))
	set("user.z", "")
	require.Equal(t, ordered, observeMetadata(t, f))
	set("user.a", "b\xfe\x00")
	require.NotEqual(t, ordered, observeMetadata(t, f))
	require.NoError(t, unix.Fremovexattr(fd, "user.a"))
	set("user.ab", "\xff\x00")
	require.NotEqual(t, ordered, observeMetadata(t, f), "key and value boundaries matter")
	for _, name := range []string{"user.rsync.%stat", "user.overlay.opaque"} {
		set(name, "private")
		st := fileStat(t, f)
		got, err := newAttributeReader().readMetadata(t.Context(), fd, st)
		require.ErrorIs(t, err, errMetadata)
		require.Zero(t, got)
		require.Equal(t, st, fileStat(t, f))
		require.NoError(t, unix.Fremovexattr(fd, name))
	}
}

func TestMetadataAttributeList(t *testing.T) {
	names, err := attributeNames([]byte("user.\xff\x00user.\xfe\x00system.posix_acl_access\x00"), false)
	require.NoError(t, err)
	require.Equal(t, []string{"system.posix_acl_access", "user.\xfe", "user.\xff"}, names)
	longest := "user." + strings.Repeat("x", 250)
	names, err = attributeNames([]byte(longest+"\x00"), false)
	require.NoError(t, err)
	require.Equal(t, []string{longest}, names)
	var tooMany strings.Builder
	for i := range maxAttrNames {
		fmt.Fprintf(&tooMany, "user.%d\x00", i)
	}
	names, err = attributeNames([]byte(tooMany.String()), false)
	require.NoError(t, err)
	require.Len(t, names, maxAttrNames)
	tooMany.WriteString("user.extra\x00")
	for _, raw := range []string{"user.a", "user.a\x00user.a\x00", "user.\x00", "\x00", "security.capability\x00", "trusted.overlay.opaque\x00", "system.posix_acl_default\x00", "system.invalid\x00", "user." + strings.Repeat("x", 251) + "\x00", tooMany.String()} {
		got, err := attributeNames([]byte(raw), false)
		require.ErrorIs(t, err, errMetadata)
		require.Empty(t, got)
	}
}

func TestMetadataPrivateACLNamesRequireAnExactPair(t *testing.T) {
	var raw strings.Builder
	raw.WriteString("system.posix_acl_access\x00")
	for i := range maxAttrNames - 1 {
		fmt.Fprintf(&raw, "user.%d\x00", i)
	}
	raw.WriteString("trusted.SGI_ACL_FILE\x00")
	over, err := attributeNames([]byte(raw.String()), false)
	require.ErrorIs(t, err, errMetadata)
	require.Empty(t, over)

	for _, tc := range []struct {
		raw string
		dir bool
	}{
		{"trusted.SGI_ACL_FILE\x00", false},
		{"trusted.SGI_ACL_DEFAULT\x00", true},
		{"system.posix_acl_default\x00trusted.SGI_ACL_FILE\x00", true},
		{"trusted.SGI_ACL_DEFAULT\x00system.posix_acl_access\x00", true},
		{"system.posix_acl_default\x00trusted.SGI_ACL_DEFAULT\x00", false},
		{"system.posix_acl_access\x00trusted.SGI_ACL_FILE\x00trusted.SGI_ACL_FILE\x00", false},
		{"system.posix_acl_access\x00trusted.SGI_ACL_FILE.extra\x00", false},
		{"system.posix_acl_access\x00trusted.sgi_acl_file\x00", false},
	} {
		names, err := attributeNames([]byte(tc.raw), tc.dir)
		require.ErrorIs(t, err, errMetadata)
		require.Empty(t, names)
	}
}

func TestMetadataBudgetAndStaleDescriptors(t *testing.T) {
	f := openFixture(t, 0)
	fd := int(f.Fd())
	const name = "user.value"
	value := []byte{1, 2, 3}
	require.NoError(t, unix.Fsetxattr(fd, name, value, 0))
	st := fileStat(t, f)
	total := len(name) + 1 + len(value)
	for _, size := range []int{0, total - 1, total} {
		r := newAttributeReader()
		r.attrBytesLeft = size
		got, err := r.readMetadata(t.Context(), fd, st)
		if size == total {
			require.NoError(t, err)
			require.NotZero(t, got)
			require.Zero(t, r.attrBytesLeft)
			got, err = r.readMetadata(t.Context(), fd, st)
		}
		require.ErrorIs(t, err, errMetadata)
		require.Zero(t, got)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	got, err := newAttributeReader().readMetadata(ctx, fd, st)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, got)
	got, err = (&attributeReader{}).readMetadata(t.Context(), fd, st)
	require.ErrorIs(t, err, errMetadata)
	require.Zero(t, got)
	got, err = newAttributeReader().readMetadata(t.Context(), fd, fileStat(t, openFixture(t, 0)))
	require.ErrorIs(t, err, errMetadata)
	require.Zero(t, got)
}

// Linux POSIX ACL xattr format. Keep the permission mask fixed while
// changing only a named user's permissions. The mode stays the same.
func fixtureACL(perm uint16) []byte {
	const unused = 0xffffffff
	b := binary.LittleEndian.AppendUint32(nil, 2)
	for _, e := range []struct {
		tag, perm uint16
		id        uint32
	}{
		{1, 7, unused}, {2, perm, 12345}, {4, 4, unused}, {16, 6, unused}, {32, 0, unused},
	} {
		b = binary.LittleEndian.AppendUint16(b, e.tag)
		b = binary.LittleEndian.AppendUint16(b, e.perm)
		b = binary.LittleEndian.AppendUint32(b, e.id)
	}
	return b
}

func TestMetadataPOSIXACL(t *testing.T) {
	dir, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer dir.Close()
	for name, f := range map[string]*os.File{"system.posix_acl_access": openFixture(t, 0), "system.posix_acl_default": dir} {
		fd := int(f.Fd())
		require.NoError(t, unix.Fsetxattr(fd, name, fixtureACL(4), 0))
		first := observeMetadata(t, f)
		mode := fileStat(t, f).Mode
		require.NoError(t, unix.Fsetxattr(fd, name, fixtureACL(6), 0))
		require.Equal(t, mode, fileStat(t, f).Mode)
		require.NotEqual(t, first, observeMetadata(t, f))
	}
}

func TestMetadataRejectInvalidInputs(t *testing.T) {
	f := openFixture(t, 1)
	st := fileStat(t, f)
	for name, mutate := range map[string]func(*unix.Stat_t){
		"inode":             func(s *unix.Stat_t) { s.Ino = 0 },
		"unlinked":          func(s *unix.Stat_t) { s.Nlink = 0 },
		"negative fraction": func(s *unix.Stat_t) { s.Mtim.Nsec = -1 },
		"invalid fraction":  func(s *unix.Stat_t) { s.Mtim.Nsec = 1_000_000_000 },
		"setuid link":       func(s *unix.Stat_t) { s.Mode = unix.S_IFLNK | unix.S_ISUID },
		"setgid link":       func(s *unix.Stat_t) { s.Mode = unix.S_IFLNK | unix.S_ISGID },
	} {
		t.Run(name, func(t *testing.T) {
			bad := st
			mutate(&bad)
			h, err := metadataHash(bad)
			require.ErrorIs(t, err, errMetadata)
			require.Nil(t, h)
		})
	}

	link, fd := st, int(f.Fd())
	link.Mode = unix.S_IFLNK | 0o777
	for _, tc := range []struct {
		ctx    context.Context
		fd     int
		want   unix.Stat_t
		budget int
	}{
		{nil, fd, st, maxTreeAttrBytes},
		{t.Context(), fd, link, maxTreeAttrBytes},
		{t.Context(), -1, st, maxTreeAttrBytes},
		{t.Context(), fd, st, -1},
		{t.Context(), fd, st, maxTreeAttrBytes + 1},
	} {
		r := newAttributeReader()
		r.attrBytesLeft = tc.budget
		got, err := r.readMetadata(tc.ctx, tc.fd, tc.want)
		require.ErrorIs(t, err, errMetadata)
		require.Zero(t, got)
		require.Equal(t, tc.budget, r.attrBytesLeft)
	}
}
