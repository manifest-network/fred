//go:build integration

package stream

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/testutil"
)

// This is a protocol fixture, without a production launcher. Use fixed
// role arguments. The local sender chooses the source and exclusion
// options. Filters alone cannot isolate files from a hostile peer.
func rsyncCommands(t *testing.T, from, to string) (*exec.Cmd, *exec.Cmd) {
	t.Helper()
	path, err := exec.LookPath("rsync")
	require.NoError(t, err)
	exe := testutil.BuildRsyncBridge(t)
	require.False(t, strings.ContainsAny(exe, "'\" \t\n\r"))
	server := exec.CommandContext(t.Context(), path, "--server", "--sender", "-lHogtpAXrxSe.iLsfxCIvu",
		"--numeric-ids", "--protocol=31",
		"--filter=+x user.*", "--filter=-x *",
		"--exclude=/.fred-project-id", "--exclude=/_wp", ".", from+"/")
	server.Env = []string{"LC_ALL=C"}
	client := exec.CommandContext(t.Context(), path, "--protocol=31", "--blocking-io", "--quiet",
		"--recursive", "--links", "--perms", "--times", "--owner", "--group",
		"--numeric-ids", "--modify-window=-1", "--acls", "--xattrs",
		"--filter=+x user.*", "--filter=-x *",
		"--hard-links", "--sparse", "--one-file-system",
		"--exclude=/.fred-project-id", "--exclude=/_wp",
		"--rsh="+exe, "--", "source:/volume/", to+"/")
	client.Env = []string{"LC_ALL=C"}
	return server, client
}

func startRsyncPair(t *testing.T, server, client *exec.Cmd) pumpPair {
	t.Helper()
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	p, q := readyLinks(t, f, a, b)
	left, err := p.senderPipes(a, f.a, server)
	require.NoError(t, err)
	t.Cleanup(left.discardPipes)
	right, err := q.receiverPipes(b, f.b, client)
	require.NoError(t, err)
	t.Cleanup(right.discardPipes)
	// This fixture aliases stdio for the fixed helper. Keep --quiet.
	// The confined client needs separate standard streams so incidental
	// output cannot corrupt the protocol.
	require.Contains(t, client.Args, "--quiet")
	client.ExtraFiles = []*os.File{right.childInput, right.childOutput}
	require.NoError(t, server.Start())
	exporter, err := p.bindSender(a, f.a, server)
	require.NoError(t, err)
	require.NoError(t, client.Start())
	importer, err := q.bindReceiver(b, f.b, client)
	require.NoError(t, err)
	return pumpPair{f, a, b, p, q, exporter, importer, left, right}
}

func rsyncACL() []byte {
	// Linux POSIX ACL version 2 with a named uid and its group mask.
	const unused = 0xffffffff
	b := binary.LittleEndian.AppendUint32(nil, 2)
	for _, e := range []struct {
		tag, perm uint16
		id        uint32
	}{{1, 6, unused}, {2, 4, 9876}, {4, 4, unused}, {16, 4, unused}, {32, 0, unused}} {
		b = binary.LittleEndian.AppendUint16(b, e.tag)
		b = binary.LittleEndian.AppendUint16(b, e.perm)
		b = binary.LittleEndian.AppendUint32(b, e.id)
	}
	return b
}

func TestIntegration_RsyncRelayVersion(t *testing.T) {
	for _, role := range []string{"client", "server"} {
		t.Run(role, func(t *testing.T) {
			from, to := t.TempDir(), t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(from, "tenant"), []byte("data"), 0600))
			server, client := rsyncCommands(t, from, to)
			selected := client
			if role == "server" {
				selected = server
			}
			n := slices.Index(selected.Args, "--protocol=31")
			require.NotEqual(t, -1, n)
			selected.Args[n] = "--protocol=30"
			pair := startRsyncPair(t, server, client)
			ctx, cancel := context.WithTimeout(t.Context(), pair.f.limits.Lifetime/2)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- pair.from.finishSender(ctx, pair.left, []byte("unreachable")) }()
			notice, err := pair.to.finishReceiver(ctx, pair.right)
			require.ErrorIs(t, <-done, errRelay)
			require.ErrorIs(t, err, errRelay)
			require.Zero(t, notice)
			checkReaped(t, pair.left)
			checkReaped(t, pair.right)
			require.NoError(t, ctx.Err(), "relay waited for expiry")
			require.False(t, server.ProcessState.Success())
			require.False(t, client.ProcessState.Success())
			require.Empty(t, pair.f.offer.exporter.slots)
			require.Empty(t, pair.f.pull.importer.slots)
			entries, err := os.ReadDir(to)
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
}

func exerciseRsync(t *testing.T, sourceFS, stageFS string, privileged bool) {
	t.Helper()
	from, to := filepath.Join(sourceFS, "from"), filepath.Join(stageFS, "to")
	for _, dir := range []string{from, to, filepath.Join(from, "data"), filepath.Join(from, "_wp")} {
		require.NoError(t, os.Mkdir(dir, 0700))
	}
	for name, data := range map[string]string{".fred-project-id": "930", "_wp/scratch": "ephemeral", "data/.fred-project-id": "tenant", "data/_wp": "nested"} {
		require.NoError(t, os.WriteFile(filepath.Join(from, name), []byte(data), 0600))
	}
	require.NoError(t, os.WriteFile(filepath.Join(to, ".fred-project-id"), []byte("126"), 0600))
	name := "data/--link-dest= \n\xff"
	original, copied := filepath.Join(from, name), filepath.Join(to, name)
	content := bytes.Repeat([]byte{1, 0xee, 0}, 91007)
	require.NoError(t, os.WriteFile(original, content, 0640))
	require.NoError(t, os.Link(original, filepath.Join(from, "data", "alias")))
	require.NoError(t, os.Symlink("/not/a/real/path", filepath.Join(from, "link")))
	if privileged {
		require.NoError(t, os.Chown(original, 12345, 23456))
		require.NoError(t, unix.Setxattr(original, "system.posix_acl_access", rsyncACL(), 0))
		require.NoError(t, unix.Setxattr(original, "user.fred_fixture", []byte{0, 255, 1}, 0))
		require.NoError(t, unix.Setxattr(original, "trusted.fred_fixture", []byte("host"), 0))
	}
	sparse := filepath.Join(from, "sparse")
	require.NoError(t, os.WriteFile(sparse, []byte{1}, 0600))
	require.NoError(t, os.Truncate(sparse, 384<<10))
	stamp := time.Unix(1700000000, 123456789)
	require.NoError(t, os.Chtimes(original, stamp, stamp))
	server, client := rsyncCommands(t, from, to)
	startRsyncPair(t, server, client).complete(t)
	for key, want := range map[string]string{".fred-project-id": "126", "data/.fred-project-id": "tenant", "data/_wp": "nested", name: string(content)} {
		got, err := os.ReadFile(filepath.Join(to, key))
		require.NoError(t, err)
		require.Equal(t, want, string(got))
	}
	require.NoDirExists(t, filepath.Join(to, "_wp"))
	require.FileExists(t, filepath.Join(from, "_wp", "scratch"))
	dst, err := os.Lstat(copied)
	require.NoError(t, err)
	alias, err := os.Lstat(filepath.Join(to, "data", "alias"))
	require.NoError(t, err)
	require.True(t, os.SameFile(dst, alias))
	require.Equal(t, stamp.UnixNano(), dst.ModTime().UnixNano())
	src, err := os.Lstat(original)
	require.NoError(t, err)
	require.Equal(t, src.Mode(), dst.Mode())
	hole, err := os.ReadFile(filepath.Join(to, "sparse"))
	require.NoError(t, err)
	require.Len(t, hole, 384<<10)
	require.Equal(t, byte(1), hole[0])
	require.True(t, bytes.Equal(hole[1:], make([]byte, len(hole)-1)))
	target, err := os.Readlink(filepath.Join(to, "link"))
	require.NoError(t, err)
	require.Equal(t, "/not/a/real/path", target)
	if privileged {
		var st unix.Stat_t
		require.NoError(t, unix.Lstat(copied, &st))
		require.Equal(t, uint32(12345), st.Uid)
		require.Equal(t, uint32(23456), st.Gid)
		require.NoError(t, unix.Lstat(filepath.Join(to, "sparse"), &st))
		require.Less(t, st.Blocks*512, st.Size/2)
		acl := make([]byte, len(rsyncACL()))
		size, err := unix.Getxattr(copied, "system.posix_acl_access", acl)
		require.NoError(t, err)
		require.Equal(t, len(acl), size)
		require.Equal(t, rsyncACL(), acl)
		var raw [3]byte
		n, err := unix.Getxattr(copied, "user.fred_fixture", raw[:])
		require.NoError(t, err)
		require.Equal(t, len(raw), n)
		require.Equal(t, [3]byte{0, 255, 1}, raw)
		_, err = unix.Getxattr(copied, "trusted.fred_fixture", nil)
		require.ErrorIs(t, err, unix.ENODATA)
		size, err = unix.Getxattr(original, "trusted.fred_fixture", nil)
		require.NoError(t, err)
		require.Equal(t, len("host"), size)
	}
}

func TestIntegration_RsyncRelayDuplex(t *testing.T) {
	exerciseRsync(t, t.TempDir(), t.TempDir(), false)
}

func TestIntegration_RsyncRelayIndependentExclusions(t *testing.T) {
	from, to := t.TempDir(), t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(from, ".fred-project-id"), []byte("source id"), 0600))
	require.NoError(t, os.Mkdir(filepath.Join(from, "_wp"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(from, "_wp", "secret"), []byte("scratch"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(from, "transfer"), []byte("visible"), 0600))
	server, client := rsyncCommands(t, from, to)
	// Check omission by a cooperative client. Deliberate changes to
	// wire filters are outside this fixture.
	before := len(client.Args)
	client.Args = slices.DeleteFunc(client.Args, func(arg string) bool { return strings.HasPrefix(arg, "--exclude=") })
	require.Len(t, client.Args, before-2)
	startRsyncPair(t, server, client).complete(t)
	got, err := os.ReadDir(to)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, "transfer", got[0].Name())
}

func TestIntegration_RsyncRelayXFS(t *testing.T) {
	exerciseRsync(t, testutil.SetupXFSLoopback(t), testutil.SetupXFSLoopback(t), true)
}

func TestIntegration_RsyncRelaySourceFailure(t *testing.T) {
	to := t.TempDir()
	server, client := rsyncCommands(t, filepath.Join(t.TempDir(), "absent"), to)
	pair := startRsyncPair(t, server, client)
	ctx, cancel := context.WithTimeout(t.Context(), pair.f.limits.Lifetime/2)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- pair.from.finishSender(ctx, pair.left, []byte("unreachable")) }()
	notice, recvErr := pair.to.finishReceiver(ctx, pair.right)
	require.ErrorIs(t, <-done, errRelay)
	require.ErrorIs(t, recvErr, errRelay)
	require.Zero(t, notice)
	checkReaped(t, pair.left)
	checkReaped(t, pair.right)
	require.NoError(t, ctx.Err(), "relay waited for expiry")
	require.False(t, server.ProcessState.Success())
	require.False(t, client.ProcessState.Success())
	require.Empty(t, pair.f.offer.exporter.slots)
	require.Empty(t, pair.f.pull.importer.slots)
	entries, err := os.ReadDir(to)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestIntegration_RsyncRelayIndependentXattrs(t *testing.T) {
	from, to := testutil.SetupXFSLoopback(t), testutil.SetupXFSLoopback(t)
	source := filepath.Join(from, "file")
	target := filepath.Join(to, "file")
	require.NoError(t, os.WriteFile(source, []byte("data"), 0600))
	require.NoError(t, unix.Setxattr(source, "user.allowed", []byte("yes"), 0))
	require.NoError(t, unix.Setxattr(source, "trusted.private", []byte("local"), 0))
	server, client := rsyncCommands(t, from, to)
	// A cooperative client usually forwards its own filters to the sender.
	// Strip them here. Wire-level filter manipulation is outside this test.
	before := len(client.Args)
	client.Args = slices.DeleteFunc(client.Args, func(arg string) bool { return strings.HasPrefix(arg, "--filter=") })
	require.Len(t, client.Args, before-2)
	startRsyncPair(t, server, client).complete(t)
	var value [3]byte
	size, err := unix.Getxattr(target, "user.allowed", value[:])
	require.NoError(t, err)
	require.Equal(t, len(value), size)
	require.Equal(t, "yes", string(value[:]))
	_, err = unix.Getxattr(target, "trusted.private", nil)
	require.ErrorIs(t, err, unix.ENODATA)
}
