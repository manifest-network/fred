package worker

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/testutil"
)

func TestRsyncExecRequiresFilteredWorker(t *testing.T) {
	require.ErrorIs(t, (filteredView{}).execRsync(), errIsolation)
	l := &isolatedThread{}
	v := filteredView{filteredStreams: sealedView{sealedThread: l}}
	require.ErrorIs(t, v.execRsync(), errIsolation)
	require.False(t, l.execSpent.Load())
}

func TestRsyncArgumentsBoundToRole(t *testing.T) {
	require.Nil(t, treeSide(255).rsyncArguments())
	for side, want := range map[treeSide][]string{
		stoppedTree: {"/rsync", "--server", "--sender", "-" + testutil.RsyncSenderOptions,
			"--numeric-ids", "--protocol=31", "--filter=+x user.*", "--filter=-x *",
			"--exclude=/.fred-project-id", "--exclude=/_wp", ".", "/volume/"},
		stagedTree: {"/rsync", "--protocol=31", "--blocking-io", "--quiet",
			"--recursive", "--links", "--perms", "--times", "--owner", "--group",
			"--super", "--numeric-ids", "--modify-window=-1", "--acls", "--xattrs",
			"--filter=+x user.*", "--filter=-x *", "--hard-links", "--sparse", "--one-file-system", "--fsync",
			"--exclude=/.fred-project-id", "--exclude=/_wp", "--rsh=/bridge", "--", "source:/volume/", "/volume/"},
	} {
		args := side.rsyncArguments()
		require.Equal(t, want, args)
		for i := range args {
			args[i] = "/other"
		}
		require.Equal(t, want, side.rsyncArguments())
	}
}
