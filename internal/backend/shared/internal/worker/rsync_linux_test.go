package worker

import (
	"testing"

	"github.com/stretchr/testify/require"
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
	for _, side := range []treeSide{stoppedTree, stagedTree} {
		args := side.rsyncArguments()
		require.Equal(t, "/rsync", args[0])
		require.Equal(t, "/volume/", args[len(args)-1])
		for _, flag := range []string{"--numeric-ids", "--protocol=31", "--exclude=/.fred-project-id",
			"--exclude=/_wp", "--filter=+x user.*", "--filter=-x *"} {
			require.Contains(t, args, flag)
		}
		for _, flag := range []string{"--inplace", "--partial", "--delete", "--devices", "--specials", "--daemon"} {
			require.NotContains(t, args, flag)
		}
		require.Equal(t, side == stoppedTree, args[1] == "--server")
		if side == stagedTree {
			require.Contains(t, args, "--super")
			require.Equal(t, []string{"--rsh=/bridge", "--", "source:/volume/", "/volume/"}, args[len(args)-4:])
		} else {
			require.NotContains(t, args, "--super")
			require.NotContains(t, args, "--rsh=/bridge")
			require.Equal(t, "--sender", args[2])
		}
		args[0] = "/other"
		require.Equal(t, "/rsync", side.rsyncArguments()[0])
	}
}
