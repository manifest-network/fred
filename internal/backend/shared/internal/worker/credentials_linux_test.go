package worker

import (
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestRoleCapabilities(t *testing.T) {
	const (
		read  = 1 << unix.CAP_DAC_OVERRIDE
		write = 1<<unix.CAP_CHOWN | 1<<unix.CAP_FOWNER | 1<<unix.CAP_FSETID
		admin = 1 << unix.CAP_SYS_ADMIN
	)
	exact := func(mask uint32) capabilitySets {
		return capabilitySets{{Effective: mask, Permitted: mask, Inheritable: mask}}
	}
	require.EqualValues(t, read, stoppedTree.dataRights())
	require.EqualValues(t, read|write, stagedTree.dataRights())
	require.Zero(t, treeSide(0).dataRights())
	require.True(t, exact(admin|read).bootstrapFor(stoppedTree))
	require.True(t, exact(admin|read|write).bootstrapFor(stoppedTree))
	require.True(t, exact(admin|read|write).bootstrapFor(stagedTree))
	require.False(t, exact(admin|read|write).bootstrapFor(0))
	for _, side := range []treeSide{stoppedTree, stagedTree} {
		for _, bad := range []capabilitySets{
			{}, exact(read | write), exact(admin | write), exact(admin | read | write | 1<<unix.CAP_SYS_PTRACE),
		} {
			require.False(t, bad.bootstrapFor(side))
		}
		for word := range 2 {
			for field := range 3 {
				bad := exact(admin | read | write)
				words := []*uint32{&bad[word].Effective, &bad[word].Permitted, &bad[word].Inheritable}
				*words[field] |= 1 << 9
				require.False(t, bad.bootstrapFor(side))
			}
		}
	}
	for _, missing := range []int{unix.CAP_CHOWN, unix.CAP_FOWNER, unix.CAP_FSETID} {
		require.False(t, exact((admin|read|write)&^(1<<missing)).bootstrapFor(stagedTree))
	}
}

func TestCredentialRefusalLeavesProcessUnchanged(t *testing.T) {
	before, err := callingRights()
	require.NoError(t, err)
	lock, err := unix.PrctlRetInt(unix.PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0)
	require.NoError(t, err)
	var l isolatedThread
	l.loaderTID = -1
	l.receivedRoot = &acceptedRoot{loaderCommitment: rootExpectation{loanRole: stagedTree}, loaderTransfer: sampleTransfer(t)}
	l.viewSpent.Store(true)
	for _, view := range []mountedView{{}, {viewThread: &l}} {
		reduced, err := view.reducePrivileges()
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, reduced)
		require.False(t, reduced.reducedThread.restrictedRights())
		require.False(t, l.reductionSpent.Load())
	}
	after, err := callingRights()
	require.NoError(t, err)
	require.Equal(t, before, after)
	now, err := unix.PrctlRetInt(unix.PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0)
	require.NoError(t, err)
	require.Equal(t, lock, now)
}
