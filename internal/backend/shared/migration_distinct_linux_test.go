package shared

import (
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTransferDistinctStage(t *testing.T) {
	var empty *receivedPrefix
	require.True(t, empty.distinctStage(1, 2, 3))
	require.True(t, empty.sameMembers(nil))
	previous := &receivedPrefix{Durable: 3, ReaderRevision: 2, Members: []receivedMember{
		{Epoch: 1, ProjectID: 1, RootInode: 10, MarkerInode: 11},
		{Epoch: 3, ProjectID: 2, RootInode: 20, MarkerInode: 21},
	}}
	require.False(t, previous.sameMembers(nil))
	require.False(t, empty.sameMembers(previous))
	require.True(t, previous.distinctStage(3, 30, 31))
	for _, project := range []uint32{0, 1, 2, math.MaxUint32} {
		require.False(t, previous.distinctStage(project, 30, 31))
	}
	for _, inode := range []uint64{0, 10, 11, 20, 21} {
		require.False(t, previous.distinctStage(3, inode, 31))
		require.False(t, previous.distinctStage(3, 30, inode))
	}
	require.False(t, previous.distinctStage(3, 30, 30))
	for _, mutate := range []func(*receivedPrefix){
		func(p *receivedPrefix) { p.Durable++ },
		func(p *receivedPrefix) { p.ReaderRevision += 2 },
		func(p *receivedPrefix) { p.Members = p.Members[:1] },
		func(p *receivedPrefix) { p.Members[0].RootInode++ },
		func(p *receivedPrefix) { p.Members[1].ProjectID++ },
		func(p *receivedPrefix) { p.Members[0].TreeSHA256 = "different" },
	} {
		current := *previous
		current.Members = slices.Clone(previous.Members)
		require.True(t, previous.sameMembers(&current))
		mutate(&current)
		require.False(t, previous.sameMembers(&current))
	}
}
