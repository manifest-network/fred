package shared

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/fsidentity"
)

func TestReservedSourceIDsRequireAnExactPhysicalSet(t *testing.T) {
	const dev = 42
	a, b := fsidentity.Identity{Device: dev, Inode: 17}, fsidentity.Identity{Device: dev, Inode: 18}
	roots := map[string]fsidentity.Identity{"a": a, "b": b}
	names := []string{"b", "a"}
	ids, err := reservedSourceIDs(names, roots, dev)
	require.NoError(t, err)
	require.Equal(t, map[fsidentity.Identity]struct{}{a: {}, b: {}}, ids)

	reject := func(names []string, roots map[string]fsidentity.Identity, device uint64) {
		t.Helper()
		got, err := reservedSourceIDs(names, roots, device)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Nil(t, got)
	}
	reject(nil, nil, dev)
	reject(names, roots, 0)
	reject(names, roots, dev+1)
	reject([]string{"a"}, roots, dev)
	reject([]string{"a", "a"}, roots, dev)
	reject(names, map[string]fsidentity.Identity{"a": a}, dev)
	reject(names, map[string]fsidentity.Identity{"a": a, "c": b}, dev)
	reject(names, map[string]fsidentity.Identity{"a": a, "b": a}, dev)
	reject(names, map[string]fsidentity.Identity{"a": a, "b": {Device: dev}}, dev)
	reject(names, map[string]fsidentity.Identity{"a": a, "b": {Device: dev + 1, Inode: b.Inode}}, dev)
}
