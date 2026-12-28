package volumetree

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestImageTargets(t *testing.T) {
	original := map[string]struct{}{"/data": {}, "/cache": {}}
	paths, err := ImageTargets(original)
	require.NoError(t, err)
	require.Equal(t, []string{"/cache", "/data"}, paths)
	delete(original, "/cache")
	require.True(t, ValidImageTargets(paths))
	paths[0], paths[1] = paths[1], paths[0]
	require.False(t, ValidImageTargets(paths))
	require.Equal(t, []string{"/data", "/cache"}, paths)
	require.False(t, ValidImageTargets([]string{"/data", "/data"}))
	require.True(t, ValidImageTargets(nil))

	// Construct exact and excessive byte budgets with independent paths.
	var full []string
	for i := range MaxVolumeBytes / MaxPathBytes {
		full = append(full, fmt.Sprintf("/%d", i)+strings.Repeat("a", MaxPathBytes-2))
	}
	require.True(t, ValidImageTargets(full))
	many := make([]string, MaxVolumes+1)
	for i := range many {
		many[i] = fmt.Sprintf("/vol%02d", i)
	}
	require.True(t, ValidImageTargets(many[:MaxVolumes]))

	for _, bad := range [][]string{
		{"/"}, {"relative"}, {"/data/../tmp"}, {"//data"}, {"/run"}, {"/tmp"},
		{"/proc/2"}, {"/sys"}, {"/dev/shm"}, {"/_wp"}, {"/_wp/other"},
		{"/data", "/data-other", "/data/db"}, {"/invalid\x00"}, {"/\xff"},
		{"/" + strings.Repeat("a", MaxPathBytes)}, append(full, "/x"), many,
	} {
		raw := make(map[string]struct{}, len(bad))
		for _, v := range bad {
			raw[v] = struct{}{}
		}
		got, err := ImageTargets(raw)
		require.Error(t, err)
		require.Nil(t, got)
		require.False(t, ValidImageTargets(bad))
	}

	// A container-only path is not a durable binding.
	for _, path := range []string{"/.fred-project-id", "/" + strings.Repeat("b", 256)} {
		paths, err := ImageTargets(map[string]struct{}{path: {}})
		require.NoError(t, err)
		require.True(t, ValidImageTargets(paths))
		_, err = Parse(paths)
		require.Error(t, err)
	}
}
