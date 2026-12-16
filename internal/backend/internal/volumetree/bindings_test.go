package volumetree

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDurableBindings(t *testing.T) {
	input := []string{"/-x", "/a/b", "/a/nested/c", "/b/data", "/path\nwith:bytes"}
	b, err := Parse(input)
	require.NoError(t, err)
	input[0] = "/other"
	names := b.Targets()
	names[0] = "other"
	roots := b.Roots()
	roots[1] = "other"
	require.Equal(t, []string{"-x", "a/b", "a/nested/c", "b/data", "path\nwith:bytes"}, b.Targets())
	require.Equal(t, []string{"-x", "a", "b", "path\nwith:bytes"}, b.Roots())
	for want, paths := range map[Location][]string{
		Ancestor:   {"a", "a/nested", "b"},
		Declared:   {"a/b", "a/nested/c", "b/data", "-x", "path\nwith:bytes"},
		Descendant: {"a/b/.fred-project-id", "a/b/_wp", "a/b/\xff", "a/nested/c/-x/file", "b/data/:foo"},
		Outside:    {"a/other", "a/nested/copy", "a/bb", "_wp", "_wp/child", ".fred-project-id", "unknown", "a/b/..", "a/b//nested", "a/b/\x00", "a/b/./nested", "a/b/../nested", "a/b/", "/a/b", "a/b/" + strings.Repeat("x", 256)},
	} {
		for _, p := range paths {
			require.Equal(t, want, b.Locate(p), "%q", p)
		}
	}
}

func TestDurableBindingRefusals(t *testing.T) {
	for _, paths := range [][]string{
		nil, {}, {"_wp"}, {"/_wp"}, {"/_wp/a"}, {"/.fred-project-id"}, {"/.fred-project-id/a"},
		{"/a", "/a"}, {"/b", "/a"}, {"/a", "/a-", "/a/b"}, {"/a/.."},
		{"/"}, {"/a/"}, {"//a"}, {"/a/./b"}, {"/a//b"}, {"../a"}, {"/a\x00b"}, {"/\xff"},
		{"/" + strings.Repeat("x", 256)}, {"/" + strings.Repeat("a/", MaxPathBytes/2) + "b"}, make([]string, MaxVolumes+1),
	} {
		b, err := Parse(paths)
		require.ErrorIs(t, err, errBindings)
		require.Zero(t, b)
		require.Empty(t, b.Roots())
		require.Empty(t, b.Targets())
		require.Equal(t, Outside, b.Locate("a"))
	}
}

func TestDurableBindingsByteBoundary(t *testing.T) {
	maximal := "/" + strings.Repeat(strings.Repeat("x", 255)+"/", 15) + strings.Repeat("y", 255)
	require.Len(t, maximal, MaxPathBytes)
	paths := []string{"/a" + maximal[2:], "/b" + maximal[2:], "/c" + maximal[2:], "/d" + maximal[2:]}
	b, err := Parse(paths)
	require.NoError(t, err)
	require.Equal(t, Declared, b.Locate(paths[3][1:]))
	require.Equal(t, Descendant, b.Locate(paths[3][1:]+"/a"))
	deep, err := Parse([]string{"/a/b"})
	require.NoError(t, err)
	for _, length := range []int{MaxPathBytes - 1, MaxPathBytes, MaxPathBytes + 1, 2 * MaxPathBytes} {
		rel := "a/b/" + strings.Repeat(strings.Repeat("x", 255)+"/", length/256+1)
		rel = rel[:length-1] + "z"
		require.Len(t, rel, length)
		require.Equal(t, Descendant, deep.Locate(rel))
		require.Equal(t, Outside, deep.Locate(rel+"/.."))
		require.Equal(t, Outside, deep.Locate(rel+"/"+strings.Repeat("y", 256)))
	}
	b, err = Parse(append(paths, "/e"))
	require.ErrorIs(t, err, errBindings)
	require.Zero(t, b)
}
