// Package volumetree describes the directories belonging to a single
// managed volume. A declaration can classify an observed name. It
// contains no host path, open handle, image approval or transfer grant.
package volumetree

import (
	"errors"
	"maps"
	"path"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	ProjectMarker  = ".fred-project-id"
	WritablePaths  = "_wp"
	MaxVolumes     = 16
	MaxPathBytes   = 4096
	MaxVolumeBytes = 16 << 10
)

type Location uint8

const (
	Outside Location = iota
	Ancestor
	Declared
	Descendant
)

type Bindings struct {
	declaredPaths []string
}

var errBindings = errors.New("invalid durable migration volume bindings")

// Parse accepts only the canonical, sorted list of absolute VOLUME
// targets from one admitted image. Reserve Fred's two root entries even
// for descendants. A matching basename below a declared target belongs
// to the tenant. Never clean an ambiguous name into an accepted one.
func Parse(paths []string) (Bindings, error) {
	if len(paths) == 0 || len(paths) > MaxVolumes {
		return Bindings{}, errBindings
	}
	left := MaxVolumeBytes
	names := make([]string, 0, len(paths))
	for i, p := range paths {
		if len(p) > left || len(p) > MaxPathBytes || !utf8.ValidString(p) ||
			!strings.HasPrefix(p, "/") || (i > 0 && p <= paths[i-1]) {
			return Bindings{}, errBindings
		}
		left -= len(p)
		rel := p[1:]
		if !relative(rel) {
			return Bindings{}, errBindings
		}
		first, _, _ := strings.Cut(rel, "/")
		if first == ProjectMarker || first == WritablePaths {
			return Bindings{}, errBindings
		}
		// A previously admitted target cannot be an ancestor. A
		// lexicographically intervening sibling may separate the two.
		for _, prior := range names {
			if strings.HasPrefix(rel, prior+"/") {
				return Bindings{}, errBindings
			}
		}
		names = append(names, rel)
	}
	return Bindings{declaredPaths: names}, nil
}

// The image declaration limit applies only to Parse. A descriptor
// walk can discover a longer descendant one component at a time.
// Classifying that name does not promise a transport can reopen it.
func relative(s string) bool {
	if s == "" || s[0] == '/' || s == "." || s == ".." || strings.HasPrefix(s, "../") ||
		strings.IndexByte(s, 0) >= 0 || path.Clean(s) != s {
		return false
	}
	for part := range strings.SplitSeq(s, "/") {
		if len(part) > 255 {
			return false
		}
	}
	return true
}

// Roots lists each top-level directory exactly once. Several disjoint
// declared targets can share the same host prefix.
func (b Bindings) Roots() []string {
	set := make(map[string]struct{}, len(b.declaredPaths))
	for _, name := range b.declaredPaths {
		first, _, _ := strings.Cut(name, "/")
		set[first] = struct{}{}
	}
	return slices.Sorted(maps.Keys(set))
}

func (b Bindings) Targets() []string { return slices.Clone(b.declaredPaths) }

// Locate classifies full relative names observed by a bounded walk.
// The declaration is valid UTF-8. Descendants can contain any legal
// Linux filename bytes. Only directories may occupy an ancestor or a
// declared target. The caller must check that *every* target was seen.
func (b Bindings) Locate(name string) Location {
	if !relative(name) {
		return Outside
	}
	for _, target := range b.declaredPaths {
		switch {
		case name == target:
			return Declared
		case strings.HasPrefix(name, target+"/"):
			return Descendant
		case strings.HasPrefix(target, name+"/"):
			return Ancestor
		}
	}
	return Outside
}
