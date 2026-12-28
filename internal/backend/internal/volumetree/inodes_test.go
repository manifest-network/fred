package volumetree

import "testing"

func TestProjectInodes(t *testing.T) {
	for _, pair := range [][2]uint64{{0, 3}, {3, 0}, {3, 3}, {1, 3}, {2, 3}, {3, 1}, {3, 2}, {2, 1}} {
		var s ProjectInodes
		if !s.Add(1, 2) || s.Add(pair[0], pair[1]) || !s.Add(3, 4) {
			t.Errorf("invalid pair %v accepted or changed the set", pair)
		}
	}
	var missing *ProjectInodes
	if missing.Add(1, 2) {
		t.Fatal("no set accepted a pair")
	}
}
