package volumetree

import (
	"errors"
	"fmt"
	"iter"
	"maps"
	"path"
	"slices"
	"strings"
	"unicode/utf8"
)

// ImageTargets bounds the declarations before sorting untrusted keys.
// A canonical image may have no targets or use only ephemeral storage.
// Only Parse can interpret image paths below a managed volume root.
func ImageTargets(volumes map[string]struct{}) ([]string, error) {
	if err := checkImageNames(len(volumes), maps.Keys(volumes)); err != nil {
		return nil, err
	}
	ordered := slices.Sorted(maps.Keys(volumes))
	if err := checkImageOrder(ordered); err != nil {
		return nil, err
	}
	return ordered, nil
}

// ValidImageTargets checks the same declarations on a stored image.
// Never sort or deduplicate the bytes covered by a layout commitment.
func ValidImageTargets(paths []string) bool {
	return checkImageNames(len(paths), slices.Values(paths)) == nil && checkImageOrder(paths) == nil
}

func checkImageNames(count int, targets iter.Seq[string]) error {
	if count > MaxVolumes {
		return fmt.Errorf("image has more than %d VOLUME targets", MaxVolumes)
	}
	volumeBytes := 0
	for target := range targets {
		if len(target) > MaxPathBytes || len(target) > MaxVolumeBytes-volumeBytes {
			return fmt.Errorf("image VOLUME metadata exceeds its path byte budget")
		}
		volumeBytes += len(target)
		if !utf8.ValidString(target) || strings.ContainsRune(target, 0) || !path.IsAbs(target) || path.Clean(target) != target {
			return fmt.Errorf("image VOLUME target must be a canonical absolute path: %q", target)
		}
		if target == "/" || target == "/tmp" || target == "/run" {
			return fmt.Errorf("image VOLUME target %q masks a backend-managed root", target)
		}
		for _, reserved := range []string{"/proc", "/sys", "/dev", "/_wp"} {
			if target == reserved || strings.HasPrefix(target, reserved+"/") {
				return fmt.Errorf("image VOLUME target %q overlaps reserved path %q", target, reserved)
			}
		}
	}
	return nil
}

func checkImageOrder(ordered []string) error {
	seen := make(map[string]struct{}, len(ordered))
	for i, target := range ordered {
		if i > 0 && target <= ordered[i-1] {
			return errors.New("image VOLUME targets must be strictly ordered")
		}
		for parent := path.Dir(target); parent != "/"; parent = path.Dir(parent) {
			if _, exists := seen[parent]; exists {
				return fmt.Errorf("image VOLUME targets %q and %q overlap", parent, target)
			}
		}
		seen[target] = struct{}{}
	}
	return nil
}
