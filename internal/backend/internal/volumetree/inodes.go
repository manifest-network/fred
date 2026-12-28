package volumetree

// ProjectInodes tracks the roots and project markers of one filesystem.
// The caller must verify the device before adding a pair. The zero value
// is empty. Membership is a consistency check, never a reservation.
type ProjectInodes struct {
	seen map[uint64]struct{}
}

// Add admits two previously unseen, distinct inodes or leaves the set
// unchanged. Check both roles together so a marker cannot double as a root.
func (s *ProjectInodes) Add(root, marker uint64) bool {
	if s == nil || root == 0 || marker == 0 || root == marker {
		return false
	}
	if _, exists := s.seen[root]; exists {
		return false
	}
	if _, exists := s.seen[marker]; exists {
		return false
	}
	if s.seen == nil {
		s.seen = make(map[uint64]struct{})
	}
	s.seen[root], s.seen[marker] = struct{}{}, struct{}{}
	return true
}
