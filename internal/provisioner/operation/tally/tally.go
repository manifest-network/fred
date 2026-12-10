// Package tally provides a map that keeps a count of its values per group.
//
// A count of values per group is derived from the values. Made on demand, it
// costs a scan of all of them, which the operation registry paid for every
// provision it routed while as many operations were in flight as leases were
// being provisioned. Kept next to the map by hand, it is right only while
// every write of the map also adjusts it, and a write that forgets compiles
// and passes every test that does not read the count afterwards.
//
// Map owns both. Its fields are unexported and it lives in a package of its
// own, so its user cannot write the values without the counts following: Put
// and Delete are the only writers there are.
package tally

import (
	"iter"
	"maps"
)

// Map maps keys to values and counts its values per group. The group of a
// value is read once, when the value is put, and kept with it. The counts
// therefore always agree with the values, whatever groupOf answers later: a
// value that is mutated in place, or a groupOf that changes its mind, leaves
// the value counted in the group it was put in until the next Put of its key.
//
// A group is a string, or a type made of one. A count is found again by its
// group, which takes a type whose every value equals itself. comparable does
// not promise that: a floating-point NaN, alone or inside a struct or an
// interface, is never equal to itself, so the count of a NaN group could be
// raised and never lowered again.
//
// The zero Map is empty and can be read, like a nil map; Put panics on it.
// Make one with New. Copies of a Map share its contents, as copies of a
// built-in map do.
//
// A Map is not safe for concurrent use. Its user serializes access, as it
// would for a built-in map.
type Map[K comparable, G ~string, V any] struct {
	entries map[K]entry[G, V]
	counts  map[G]int
	groupOf func(V) G
}

// entry is a value with the group it was counted in.
type entry[G ~string, V any] struct {
	value V
	group G
}

// New returns an empty Map that groups its values by groupOf.
func New[K comparable, G ~string, V any](groupOf func(V) G) Map[K, G, V] {
	return Map[K, G, V]{
		entries: make(map[K]entry[G, V]),
		counts:  make(map[G]int),
		groupOf: groupOf,
	}
}

// Get returns the value of key and whether there is one.
func (m *Map[K, G, V]) Get(key K) (V, bool) {
	stored, exists := m.entries[key]
	return stored.value, exists
}

// Put sets the value of key, replacing the one it had.
func (m *Map[K, G, V]) Put(key K, value V) {
	group := m.groupOf(value)
	m.uncount(key)
	m.counts[group]++
	m.entries[key] = entry[G, V]{value: value, group: group}
}

// Delete removes key and its value. It does nothing when key has none.
func (m *Map[K, G, V]) Delete(key K) {
	m.uncount(key)
	delete(m.entries, key)
}

// uncount takes the value of key, when it has one, off the count of the group
// it was put in.
func (m *Map[K, G, V]) uncount(key K) {
	stored, exists := m.entries[key]
	if !exists {
		return
	}
	if m.counts[stored.group] <= 1 {
		delete(m.counts, stored.group)
		return
	}
	m.counts[stored.group]--
}

// Len returns the number of values.
func (m *Map[K, G, V]) Len() int {
	return len(m.entries)
}

// All returns an iterator over the keys and values, in no particular order.
// The Map must not be written while it is iterated.
func (m *Map[K, G, V]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		for key, stored := range m.entries {
			if !yield(key, stored.value) {
				return
			}
		}
	}
}

// Counts returns the number of values in each group. A group without values
// has no entry. The result is never nil and is the caller's own: it costs the
// number of groups, not of values.
func (m *Map[K, G, V]) Counts() map[G]int {
	counts := make(map[G]int, len(m.counts))
	maps.Copy(counts, m.counts)
	return counts
}
