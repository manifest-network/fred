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
// value is read when the value is put, so V should be a value type: a stored
// value then cannot change group except through another Put.
//
// A Map is not safe for concurrent use. Its user serializes access, as it
// would for a built-in map.
type Map[K, G comparable, V any] struct {
	values  map[K]V
	counts  map[G]int
	groupOf func(V) G
}

// New returns an empty Map that groups its values by groupOf.
func New[K, G comparable, V any](groupOf func(V) G) *Map[K, G, V] {
	return &Map[K, G, V]{
		values:  make(map[K]V),
		counts:  make(map[G]int),
		groupOf: groupOf,
	}
}

// Get returns the value of key and whether there is one.
func (m *Map[K, G, V]) Get(key K) (V, bool) {
	value, exists := m.values[key]
	return value, exists
}

// Put sets the value of key, replacing the one it had.
func (m *Map[K, G, V]) Put(key K, value V) {
	m.uncount(key)
	m.counts[m.groupOf(value)]++
	m.values[key] = value
}

// Delete removes key and its value. It does nothing when key has none.
func (m *Map[K, G, V]) Delete(key K) {
	m.uncount(key)
	delete(m.values, key)
}

// uncount takes the value of key, when it has one, off its group's count.
func (m *Map[K, G, V]) uncount(key K) {
	previous, exists := m.values[key]
	if !exists {
		return
	}
	group := m.groupOf(previous)
	if m.counts[group] <= 1 {
		delete(m.counts, group)
		return
	}
	m.counts[group]--
}

// Len returns the number of values.
func (m *Map[K, G, V]) Len() int {
	return len(m.values)
}

// All returns an iterator over the keys and values, in no particular order.
// The Map must not be written while it is iterated.
func (m *Map[K, G, V]) All() iter.Seq2[K, V] {
	return maps.All(m.values)
}

// Counts returns the number of values in each group. A group without values
// has no entry. The result is the caller's own: it costs the number of groups,
// not of values.
func (m *Map[K, G, V]) Counts() map[G]int {
	return maps.Clone(m.counts)
}
