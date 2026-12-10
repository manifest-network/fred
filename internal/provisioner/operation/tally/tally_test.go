package tally_test

import (
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/provisioner/operation/tally"
)

type item struct {
	group string
	note  string
}

func newItems() *tally.Map[string, string, item] {
	items := tally.New[string](func(value item) string { return value.group })
	return &items
}

func TestMapCountsFollowPutAndDelete(t *testing.T) {
	items := newItems()
	assert.Equal(t, map[string]int{}, items.Counts(), "an empty map has an empty count, not a nil one")
	assert.Zero(t, items.Len())

	items.Put("a", item{group: "red"})
	items.Put("b", item{group: "red"})
	items.Put("c", item{group: ""})
	assert.Equal(t, map[string]int{"red": 2, "": 1}, items.Counts())
	assert.Equal(t, 3, items.Len())

	// Replacing a value with one of the same group changes no count.
	items.Put("a", item{group: "red", note: "changed"})
	assert.Equal(t, map[string]int{"red": 2, "": 1}, items.Counts())
	value, exists := items.Get("a")
	require.True(t, exists)
	assert.Equal(t, "changed", value.note)

	// Replacing it with one of another group moves it. The group it left
	// loses its entry when that was its last value.
	items.Put("c", item{group: "blue"})
	assert.Equal(t, map[string]int{"red": 2, "blue": 1}, items.Counts())
	assert.Equal(t, 3, items.Len())

	items.Delete("a")
	assert.Equal(t, map[string]int{"red": 1, "blue": 1}, items.Counts())
	items.Delete("a")
	items.Delete("never-put")
	assert.Equal(t, map[string]int{"red": 1, "blue": 1}, items.Counts(), "deleting an absent key changes nothing")

	items.Delete("b")
	items.Delete("c")
	assert.Equal(t, map[string]int{}, items.Counts())
	assert.Zero(t, items.Len())
	_, exists = items.Get("a")
	assert.False(t, exists)
}

func TestMapCountsAreDetached(t *testing.T) {
	items := newItems()
	items.Put("a", item{group: "red"})

	counts := items.Counts()
	counts["red"] = 99
	counts["blue"] = 1

	assert.Equal(t, map[string]int{"red": 1}, items.Counts())
}

func TestMapAllYieldsEveryValue(t *testing.T) {
	items := newItems()
	items.Put("a", item{group: "red"})
	items.Put("b", item{group: "blue"})

	seen := make(map[string]item)
	for key, value := range items.All() {
		seen[key] = value
	}

	assert.Equal(t, map[string]item{"a": {group: "red"}, "b": {group: "blue"}}, seen)
}

// After any sequence of writes, the counts are what a scan of the values
// gives.
func TestMapCountsMatchAScanAfterRandomWrites(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	keys := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
	groups := []string{"", "red", "blue", "green"}
	items := newItems()

	for step := range 5000 {
		key := keys[random.IntN(len(keys))]
		if random.IntN(3) == 0 {
			items.Delete(key)
		} else {
			items.Put(key, item{group: groups[random.IntN(len(groups))]})
		}

		scanned := make(map[string]int)
		size := 0
		for _, value := range items.All() {
			scanned[value.group]++
			size++
		}
		require.Equal(t, scanned, items.Counts(), "step %d", step)
		require.Equal(t, size, items.Len(), "step %d", step)
	}
}

// The zero Map reads as empty, as a nil map does, so a struct that holds one
// can be read before anything constructed it.
func TestZeroMapReadsAsEmpty(t *testing.T) {
	var items tally.Map[string, string, item]

	_, exists := items.Get("a")
	assert.False(t, exists)
	assert.Zero(t, items.Len())
	assert.Equal(t, map[string]int{}, items.Counts(), "the count of an empty map is empty, not nil")
	for range items.All() {
		t.Fatal("the zero Map yielded a value")
	}
	items.Delete("a")

	assert.Panics(t, func() { items.Put("a", item{group: "red"}) }, "like a nil map, the zero Map cannot be written")
}

// A value leaves the group it was put in, whatever groupOf says of it by
// then. Otherwise the count of a group could outlive its last value.
func TestMapUncountsTheGroupAValueWasPutIn(t *testing.T) {
	groupOf := func(value *item) string { return value.group }

	t.Run("delete after the value was mutated in place", func(t *testing.T) {
		items := tally.New[string](groupOf)
		value := &item{group: "red"}
		items.Put("a", value)

		value.group = "blue"
		assert.Equal(t, map[string]int{"red": 1}, items.Counts(), "the value is counted where it was put")

		items.Delete("a")
		assert.Equal(t, map[string]int{}, items.Counts())
		assert.Zero(t, items.Len())
	})

	t.Run("replace after the value was mutated in place", func(t *testing.T) {
		items := tally.New[string](groupOf)
		value := &item{group: "red"}
		items.Put("a", value)

		value.group = "blue"
		items.Put("a", value)
		assert.Equal(t, map[string]int{"blue": 1}, items.Counts())
	})

	t.Run("delete after groupOf changed its answer", func(t *testing.T) {
		answer := "red"
		items := tally.New[string](func(item) string { return answer })
		items.Put("a", item{})

		answer = "blue"
		items.Delete("a")
		assert.Equal(t, map[string]int{}, items.Counts())
		assert.Zero(t, items.Len())
	})
}

// A group may be a type made of a string, as a named backend or state is.
func TestMapGroupsByATypeMadeOfAString(t *testing.T) {
	type color string
	items := tally.New[int](func(value color) color { return value })

	items.Put(1, "red")
	items.Put(2, "red")
	items.Put(3, "blue")
	items.Delete(1)

	assert.Equal(t, map[color]int{"red": 1, "blue": 1}, items.Counts())
}
