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
	return tally.New[string](func(value item) string { return value.group })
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
