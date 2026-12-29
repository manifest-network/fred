package migration

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

func TestSameServiceInstances(t *testing.T) {
	source := []backend.LeaseItem{
		{ServiceName: "web", SKU: "old", Quantity: 2},
		{ServiceName: "db", SKU: "large", Quantity: 1},
	}
	target := []backend.LeaseItem{
		{ServiceName: "db", SKU: "small", Quantity: 1},
		{ServiceName: "web", SKU: "new", Quantity: 2},
	}
	require.True(t, SameServiceInstances(source, target))
	require.True(t, SameServiceInstances(target, source))
	boundary := slices.Clone(source)
	boundary[0].Quantity = backend.MaxOperationQuantity - boundary[1].Quantity
	require.True(t, SameServiceInstances(boundary, boundary))
	require.False(t, SameServiceInstances(nil, nil))
	require.False(t, SameServiceInstances(source[:1], target))
	for name, alter := range map[string]func([]backend.LeaseItem){
		"duplicate":        func(items []backend.LeaseItem) { items[0].ServiceName = items[1].ServiceName },
		"negative":         func(items []backend.LeaseItem) { items[0].Quantity = -1 },
		"space":            func(items []backend.LeaseItem) { items[0].ServiceName = " " },
		"trimmed":          func(items []backend.LeaseItem) { items[0].ServiceName = "web " },
		"leading":          func(items []backend.LeaseItem) { items[0].ServiceName = " web" },
		"tab":              func(items []backend.LeaseItem) { items[0].ServiceName = "web\t" },
		"invalid-encoding": func(items []backend.LeaseItem) { items[0].ServiceName = "web\xff" },
		"empty":            func(items []backend.LeaseItem) { items[0].ServiceName = "" },
		"zero":             func(items []backend.LeaseItem) { items[1].Quantity = 0 },
		"overflow":         func(items []backend.LeaseItem) { items[1].Quantity = backend.MaxOperationQuantity },
	} {
		t.Run(name, func(t *testing.T) {
			bad := slices.Clone(source)
			alter(bad)
			require.False(t, SameServiceInstances(bad, bad))
			require.False(t, SameServiceInstances(bad, target))
			require.False(t, SameServiceInstances(target, bad))
		})
	}
	target[0].Quantity, target[1].Quantity = 2, 1
	require.False(t, SameServiceInstances(source, target))
}
