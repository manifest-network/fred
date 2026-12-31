package leaseitems

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"

	"github.com/manifest-network/fred/internal/backend"
)

const (
	firstSKU = "0196b316-fbb8-7179-b8e4-f57147ce36a1"
	otherSKU = "0196b316-fbb8-7179-b8e4-f57147ce36a2"
)

func TestMatchesOperation(t *testing.T) {
	want := []backend.LeaseItem{
		{ServiceName: "api", SKU: firstSKU, Quantity: 2, CustomDomain: "api.example.test"},
		{ServiceName: "db", SKU: otherSKU, Quantity: 1},
	}
	lease := billingtypes.Lease{Items: []billingtypes.LeaseItem{
		{ServiceName: "api", SkuUuid: firstSKU, Quantity: 2, CustomDomain: "api.example.test"},
		{ServiceName: "db", SkuUuid: otherSKU, Quantity: 1},
	}}
	require.True(t, MatchesOperation(&lease, want))
	require.False(t, MatchesOperation(nil, want))
	require.False(t, MatchesOperation(&billingtypes.Lease{}, nil))
	require.False(t, MatchesOperation(&lease, want[:1]))
	for name, mutate := range map[string]func([]billingtypes.LeaseItem){
		"order":     slices.Reverse[[]billingtypes.LeaseItem],
		"sku":       func(items []billingtypes.LeaseItem) { items[1].SkuUuid = firstSKU },
		"service":   func(items []billingtypes.LeaseItem) { items[1].ServiceName = "api" },
		"quantity":  func(items []billingtypes.LeaseItem) { items[0].Quantity, items[1].Quantity = 1, 2 },
		"domain":    func(items []billingtypes.LeaseItem) { items[0].CustomDomain = "" },
		"narrowing": func(items []billingtypes.LeaseItem) { items[1].Quantity += 1 << 32 },
		"overflow":  func(items []billingtypes.LeaseItem) { items[0].Quantity = math.MaxUint64 },
	} {
		t.Run(name, func(t *testing.T) {
			got := lease
			got.Items = slices.Clone(lease.Items)
			mutate(got.Items)
			require.Equal(t, name == "domain", MatchesSourceOperation(&got, want))
			require.False(t, MatchesOperation(&got, want))
		})
	}
	require.True(t, MatchesOperation(&lease, want))
}

func TestMatchesOperationBoundsAndExactNames(t *testing.T) {
	for _, tc := range []struct {
		first, second uint64
		ok            bool
	}{
		{0, 1, false},
		{1, backend.MaxOperationQuantity - 1, true},
		{1, backend.MaxOperationQuantity, false},
		{backend.MaxOperationQuantity + 1, 1, false},
	} {
		lease := billingtypes.Lease{Items: []billingtypes.LeaseItem{
			{SkuUuid: firstSKU, Quantity: tc.first, ServiceName: "app"},
			{SkuUuid: firstSKU, Quantity: tc.second, ServiceName: "data"},
		}}
		require.Equal(t, tc.ok, MatchesOperation(&lease, FromLease(&lease)))
	}
	legacy := billingtypes.Lease{Items: []billingtypes.LeaseItem{{SkuUuid: firstSKU, Quantity: 1}}}
	items := FromLease(&legacy)
	require.True(t, MatchesOperation(&legacy, items))
	items[0].ServiceName = "app"
	require.False(t, MatchesOperation(&legacy, items))
}

func TestMatchesOperationRequiresCanonicalBillingKey(t *testing.T) {
	for _, sku := range []string{"", "other", strings.ToUpper(firstSKU), "00000000-0000-0000-0000-000000000000"} {
		lease := billingtypes.Lease{Items: []billingtypes.LeaseItem{{SkuUuid: sku, Quantity: 1}}}
		require.False(t, MatchesOperation(&lease, FromLease(&lease)))
	}
}
