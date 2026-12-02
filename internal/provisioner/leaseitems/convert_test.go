package leaseitems

import (
	"testing"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/assert"
)

func TestFromLeaseCopiesCompleteBackendShape(t *testing.T) {
	assert.Nil(t, FromLease(nil))
	assert.Nil(t, FromLease(&billingtypes.Lease{}))

	lease := &billingtypes.Lease{Items: []billingtypes.LeaseItem{
		{
			SkuUuid:      "sku-a",
			Quantity:     2,
			ServiceName:  "api",
			CustomDomain: "api.example.test",
		},
	}}
	items := FromLease(lease)
	if assert.Len(t, items, 1) {
		assert.Equal(t, "sku-a", items[0].SKU)
		assert.Equal(t, 2, items[0].Quantity)
		assert.Equal(t, "api", items[0].ServiceName)
		assert.Equal(t, "api.example.test", items[0].CustomDomain)
	}
}

func TestFromLeaseKeepsItemOrderAndAnEmptyServiceName(t *testing.T) {
	items := FromLease(&billingtypes.Lease{Items: []billingtypes.LeaseItem{
		{SkuUuid: "sku-1", Quantity: 1, ServiceName: "web"},
		{SkuUuid: "sku-2", Quantity: 2, ServiceName: "db"},
		{SkuUuid: "sku-3", Quantity: 3},
	}})
	if assert.Len(t, items, 3) {
		assert.Equal(t, []string{"sku-1", "sku-2", "sku-3"}, []string{items[0].SKU, items[1].SKU, items[2].SKU})
		assert.Equal(t, []int{1, 2, 3}, []int{items[0].Quantity, items[1].Quantity, items[2].Quantity})
		assert.Equal(t, []string{"web", "db", ""},
			[]string{items[0].ServiceName, items[1].ServiceName, items[2].ServiceName})
	}
}
