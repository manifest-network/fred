// Package leaseitems converts authoritative chain lease items into the
// backend protocol representation. Keeping the conversion in a leaf package
// lets both provisioning and restore use the same contract without creating a
// package cycle.
package leaseitems

import (
	"github.com/google/uuid"
	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"

	"github.com/manifest-network/fred/internal/backend"
)

// FromLease returns a detached backend representation of every lease item.
func FromLease(lease *billingtypes.Lease) []backend.LeaseItem {
	if lease == nil || len(lease.Items) == 0 {
		return nil
	}
	items := make([]backend.LeaseItem, len(lease.Items))
	for index, item := range lease.Items {
		items[index] = fromItem(item)
	}
	return items
}

func fromItem(item billingtypes.LeaseItem) backend.LeaseItem {
	return backend.LeaseItem{
		SKU:          item.SkuUuid,
		Quantity:     int(item.Quantity),
		ServiceName:  item.ServiceName,
		CustomDomain: item.CustomDomain,
	}
}

// MatchesOperation compares the exact ordered items already fixed for one
// side of a move. Compare each lease to its own plan. A fitting downgrade
// can change SKUs and service order between the two plans. This comparison
// does not decide deployability, capacity or ownership.
func MatchesOperation(lease *billingtypes.Lease, want []backend.LeaseItem) bool {
	if lease == nil || len(lease.Items) != len(want) {
		return false
	}
	if _, err := backend.ValidateOperationQuantities(want); err != nil {
		return false
	}
	// Bound the unsigned quantity before narrowing it, even when the
	// raw value would truncate to the expected count on a smaller host.
	for i, item := range lease.Items {
		// Policy classification uses the exact lowercase SKU key.
		sku, err := uuid.Parse(item.SkuUuid)
		if err != nil || sku == uuid.Nil || sku.String() != item.SkuUuid ||
			item.Quantity > backend.MaxOperationQuantity || fromItem(item) != want[i] {
			return false
		}
	}
	return true
}
