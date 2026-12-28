// Package leaseitems converts authoritative chain lease items into the
// backend protocol representation. Keeping the conversion in a leaf package
// lets both provisioning and restore use the same contract without creating a
// package cycle.
package leaseitems

import (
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

// MatchesOperation compares the complete ordered request for the new
// lease. Only the exact signed target domains can enter the deployment.
func MatchesOperation(lease *billingtypes.Lease, want []backend.LeaseItem) bool {
	if !MatchesSourceOperation(lease, want) {
		return false
	}
	for i, item := range lease.Items {
		if item.CustomDomain != want[i].CustomDomain {
			return false
		}
	}
	return true
}

// MatchesSourceOperation compares the immutable ordered items of an
// existing lease. A tenant can change a domain after provisioning.
// Never rewrite the recorded request or transfer a domain to a new SKU.
func MatchesSourceOperation(lease *billingtypes.Lease, want []backend.LeaseItem) bool {
	if lease == nil || len(lease.Items) != len(want) {
		return false
	}
	if _, err := backend.ValidateOperationQuantities(want); err != nil {
		return false
	}
	// Bound the unsigned quantity before narrowing it, even when the
	// raw value would truncate to the expected count on a smaller host.
	for i, item := range lease.Items {
		// SKU keys use the same canonical UUID form as lease IDs.
		if !backend.IsCanonicalLeaseUUID(item.SkuUuid) || item.Quantity > backend.MaxOperationQuantity {
			return false
		}
		// item is a value copy. Exclude only the mutable projection.
		item.CustomDomain = want[i].CustomDomain
		if fromItem(item) != want[i] {
			return false
		}
	}
	return true
}
