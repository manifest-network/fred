package migration

import (
	"strings"

	"github.com/manifest-network/fred/internal/backend"
)

// SameServiceInstances checks the mapping across plans. A tier change can
// reorder services or change their SKUs. It must preserve the entire set
// of named instances. Compare each lease to its own ordered plan separately.
func SameServiceInstances(source, target []backend.LeaseItem) bool {
	if len(source) != len(target) {
		return false
	}
	if _, err := backend.ValidateOperationQuantities(target); err != nil {
		return false
	}
	counts := make(map[string]int, len(target))
	for _, item := range target {
		if item.ServiceName == "" || strings.TrimSpace(item.ServiceName) != item.ServiceName || counts[item.ServiceName] != 0 {
			return false
		}
		counts[item.ServiceName] = item.Quantity
	}
	// Each positive match consumes a distinct target name. Equal lengths
	// then imply complete coverage and the same bounded total on both sides.
	for _, item := range source {
		if item.Quantity <= 0 || counts[item.ServiceName] != item.Quantity {
			return false
		}
		delete(counts, item.ServiceName)
	}
	return true
}
