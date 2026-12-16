package shared

import (
	"errors"
	"maps"
	"slices"
)

// A migration isn't a lease allocation. Its eventual lease ID does not yet
// exist. Recovery resets, Release and local adoption can only replace the
// live-lease projection. All four admission paths share the same pool lock.
type destinationLedger struct {
	owner   *RetentionStore
	budget  authoritativeInspectionBudget
	held    map[string]heldBooking
	total   destinationCharge
	tenants map[string]destinationCharge
}

type heldBooking struct {
	epochChecksum string
	growth        int // prepaid bytes for a stopped extension
	digest        string
	tenant        string
	sourceLease   string
	charge        destinationCharge
}

// Rebuild in key order after each durable change. A release never subtracts
// a rounded floating-point quantity or acts on a caller-supplied amount.
func (l *destinationLedger) rebuild() error {
	l.total = destinationCharge{}
	l.tenants = make(map[string]destinationCharge)
	sources := make(map[string]struct{}, len(l.held))
	for _, key := range slices.Sorted(maps.Keys(l.held)) {
		booking := l.held[key]
		if _, taken := sources[booking.sourceLease]; taken {
			return errors.New("duplicate destination claim for the same source lease")
		}
		sources[booking.sourceLease] = struct{}{}
		var err error
		l.total, err = l.total.plus(booking.charge)
		if err != nil {
			return err
		}
		l.tenants[booking.tenant], err = l.tenants[booking.tenant].plus(booking.charge)
		if err != nil {
			return err
		}
	}
	return nil
}

// The live projection is bounded by its non-negative global totals, as
// is every tenant's share. On recovery an over-capacity total may be
// representable even when the operator reduced capacity while offline.
func (l *destinationLedger) checkLive(cpu float64, memory, disk int64) error {
	_, err := l.total.plus(destinationCharge{resources: ResourceAllocation{
		CPUCores: cpu, MemoryMB: memory, DiskMB: disk,
	}})
	return err
}

func (p *ResourcePool) accountingBlockedLocked() bool {
	s := p.destinations.owner
	return len(p.accountingHolds) != 0 || (s != nil && (!retentionStoreIsOpen(s) || s.backendStorageAuthorityError() != nil))
}

func (p *ResourcePool) tenantWithDestinationsLocked(tenant string) ResourceAllocation {
	live := p.tenantUsage[tenant]
	reserved := p.destinations.tenants[tenant].resources
	live.CPUCores += reserved.CPUCores
	live.MemoryMB += reserved.MemoryMB
	live.DiskMB += reserved.DiskMB
	return live
}

func (p *ResourcePool) allowDestinationLocked(cfg DestinationConfig, tenant string, cost destinationCharge) error {
	if p.accountingBlockedLocked() {
		return ErrResourceAccountingIncomplete
	}
	ledger := &p.destinations
	if len(ledger.held) >= cfg.MaxBookings ||
		cost.inodes > availableInt64(cfg.Inodes, ledger.total.inodes) ||
		cost.recoveryDiskMB > availableInt64(cfg.RecoveryDiskMB, ledger.total.recoveryDiskMB) {
		return errors.New("insufficient migration slots, inodes or recovery allowance")
	}
	demand := cost.resources
	if demand.CPUCores > p.availableCPULocked() || demand.MemoryMB > p.availableMemoryLocked() || demand.DiskMB > p.availableDiskLocked() {
		return errors.New("insufficient destination resources")
	}
	if quota := p.tenantQuota; quota != nil {
		used := p.tenantWithDestinationsLocked(tenant)
		if demand.CPUCores > availableCPU(quota.MaxCPUCores, used.CPUCores) ||
			demand.MemoryMB > availableInt64(quota.MaxMemoryMB, used.MemoryMB) ||
			demand.DiskMB > availableInt64(quota.MaxDiskMB, used.DiskMB) {
			return errors.New("tenant quota exceeded by migration reservation")
		}
	}
	return nil
}
