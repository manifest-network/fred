package shared

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/manifest-network/fred/internal/backend"
)

// DestinationConfig is local to one opened backend. The pool and resolver
// come from its composition root, never from a signed command. Supplying
// only Pool disables new bookings while recovering existing obligations.
type DestinationConfig struct {
	Pool *ResourcePool
	// Resolve must only consult immutable configuration. Admission calls
	// it while holding the pool lock and an authoritative write transaction.
	Resolve        func([]backend.LeaseItem) (DestinationSizing, error)
	PolicyRevision uint64
	// Dedicated migration budgets. Recovery covers already charged durable
	// bytes, even when ordinary retention fills up. Inodes includes scratch
	// projects and transfer overhead. Neither budget may be overcommitted.
	MaxBookings    int
	RecoveryDiskMB int64
	Inodes         int64
	TransferDiskMB int64
	TransferInodes int64
}

// DestinationSizing pairs each canonical SKU row with the local project
// inode hard limit for one instance. They remain frozen across restarts.
type DestinationSizing struct {
	Profiles     []SKUResourceSnapshot `json:"profiles"`
	InodesPerSKU []int64               `json:"inodes_per_sku"`
}

type DestinationQuote struct {
	Sizing         DestinationSizing `json:"sizing"`
	PolicyRevision uint64            `json:"policy_revision"`
	TransferDiskMB int64             `json:"transfer_disk_mb"`
	TransferInodes int64             `json:"transfer_inodes"`
}

func (q DestinationQuote) Digest() (string, error) {
	body, err := json.Marshal(q)
	if err != nil {
		return "", err
	}
	return sourceDigest(body), nil
}

func (c DestinationConfig) quote(items []backend.LeaseItem) (DestinationQuote, error) {
	if c.Pool == nil || c.Resolve == nil || c.PolicyRevision == 0 || c.MaxBookings <= 0 || c.RecoveryDiskMB <= 0 ||
		c.Inodes <= 0 || c.TransferDiskMB <= 0 || c.TransferInodes <= 0 {
		return DestinationQuote{}, errors.New("destination migration admission is disabled")
	}
	if _, err := backend.ValidateOperationQuantities(items); err != nil {
		return DestinationQuote{}, err
	}
	sizing, err := c.Resolve(slices.Clone(items))
	if err != nil {
		return DestinationQuote{}, err
	}
	sizing.Profiles = CloneSKUResourceSnapshot(sizing.Profiles)
	sizing.InodesPerSKU = slices.Clone(sizing.InodesPerSKU)
	q := DestinationQuote{
		Sizing: sizing, PolicyRevision: c.PolicyRevision,
		TransferDiskMB: c.TransferDiskMB, TransferInodes: c.TransferInodes,
	}
	if _, err := q.charge(items); err != nil {
		return DestinationQuote{}, err
	}
	return q, nil
}

type destinationCharge struct {
	resources      ResourceAllocation
	instances      int
	inodes         int64
	recoveryDiskMB int64
}

// The project limit must be representable in bytes, including for
// scratch and new disks that have no retained instance to measure.
func migrationProjectMB(row SKUResourceSnapshot, inodes int64) (int64, bool) {
	disk, err := row.EffectiveDiskMB()
	return disk, err == nil && disk > 0 && disk <= math.MaxInt64/(1<<20) && inodes > 0
}

// charge derives every total from the durable sizing, including conservative
// scratch per diskless instance. There is no retained-disk credit on B.
func (q DestinationQuote) charge(items []backend.LeaseItem) (destinationCharge, error) {
	var none destinationCharge
	count, err := backend.ValidateOperationQuantities(items)
	if err != nil {
		return none, err
	}
	if err := ValidateSKUResourceSnapshot(items, q.Sizing.Profiles); err != nil {
		return none, err
	}
	if q.PolicyRevision == 0 || q.TransferDiskMB <= 0 || q.TransferInodes <= 0 ||
		len(q.Sizing.InodesPerSKU) != len(q.Sizing.Profiles) {
		return none, errors.New("incomplete destination sizing")
	}
	costs := make(map[string]destinationCharge, len(q.Sizing.Profiles))
	for i, row := range q.Sizing.Profiles {
		disk, ok := migrationProjectMB(row, q.Sizing.InodesPerSKU[i])
		if !ok {
			return none, fmt.Errorf("invalid destination project limits for %q", row.SKU)
		}
		costs[row.SKU] = destinationCharge{
			resources: ResourceAllocation{CPUCores: row.CPUCores, MemoryMB: row.MemoryMB, DiskMB: disk},
			inodes:    q.Sizing.InodesPerSKU[i], recoveryDiskMB: row.DiskMB,
		}
	}
	total := destinationCharge{
		resources: ResourceAllocation{DiskMB: q.TransferDiskMB},
		inodes:    q.TransferInodes, instances: count,
	}
	for _, item := range items {
		for range item.Quantity {
			total, err = total.plus(costs[item.SKU])
			if err != nil {
				return none, err
			}
		}
	}
	// A cross-node restore needs durable data. A pure scratch deployment
	// cannot be reserved as a stateful tier change.
	if total.recoveryDiskMB == 0 {
		return none, errors.New("migration target has no durable storage")
	}
	return total, nil
}

func (a destinationCharge) plus(b destinationCharge) (destinationCharge, error) {
	var ok, okDisk, okInodes, okRecovery bool
	a.resources.CPUCores += b.resources.CPUCores
	a.resources.MemoryMB, ok = addNonNegativeInt64(a.resources.MemoryMB, b.resources.MemoryMB)
	a.resources.DiskMB, okDisk = addNonNegativeInt64(a.resources.DiskMB, b.resources.DiskMB)
	a.inodes, okInodes = addNonNegativeInt64(a.inodes, b.inodes)
	a.recoveryDiskMB, okRecovery = addNonNegativeInt64(a.recoveryDiskMB, b.recoveryDiskMB)
	if !ok || !okDisk || !okInodes || !okRecovery || math.IsInf(a.resources.CPUCores, 0) ||
		math.IsNaN(a.resources.CPUCores) || b.instances > math.MaxInt-a.instances {
		return destinationCharge{}, errors.New("destination resource accounting overflow")
	}
	a.instances += b.instances
	return a, nil
}
