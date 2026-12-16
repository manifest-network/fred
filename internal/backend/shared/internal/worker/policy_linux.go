// Package worker validates the private cgroup used by the transfer
// adapter. It has no interface for selecting a program, applying settings,
// killing tasks, moving a process or accessing tenant data.
package worker

import (
	"io/fs"
	"math"
	"math/bits"
	"strconv"
	"strings"
)

// Policy comes only from local host configuration. Limits are ceilings
// on the kernel's settings. A stricter setting is acceptable. The storage
// owner must separately match Device to the filesystem it will expose.
type Policy struct {
	Group                                   string // dedicated relative path under /sys/fs/cgroup
	Device                                  Device
	MilliCPU                                uint64
	MemoryBytes                             uint64
	Tasks                                   uint64
	ReadBytesPerSecond, WriteBytesPerSecond uint64
	ReadIOPS, WriteIOPS                     uint64
}

type Device struct{ Major, Minor uint32 }

func (d Device) name() string {
	return strconv.FormatUint(uint64(d.Major), 10) + ":" + strconv.FormatUint(uint64(d.Minor), 10)
}

func (p Policy) valid() bool {
	if p.Group == "." || len(p.Group) >= 4096 || !fs.ValidPath(p.Group) || strings.ContainsRune(p.Group, 0) || p.Device.Major == 0 {
		return false
	}
	for _, n := range []uint64{p.MilliCPU, p.MemoryBytes, p.Tasks, p.ReadBytesPerSecond, p.WriteBytesPerSecond, p.ReadIOPS, p.WriteIOPS} {
		if n == 0 || n > math.MaxInt64 {
			return false
		}
	}
	return true
}

// Require canonical, finite, positive values. "max", zero or a missing
// controller cannot be evidence of a bounded worker.
func positive(s string) (uint64, bool) {
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil && n > 0 && strconv.FormatUint(n, 10) == s
}

func bounded(s string, maximum uint64) bool {
	n, ok := positive(s)
	return ok && n <= maximum
}

func (p Policy) cpuBounded(line string) bool {
	quota, period, ok := strings.Cut(line, " ")
	if !ok {
		return false
	}
	q, ok := positive(quota)
	if !ok {
		return false
	}
	d, ok := positive(period)
	if !ok {
		return false
	}
	// No rounding down partial millicores. Check q*1000 <= d*limit
	// without an overflow turning an oversized value into a small one.
	h1, l1 := bits.Mul64(q, 1000)
	h2, l2 := bits.Mul64(d, p.MilliCPU)
	return h1 < h2 || h1 == h2 && l1 <= l2
}

func (p Policy) ioBounded(report string) bool {
	device := p.Device.name()
	seen := false
	for line := range strings.SplitSeq(report, "\n") {
		name, row, ok := strings.Cut(line, " ")
		if !ok || name == "" {
			return false
		}
		if name != device {
			continue
		}
		if seen {
			return false
		}
		seen = true
		remaining := map[string]uint64{
			"rbps": p.ReadBytesPerSecond, "wbps": p.WriteBytesPerSecond,
			"riops": p.ReadIOPS, "wiops": p.WriteIOPS,
		}
		for field := range strings.SplitSeq(row, " ") {
			k, v, ok := strings.Cut(field, "=")
			if !ok || !bounded(v, remaining[k]) {
				return false
			}
			delete(remaining, k)
		}
		if len(remaining) != 0 {
			return false
		}
	}
	return seen
}

// cgroup.events reports the entire subtree. Never infer absence from
// /proc, the leader's exit status or an empty direct cgroup.procs list.
func emptyDomain(events string) error {
	populated, frozen, busy := false, false, false
	for line := range strings.SplitSeq(events, "\n") {
		switch line {
		case "populated 0", "populated 1":
			if populated {
				return ErrDomain
			}
			populated = true
			busy = line == "populated 1"
		case "frozen 0":
			if frozen {
				return ErrDomain
			}
			frozen = true
		default:
			return ErrDomain
		}
	}
	if !populated || !frozen {
		return ErrDomain
	}
	if busy {
		return ErrOccupied
	}
	return nil
}
