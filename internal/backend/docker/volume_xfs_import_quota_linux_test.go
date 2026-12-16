package docker

import (
	"context"
	"math"
	"os"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

func TestImportQuotaKernelLayout(t *testing.T) {
	// linux/dqblk_xfs.h. Wrong output sizes here could corrupt memory.
	var s linuxQuotaState
	var q linuxProjectQuota
	require.Equal(t, uintptr(160), unsafe.Sizeof(s))
	require.Equal(t, uintptr(2), unsafe.Offsetof(s.flags))
	require.Equal(t, uintptr(112), unsafe.Sizeof(q))
	require.Equal(t, uintptr(2), unsafe.Offsetof(q.mask))
	require.Equal(t, uintptr(4), unsafe.Offsetof(q.id))
	require.Equal(t, uintptr(8), unsafe.Offsetof(q.blockHard))
	require.Equal(t, uintptr(24), unsafe.Offsetof(q.inodeHard))
	require.Equal(t, uintptr(40), unsafe.Offsetof(q.blockCount))
	require.Equal(t, uintptr(48), unsafe.Offsetof(q.inodeCount))
	require.Equal(t, uintptr(72), unsafe.Offsetof(q.realtimeHard))
	require.Equal(t, uintptr(88), unsafe.Offsetof(q.realtimeCount))
	require.Equal(t, uintptr(0x580302), xfsGetProject)
	require.Equal(t, uintptr(0x580802), xfsGetQuotaState)
	for _, v := range []int8{0, 1, 2} {
		for f := range uint16(64) {
			got := linuxQuotaState{version: v, flags: f}
			require.Equal(t, v == 1 && f&0x30 == 0x30, got.enforced())
		}
	}
}

func TestImportQuotaRefusesUnknownFilesystemAndDescriptor(t *testing.T) {
	ctx := t.Context()
	dir, err := os.Open("/proc")
	require.NoError(t, err)
	for _, id := range []uint32{0, 1, math.MaxUint32} {
		got, err := readImportQuota(ctx, dir, id)
		require.ErrorIs(t, err, errImportQuota)
		require.NotErrorIs(t, err, errAbsentProject)
		require.Zero(t, got)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = readImportQuota(canceled, dir, 123)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, dir.Close())
	for _, d := range []*os.File{nil, dir} {
		_, err := readImportQuota(ctx, d, 1)
		require.Error(t, err)
		require.NotErrorIs(t, err, errAbsentProject)
	}
}

func selectedQuotaInstance(t *testing.T) plannedInstance {
	t.Helper()
	f := planCase(t)
	plan, err := f.layout()
	require.NoError(t, err)
	v, err := plan.selectInstance(f.scope(t))
	require.NoError(t, err)
	return v
}

func TestImportQuotaExactProjectUsageAndLimits(t *testing.T) {
	v := selectedQuotaInstance(t)
	const id = uint32(0x8000ff01)
	const blocks = 30 * (1 << 30) / 512
	q := linuxProjectQuota{version: 1, flags: 2, id: id,
		blockHard: blocks, blockCount: blocks, inodeHard: inodeHardFloor, inodeCount: inodeHardFloor}
	require.NoError(t, v.checkImportQuota(id, q))
	require.ErrorIs(t, (plannedInstance{}).checkImportQuota(id, q), errImportQuota)
	require.ErrorIs(t, v.checkImportQuota(id+1, q), errImportQuota)
	for name, mutate := range map[string]func(*linuxProjectQuota){
		"missing":                func(p *linuxProjectQuota) { *p = linuxProjectQuota{} },
		"version":                func(p *linuxProjectQuota) { p.version++ },
		"user":                   func(p *linuxProjectQuota) { p.flags = 1 },
		"composite":              func(p *linuxProjectQuota) { p.flags = 3 },
		"project":                func(p *linuxProjectQuota) { p.id++ },
		"cli units":              func(p *linuxProjectQuota) { p.blockHard /= 2 },
		"unlimited bytes":        func(p *linuxProjectQuota) { p.blockHard = 0 },
		"larger byte quota":      func(p *linuxProjectQuota) { p.blockHard++ },
		"smaller inode quota":    func(p *linuxProjectQuota) { p.inodeHard-- },
		"larger inode quota":     func(p *linuxProjectQuota) { p.inodeHard++ },
		"soft bytes":             func(p *linuxProjectQuota) { p.blockSoft = 1 },
		"soft inodes":            func(p *linuxProjectQuota) { p.inodeSoft = 1 },
		"realtime blocks":        func(p *linuxProjectQuota) { p.realtimeCount = 1 },
		"realtime hard limit":    func(p *linuxProjectQuota) { p.realtimeHard = 1 },
		"realtime soft limit":    func(p *linuxProjectQuota) { p.realtimeSoft = 1 },
		"missing marker or root": func(p *linuxProjectQuota) { p.inodeCount = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := q
			mutate(&bad)
			require.ErrorIs(t, v.checkImportQuota(id, bad), backend.ErrInvalidState)
		})
	}
	// The first 512-byte block count that wraps to zero in uint64
	// must still exceed the quota. Compare in kernel units.
	for _, count := range []uint64{q.blockHard + 1, 1 << 55, math.MaxUint64} {
		bad := q
		bad.blockCount = count
		require.ErrorIs(t, v.checkImportQuota(id, bad), backend.ErrDemoteDataExceedsTier)
	}
	for _, count := range []uint64{q.inodeHard + 1, math.MaxUint64} {
		bad := q
		bad.inodeCount = count
		require.ErrorIs(t, v.checkImportQuota(id, bad), backend.ErrDemoteDataExceedsTier)
	}
	for _, reserved := range []uint32{0, math.MaxUint32} {
		bad := q
		bad.id = reserved
		require.ErrorIs(t, v.checkImportQuota(reserved, bad), errImportQuota)
	}
}
