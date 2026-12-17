package docker

import (
	"context"
	"fmt"
	"maps"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
)

func TestStoppedUsageExactBoundaries(t *testing.T) {
	v := selectedQuotaInstance(t).instanceVolume
	limit := uint64(v.bookedDiskBytes / xfsQuotaBasicBlock)
	count := uint64(v.bookedInodes)
	base := linuxProjectQuota{version: 1, flags: xfsProjectFlag, id: 52, blockCount: limit, blockHard: 4 * limit, inodeCount: count, inodeHard: 4 * count}
	used, err := base.stoppedUsage(v)
	require.NoError(t, err)
	require.Equal(t, v.bookedDiskBytes, used)
	for name, change := range map[string]func(*linuxProjectQuota){
		"unknown":            func(q *linuxProjectQuota) { q.version = 0 },
		"default":            func(q *linuxProjectQuota) { q.id = 0 },
		"other quota":        func(q *linuxProjectQuota) { q.flags = 0 },
		"no marker":          func(q *linuxProjectQuota) { q.inodeCount = 1 },
		"realtime":           func(q *linuxProjectQuota) { q.realtimeCount = 1 },
		"unlimited blocks":   func(q *linuxProjectQuota) { q.blockHard = 0 },
		"unlimited inodes":   func(q *linuxProjectQuota) { q.inodeHard = 0 },
		"source over blocks": func(q *linuxProjectQuota) { q.blockHard = q.blockCount - 1 },
		"source over inodes": func(q *linuxProjectQuota) { q.inodeHard = q.inodeCount - 1 },
	} {
		t.Run(name, func(t *testing.T) {
			q := base
			change(&q)
			used, err := q.stoppedUsage(v)
			require.ErrorIs(t, err, errExportStorage)
			require.Zero(t, used)
		})
	}
	q := base
	q.inodeCount++
	_, err = q.stoppedUsage(v)
	require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
	q = base
	q.blockHard = math.MaxUint64
	q.blockCount = math.MaxInt64/xfsQuotaBasicBlock + 1
	_, err = q.stoppedUsage(v)
	require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
}

func TestStoppedQuotaRefusalAcrossTiers(t *testing.T) {
	for _, size := range []int64{30, 120, 240} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			f := migrationFitCase(t)
			f.profiles[0].DiskMB = size * 1024
			layout := f.plan(t)
			seen := 0
			got, err := layout.measureStopped(t.Context(), func(context.Context, string) (int64, error) {
				seen++
				if seen == 2 {
					return 0, fmt.Errorf("local /hidden/project/52: %w", backend.ErrDemoteDataExceedsTier)
				}
				return 0, nil
			})
			require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
			require.ErrorContains(t, err, "instance 1")
			require.NotContains(t, err.Error(), "hidden")
			require.Zero(t, got)
		})
	}
}

func TestExportStorageNoAuthority(t *testing.T) {
	var r *retainedReservation
	use := func(heldExport) error { t.Fatal("empty storage authority"); return nil }
	for _, x := range []*retainedReservation{r, {}} {
		require.ErrorIs(t, x.measureSource(t.Context(), transferPlan{}, migration.Transfer{}, use), errExportStorage)
	}
	require.ErrorIs(t, (heldExport{}).recheckSourceFiles(t.Context()), errExportStorage)
}

func TestExportStorageNeedsReservationBeforeFit(t *testing.T) {
	f := migrationFitCase(t)
	f.profiles[0].DiskMB = 4
	planned := planWithFitCase(t, f)
	plan, err := planned.layout()
	require.NoError(t, err)
	scope := planned.scope(t)
	released := &reservedVolumeSet{lifetime: new(volumeReservationLifetime)}
	released.release()
	volumes := plan.plannedLayout.volumes()
	require.Len(t, volumes, 2)
	first, last := volumes[0].retainedInstanceName, volumes[1].retainedInstanceName
	a, b := fsidentity.Identity{Device: 37, Inode: 5}, fsidentity.Identity{Device: 37, Inode: 7}
	owner := new(volumeAccessCoordinator)
	live, err := owner.reserve(t.Context(), []fsidentity.Identity{a, b})
	require.NoError(t, err)
	defer live.release()
	partial := *live
	partial.entries = maps.Clone(live.entries)
	delete(partial.entries, b)
	empty := *live
	empty.entries = nil
	names := map[managedVolumeName]fsidentity.Identity{first: a, last: b}
	for reason, reserved := range map[string]*managedVolumeReservation{
		"nil":              nil,
		"missing-set":      {},
		"missing-lifetime": {reservation: &reservedVolumeSet{}},
		"released":         {reservation: released},
		"missing-name":     {reservation: live, identities: map[managedVolumeName]fsidentity.Identity{first: a}},
		"absent":           {reservation: live, identities: map[managedVolumeName]fsidentity.Identity{first: a, last: {}}},
		"alias":            {reservation: live, identities: map[managedVolumeName]fsidentity.Identity{first: a, last: a}},
		"other-directory":  {reservation: live, identities: map[managedVolumeName]fsidentity.Identity{first: a, last: {Device: b.Device, Inode: b.Inode + 1}}},
		"missing-entry":    {reservation: &partial, identities: names},
		"no-entries":       {reservation: &empty, identities: names},
	} {
		t.Run(reason, func(t *testing.T) {
			r := retainedReservation{
				retainedManager: &xfsVolumeManager{},
				reservedRoots:   reserved,
				inspectGrant:    func(context.Context) error { t.Fatal("inspected without reservation"); return nil },
			}
			err := r.measureSource(t.Context(), plan, scope, func(heldExport) error { t.Fatal("used invalid reservation"); return nil })
			require.ErrorIs(t, err, errExportStorage)
			require.NotErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
		})
	}
}
