package docker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
)

const migrationGiB = 1024 * bytesPerMiB

type fitCase struct {
	source   shared.RetentionEntry
	target   []backend.LeaseItem
	profiles []shared.SKUResourceSnapshot
	images   admittedLaunchImages
}

func migrationFitCase(t *testing.T) fitCase {
	t.Helper()
	const lease = "c69da74c-9230-4b79-9000-1249d599ce0d"
	cli := &mockDockerClient{InspectImageFn: func(_ context.Context, ref string) (*ImageInfo, error) {
		if ref == "db:1" {
			return &ImageInfo{Volumes: map[string]struct{}{"/data": {}, "/config": {}}}, nil
		}
		return &ImageInfo{}, nil
	}}
	db, err := cli.AdmitImage(t.Context(), "db:1")
	require.NoError(t, err)
	web, err := cli.AdmitImage(t.Context(), "web:1")
	require.NoError(t, err)
	return fitCase{
		source: shared.RetentionEntry{
			OriginalLeaseUUID: lease, Tenant: "customer", ProviderUUID: "195f245b-6b2e-42c9-83a6-16b34cecefa1",
			Status: shared.RetentionStatusActive, Generation: 4,
			Items: []backend.LeaseItem{
				{ServiceName: "db", SKU: "old", Quantity: 2},
				{ServiceName: "web", SKU: "old", Quantity: 1},
			},
			ResourceProfiles: []shared.SKUResourceSnapshot{{SKU: "old", DiskMB: 120 * 1024, MemoryMB: 4096, CPUCores: 2}},
			StackManifest: &manifest.StackManifest{Services: map[string]*manifest.Manifest{
				"db": {Image: "db:1"}, "web": {Image: "web:1"},
			}},
			RetainedVolumeNames: []string{
				retainedName(canonicalVolumeName(lease, "db", 1)),
				retainedName(canonicalVolumeName(lease, "db", 0)),
			},
		},
		target: []backend.LeaseItem{
			{ServiceName: "web", SKU: "new", Quantity: 1},
			{ServiceName: "db", SKU: "new", Quantity: 2},
		},
		profiles: []shared.SKUResourceSnapshot{{SKU: "new", DiskMB: 30 * 1024, MemoryMB: 1024, CPUCores: 1}},
		images:   admittedLaunchImages{services: map[string]admittedImageSetup{"db": {image: db}, "web": {image: web}}},
	}
}

func (f fitCase) sizing() shared.DestinationSizing {
	limits := make([]int64, len(f.profiles))
	for i := range limits {
		limits[i] = inodeHardFloor + int64(i)
	}
	return shared.DestinationSizing{Profiles: f.profiles, InodesPerSKU: limits}
}

func (f fitCase) plan(t *testing.T) migrationLayout {
	t.Helper()
	layout, _, err := planMigrationVolumes(f.source, f.images, f.target, f.sizing())
	require.NoError(t, err)
	return layout
}

type migrationProjectUsage struct {
	projectID      uint32
	blocks, inodes xfsProjectQuotaRow
	err            error
}

type testProjectReports map[managedVolumeName]migrationProjectUsage

func (r testProjectReports) readProjectQuotaRow(_ context.Context, id uint32, resource xfsQuotaResource) (xfsProjectQuotaRow, error) {
	for _, observation := range r {
		if observation.projectID != id {
			continue
		}
		if resource == xfsQuotaBlocks {
			return observation.blocks, observation.err
		}
		if resource == xfsQuotaInodes {
			return observation.inodes, observation.err
		}
	}
	return xfsProjectQuotaRow{}, errors.New("unexpected local quota query")
}

func (r testProjectReports) measure(t *testing.T, layout migrationLayout) (receivedVolumeFit, error) {
	t.Helper()
	projects := make(map[managedVolumeName]uint32, len(r))
	for name, project := range r {
		projects[name] = project.projectID
	}
	return layout.measureReceived(t.Context(), projects, r)
}

func fitReadings(t *testing.T, layout migrationLayout) testProjectReports {
	t.Helper()
	readings := make(map[managedVolumeName]migrationProjectUsage)
	var id uint32 = 21
	for _, v := range layout.volumes() {
		id++
		blocks, err := parseXfsReportRow(fmt.Sprintf("#%d %d 0 %d", id, v.bookedDiskBytes/xfsBlockBytes, v.bookedDiskBytes/xfsBlockBytes), id, xfsQuotaBlocks)
		require.NoError(t, err)
		inodes, err := parseXfsReportRow(fmt.Sprintf("#%d %d 0 %d", id, v.bookedInodes, v.bookedInodes), id, xfsQuotaInodes)
		require.NoError(t, err)
		readings[v.retainedInstanceName] = migrationProjectUsage{projectID: id, blocks: blocks, inodes: inodes}
	}
	return readings
}

func TestMigrationFitEveryInstanceOnBothHosts(t *testing.T) {
	for _, size := range []int64{30, 120, 240} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			f := migrationFitCase(t)
			f.profiles[0].DiskMB = size * 1024
			layout := f.plan(t)
			require.Len(t, layout.volumes(), 2, "a disk SKU with no declared VOLUME carries no data")
			expected := slices.Clone(f.source.RetainedVolumeNames)
			slices.Reverse(expected)
			var reads []string
			stopped, err := layout.measureStopped(t.Context(), func(_ context.Context, name string) (int64, error) {
				reads = append(reads, name)
				if len(reads) == 1 {
					return 12 * migrationGiB, nil
				}
				return size * migrationGiB, nil
			})
			require.NoError(t, err)
			require.Equal(t, expected, reads)
			copied, err := fitReadings(t, layout).measure(t, layout)
			require.NoError(t, err)
			require.NotZero(t, copied)
			require.Equal(t, stopped.stoppedLayout, copied.receivedLayout)
		})
	}
}

func TestMigrationFitRejectsAmbiguousLayout(t *testing.T) {
	for name, change := range map[string]func(*fitCase){
		"active only":      func(f *fitCase) { f.source.Status = shared.RetentionStatusReaping },
		"no manifest":      func(f *fitCase) { f.source.StackManifest = nil },
		"missing profile":  func(f *fitCase) { f.source.ResourceProfiles = nil },
		"unrelated target": func(f *fitCase) { f.profiles[0].SKU = "other" },
		"missing image":    func(f *fitCase) { delete(f.images.services, "web") },
		"wrong image":      func(f *fitCase) { f.images.services["db"] = f.images.services["web"] },
		"missing instance": func(f *fitCase) { f.source.RetainedVolumeNames = f.source.RetainedVolumeNames[:1] },
		"foreign instance": func(f *fitCase) { f.source.RetainedVolumeNames[1] = "../escape" },
		"duplicates":       func(f *fitCase) { f.source.RetainedVolumeNames[1] = f.source.RetainedVolumeNames[0] },
		"unexpected scratch": func(f *fitCase) {
			f.source.RetainedVolumeNames = append(f.source.RetainedVolumeNames, retainedName(canonicalVolumeName(f.source.OriginalLeaseUUID, "web", 0)))
		},
		"duplicate service":  func(f *fitCase) { f.target[1].ServiceName = "web" },
		"quantity":           func(f *fitCase) { f.target[1].Quantity++ },
		"excess quantity":    func(f *fitCase) { f.source.Items[0].Quantity = math.MaxInt },
		"cap overflow":       func(f *fitCase) { f.profiles[0].DiskMB = math.MaxInt64/bytesPerMiB + 1 },
		"durable to scratch": func(f *fitCase) { f.profiles[0].DiskMB = 0; f.profiles[0].ScratchDiskMB = 240 * 1024 },
	} {
		t.Run(name, func(t *testing.T) {
			f := migrationFitCase(t)
			change(&f)
			layout, _, err := planMigrationVolumes(f.source, f.images, f.target, f.sizing())
			require.Error(t, err)
			if name == "durable to scratch" {
				require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
			}
			require.Zero(t, layout)
			_, err = layout.measureStopped(t.Context(), func(context.Context, string) (int64, error) {
				t.Fatal("invalid plan attempted a volume lookup")
				return 0, nil
			})
			require.Error(t, err)
		})
	}
}

func TestMigrationFitSecondInstanceRefusal(t *testing.T) {
	layout := migrationFitCase(t).plan(t)
	for _, test := range []struct {
		name    string
		usage   int64
		failure error
	}{
		{"one byte over", 30*migrationGiB + 1, nil},
		{"negative", -1, nil},
		{"unmeasurable", 0, errors.New("/host/private/mount")},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			fit, err := layout.measureStopped(t.Context(), func(context.Context, string) (int64, error) {
				calls++
				if calls == 1 {
					return 12 * migrationGiB, nil
				}
				return test.usage, test.failure
			})
			require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
			require.NotContains(t, err.Error(), "/host")
			require.Equal(t, 2, calls)
			require.Zero(t, fit)
		})
	}
}

func TestMigrationFitRejectsDestinationMismatch(t *testing.T) {
	layout := migrationFitCase(t).plan(t)
	for name, tamper := range map[string]func(*migrationProjectUsage){
		"measurement failure":  func(u *migrationProjectUsage) { u.err = errors.New("/host/private/mount") },
		"expanded":             func(u *migrationProjectUsage) { u.blocks.used++ },
		"inode exhaustion":     func(u *migrationProjectUsage) { u.inodes.used++ },
		"wrong block units":    func(u *migrationProjectUsage) { u.blocks = u.inodes },
		"wrong block project":  func(u *migrationProjectUsage) { u.blocks.projID++ },
		"unbounded blocks":     func(u *migrationProjectUsage) { u.blocks.hard = 0 },
		"low block limit":      func(u *migrationProjectUsage) { u.blocks.hard-- },
		"high inode limit":     func(u *migrationProjectUsage) { u.inodes.hard++ },
		"missing inode limits": func(u *migrationProjectUsage) { u.inodes.limitsKnown = false },
		"missing limits":       func(u *migrationProjectUsage) { u.blocks.limitsKnown = false },
		"unbounded":            func(u *migrationProjectUsage) { u.inodes.hard = 0 },
		"quota too high":       func(u *migrationProjectUsage) { u.blocks.hard++ },
		"wrong units":          func(u *migrationProjectUsage) { u.inodes = u.blocks },
		"wrong project":        func(u *migrationProjectUsage) { u.inodes.projID++ },
		"zero project":         func(u *migrationProjectUsage) { u.projectID = 0 },
		"missing row":          func(u *migrationProjectUsage) { u.inodes = xfsProjectQuotaRow{} },
		"overflow":             func(u *migrationProjectUsage) { u.blocks.used = 1 << 54 },
	} {
		t.Run(name, func(t *testing.T) {
			readings := fitReadings(t, layout)
			key := layout.volumes()[1].retainedInstanceName
			last := readings[key]
			tamper(&last)
			readings[key] = last
			fit, err := readings.measure(t, layout)
			require.Error(t, err)
			require.NotContains(t, err.Error(), "/host")
			switch name {
			case "expanded", "inode exhaustion":
				require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
			case "zero project":
				require.NotErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
			default:
				require.ErrorIs(t, err, backend.ErrInvalidState)
			}
			require.Zero(t, fit)
		})
	}
	readings := fitReadings(t, layout)
	a, b := layout.volumes()[0].retainedInstanceName, layout.volumes()[1].retainedInstanceName
	readings[b] = readings[a]
	_, err := readings.measure(t, layout)
	require.Error(t, err)
	delete(readings, b)
	_, err = readings.measure(t, layout)
	require.Error(t, err)
}

func TestMigrationFitBoundToLayout(t *testing.T) {
	f := migrationFitCase(t)
	initial := f.plan(t)
	stopped, err := initial.measureStopped(t.Context(), func(context.Context, string) (int64, error) { return 0, nil })
	require.NoError(t, err)
	slices.Reverse(f.source.RetainedVolumeNames)
	require.Equal(t, initial.layoutDigest, f.plan(t).layoutDigest)
	for _, change := range []func(*fitCase){
		func(f *fitCase) { f.source.Generation++ },
		func(f *fitCase) { f.source.Partition = "other" },
		func(f *fitCase) { f.source.ProviderUUID = "77777777-7777-4777-8777-777777777777" },
		func(f *fitCase) {
			f.source.OriginalLeaseUUID = "88888888-8888-4888-8888-888888888888"
			for i := range f.source.RetainedVolumeNames {
				f.source.RetainedVolumeNames[i] = retainedName(canonicalVolumeName(f.source.OriginalLeaseUUID, "db", i))
			}
		},
		func(f *fitCase) { f.source.Tenant = "another" },
		func(f *fitCase) { f.profiles[0].DiskMB++ },
		func(f *fitCase) { f.source.ResourceProfiles[0].CPUCores++ },
		func(f *fitCase) { f.source.StackManifest.Services["db"].User = "123" },
		func(f *fitCase) { slices.Reverse(f.target) },
	} {
		next := migrationFitCase(t)
		change(&next)
		changed := next.plan(t)
		result, err := fitReadings(t, changed).measure(t, changed)
		require.NoError(t, err)
		require.NotEqual(t, stopped.stoppedLayout, result.receivedLayout)
	}
}

func TestMigrationFitCancellationCannotCompleteLastRead(t *testing.T) {
	layout := migrationFitCase(t).plan(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	count := 0
	fit, err := layout.measureStopped(ctx, func(context.Context, string) (int64, error) {
		count++
		if count == len(layout.volumes()) {
			cancel()
		}
		return 0, nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, fit)
	require.Equal(t, len(layout.volumes()), count)
}

type countingQuotaReader struct{ calls int }

func (r *countingQuotaReader) readProjectQuotaRow(context.Context, uint32, xfsQuotaResource) (xfsProjectQuotaRow, error) {
	r.calls++
	return xfsProjectQuotaRow{}, errors.New("unexpected quota query")
}

func TestMigrationFitRequiresUnambiguousProjectMapBeforeReads(t *testing.T) {
	layout := migrationFitCase(t).plan(t)
	projects := map[managedVolumeName]uint32{
		layout.volumes()[0].retainedInstanceName: 1, layout.volumes()[1].retainedInstanceName: 1,
	}
	reader := &countingQuotaReader{}
	result, err := layout.measureReceived(t.Context(), projects, reader)
	require.Error(t, err)
	require.Zero(t, result)
	require.Zero(t, reader.calls)
}

func TestMigrationFitCarriesOnlyDeclaredDurableBindings(t *testing.T) {
	f := migrationFitCase(t)
	base := f.plan(t)
	for _, v := range base.volumes() {
		require.Equal(t, []string{"config", "data"}, v.durableBindings.Targets())
		require.Equal(t, []string{"config", "data"}, v.durableBindings.Roots())
	}
	for _, path := range []string{"/.fred-project-id", "/.fred-project-id/sub", "/data/.fred-project-id", "/data/_wp"} {
		t.Run(path, func(t *testing.T) {
			cli := &mockDockerClient{InspectImageFn: func(context.Context, string) (*ImageInfo, error) {
				return &ImageInfo{Volumes: map[string]struct{}{path: {}}}, nil
			}}
			img, err := cli.AdmitImage(t.Context(), "db:1")
			require.NoError(t, err)
			f.images.services["db"] = admittedImageSetup{image: img}
			layout, _, err := planMigrationVolumes(f.source, f.images, f.target, f.sizing())
			if strings.HasPrefix(path, "/.fred-project-id") {
				require.ErrorIs(t, err, backend.ErrInvalidState)
				require.Zero(t, layout)
				_, err = layout.measureStopped(t.Context(), func(context.Context, string) (int64, error) {
					t.Fatal("invalid root triggered a volume lookup")
					return 0, nil
				})
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.NotEqual(t, base.layoutDigest, layout.layoutDigest)
			for _, v := range layout.volumes() {
				require.Equal(t, []string{"data"}, v.durableBindings.Roots())
				require.Equal(t, []string{path[1:]}, v.durableBindings.Targets())
			}
		})
	}
}

func TestMigrationFitResolverUsesCanonicalSKUsAcrossServiceOrder(t *testing.T) {
	f := migrationFitCase(t)
	f.target[0].SKU = "web-tier"
	cfg := validConfig()
	cfg.MinAvgFileBytes = 4096
	cfg.SKUProfiles["web-tier"] = SKUProfile{CPUCores: 0.25, MemoryMB: 128, DiskMB: 64}
	cfg.SKUProfiles["new"] = SKUProfile{CPUCores: 1, MemoryMB: 1024, DiskMB: 30 * 1024}
	resolve := cfg.MigrationSizingResolver()
	for range 2 {
		// With web first, target item zero has the last canonical profile.
		// Reversing the items must not change either database project's limits.
		booked, err := resolve(f.target)
		require.NoError(t, err)
		require.Len(t, booked.Profiles, 2)
		require.Equal(t, "new", booked.Profiles[0].SKU)
		require.Equal(t, "web-tier", booked.Profiles[1].SKU)
		require.NotEqual(t, booked.InodesPerSKU[0], booked.InodesPerSKU[1])
		plan, _, err := planMigrationVolumes(f.source, f.images, f.target, booked)
		require.NoError(t, err)
		require.Len(t, plan.volumes(), 2)
		readings := fitReadings(t, plan)
		require.Len(t, readings, 2)
		for _, name := range f.source.RetainedVolumeNames {
			n, err := parseManagedVolumeName(name)
			require.NoError(t, err)
			require.Contains(t, readings, n)
			require.Equal(t, int64(30*migrationGiB/xfsBlockBytes), readings[n].blocks.hard)
			require.Equal(t, int64(30*migrationGiB/4096), readings[n].inodes.hard)
		}
		_, err = readings.measure(t, plan)
		require.NoError(t, err)
		slices.Reverse(f.target)
	}
}

func TestMigrationFitUsesBookedInodeLimitsBySKU(t *testing.T) {
	f := migrationFitCase(t)
	f.target[0].SKU = "aux"
	f.profiles = append([]shared.SKUResourceSnapshot{{SKU: "aux", DiskMB: 64, MemoryMB: 128, CPUCores: 0.25}}, f.profiles...)
	booked := f.sizing()
	booked.InodesPerSKU = []int64{inodeHardFloor, 987654}
	plan, _, err := planMigrationVolumes(f.source, f.images, f.target, booked)
	require.NoError(t, err)
	require.Len(t, plan.volumes(), 2)
	for _, v := range plan.volumes() {
		require.Equal(t, "db", v.durableService)
		require.Equal(t, int64(987654), v.bookedInodes)
		require.Equal(t, int64(30*migrationGiB), v.bookedDiskBytes)
	}
	stopped, err := plan.measureStopped(t.Context(), func(context.Context, string) (int64, error) { return 12 * migrationGiB, nil })
	require.NoError(t, err)
	readings := fitReadings(t, plan)
	received, err := readings.measure(t, plan)
	require.NoError(t, err)
	require.Equal(t, stopped.stoppedLayout, received.receivedLayout)
	// Changing the source slice after planning cannot change an issued
	// measurement or the limits on an already selected instance.
	booked.InodesPerSKU[1]++
	require.Equal(t, int64(987654), plan.volumes()[0].bookedInodes)
	changed, _, err := planMigrationVolumes(f.source, f.images, f.target, booked)
	require.NoError(t, err)
	require.NotEqual(t, plan.layoutDigest, changed.layoutDigest)
	received, err = fitReadings(t, changed).measure(t, changed)
	require.NoError(t, err)
	require.NotEqual(t, stopped.stoppedLayout, received.receivedLayout)
	_, err = fitReadings(t, changed).measure(t, plan)
	require.ErrorIs(t, err, backend.ErrInvalidState)
	// The disk-only service with no declared volume remains in the
	// booking, so even its changed inode limit must change the digest.
	booked.InodesPerSKU = []int64{inodeHardFloor + 1, 987654}
	changed, _, err = planMigrationVolumes(f.source, f.images, f.target, booked)
	require.NoError(t, err)
	require.NotEqual(t, plan.layoutDigest, changed.layoutDigest)
	for _, invalid := range [][]int64{nil, {1}, {1, 2, 3}, {1, -1}, {0, 1234}} {
		booked.InodesPerSKU = invalid
		bad, _, err := planMigrationVolumes(f.source, f.images, f.target, booked)
		require.ErrorIs(t, err, backend.ErrValidation)
		require.Zero(t, bad)
	}
}

func TestMigrationFitVolumesCannotChangeThePlan(t *testing.T) {
	f := migrationFitCase(t)
	layout := f.plan(t)
	want := layout.volumes()
	changed := layout.volumes()
	changed[1] = changed[0]
	changed[0].bookedDiskBytes = math.MaxInt64
	changed[0].bookedInodes = math.MaxInt64
	clear(f.source.RetainedVolumeNames)
	clear(f.profiles)
	clear(f.target)
	require.Equal(t, want, layout.volumes())
	calls := 0
	fit, err := layout.measureStopped(t.Context(), func(context.Context, string) (int64, error) {
		clear(layout.volumes())
		calls++
		if calls == 2 {
			return 30*migrationGiB + 1, nil
		}
		return 0, nil
	})
	require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
	require.Zero(t, fit)
	require.Equal(t, 2, calls)
}

func TestMigrationFitDigestIncludesImage(t *testing.T) {
	f := migrationFitCase(t)
	initial := f.plan(t)
	for _, info := range []ImageInfo{
		{ID: fixtureImageID("db:2"), Volumes: map[string]struct{}{"/data": {}, "/config": {}}},
		{ID: fixtureImageID("db:1"), Volumes: map[string]struct{}{"/data": {}}},
	} {
		client := &mockDockerClient{InspectImageFn: func(context.Context, string) (*ImageInfo, error) { return &info, nil }}
		image, err := client.AdmitImage(t.Context(), "db:1")
		require.NoError(t, err)
		f.images.services["db"] = admittedImageSetup{image: image}
		require.NotEqual(t, initial.layoutDigest, f.plan(t).layoutDigest)
	}
}

func TestMigrationFitSourceFailuresOutsideDemotion(t *testing.T) {
	for _, size := range []int64{120, 240} {
		f := migrationFitCase(t)
		f.profiles[0].DiskMB = size * 1024
		fit, err := f.plan(t).measureStopped(t.Context(), func(context.Context, string) (int64, error) {
			return -1, errors.New("/host/path")
		})
		require.Zero(t, fit)
		require.ErrorIs(t, err, backend.ErrInvalidState)
		require.NotContains(t, err.Error(), "/host")
	}
}

type observingQuotaReader struct {
	reports testProjectReports
	observe func(uint32, xfsQuotaResource)
}

func (r observingQuotaReader) readProjectQuotaRow(ctx context.Context, id uint32, resource xfsQuotaResource) (xfsProjectQuotaRow, error) {
	r.observe(id, resource)
	return r.reports.readProjectQuotaRow(ctx, id, resource)
}

func TestMigrationFitIndependentLocalChecks(t *testing.T) {
	layout := migrationFitCase(t).plan(t)
	readings := fitReadings(t, layout)
	volumes := layout.volumes()
	first, last := volumes[0].retainedInstanceName, volumes[1].retainedInstanceName
	for _, interrupt := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		projects := map[managedVolumeName]uint32{first: readings[first].projectID, last: readings[last].projectID}
		var ids []uint32
		reader := observingQuotaReader{reports: readings, observe: func(id uint32, kind xfsQuotaResource) {
			ids = append(ids, id)
			// Mutate the caller's map after validation during the first
			// read. Both reports for each instance must still name its
			// own distinct project.
			projects[last] = projects[first]
			if interrupt && id == readings[last].projectID && kind == xfsQuotaInodes {
				cancel()
			}
		}}
		received, err := layout.measureReceived(ctx, projects, reader)
		cancel()
		require.Equal(t, []uint32{22, 22, 23, 23}, ids)
		if interrupt {
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, received)
		} else {
			require.NoError(t, err)
			require.Equal(t, layout.layoutDigest, received.receivedLayout)
		}
	}
}

// A mixed transfer can include a service with no retained disk but a
// newly durable target. Its paths and byte cap must be usable on B.
// It contributes no retained member for A to measure or export.
func TestMigrationFitPromotedProject(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		diskMB     int64
		want       error
	}{
		{"ordinary", "/cache", 1024, nil},
		{"largest", "/cache", math.MaxInt64 / bytesPerMiB, nil},
		{"overflow", "/cache", math.MaxInt64/bytesPerMiB + 1, backend.ErrValidation},
		{"reserved", "/.fred-project-id", 1024, backend.ErrInvalidState},
		{"long", "/" + strings.Repeat("a", 256), 1024, backend.ErrInvalidState},
		{"scratch", "/.fred-project-id", 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := migrationFitCase(t)
			f.source.Items[1].SKU = "scratch"
			f.source.ResourceProfiles = append(f.source.ResourceProfiles, shared.SKUResourceSnapshot{
				SKU: "scratch", MemoryMB: 512, CPUCores: 1, ScratchDiskMB: 256,
			})
			f.target[0].SKU = "web"
			profile := shared.SKUResourceSnapshot{SKU: "web", MemoryMB: 512, CPUCores: 1, DiskMB: tc.diskMB}
			if tc.diskMB == 0 {
				profile.ScratchDiskMB = 256
			}
			f.profiles = append(f.profiles, profile)
			cli := &mockDockerClient{InspectImageFn: func(context.Context, string) (*ImageInfo, error) {
				return &ImageInfo{Volumes: map[string]struct{}{tc.path: {}}}, nil
			}}
			img, err := cli.AdmitImage(t.Context(), "web:1")
			require.NoError(t, err)
			f.images.services["web"] = admittedImageSetup{image: img}
			layout, desc, err := planMigrationVolumes(f.source, f.images, f.target, f.sizing())
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
				require.ErrorContains(t, err, "service \"web\"")
				require.Zero(t, layout)
				require.Zero(t, desc)
				return
			}
			require.NoError(t, err)
			require.Equal(t, desc.Digest(), layout.layoutDigest)
			require.Len(t, layout.volumes(), 2)
			for _, volume := range layout.volumes() {
				require.Equal(t, "db", volume.durableService)
				require.Equal(t, int64(30*migrationGiB), volume.bookedDiskBytes)
			}
		})
	}
}
