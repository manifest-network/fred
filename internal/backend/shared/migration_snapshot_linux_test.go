package shared

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
	"github.com/manifest-network/fred/internal/backend/shared/transfertest"
	"github.com/manifest-network/fred/internal/migration"
)

type snapshotFixture struct {
	*receivedFixture
	seal   PrivateImportSeal
	layout TransferLayout
	hash   string
	live   migration.RunningDestinationRequest
	bound  BoundDestination
}

const legacyReservation = -2

func snapshotInput(t *testing.T, b *destinationFixture, intent *migration.Intent, target *migration.Target, generation, spare int, diskless *LayoutImage) (TransferLayout, string) {
	t.Helper()
	q, err := b.store.QuoteDestination(target.Items)
	require.NoError(t, err)
	row := RetentionEntry{
		OriginalLeaseUUID: intent.SourceLease, Tenant: intent.Tenant, ProviderUUID: intent.ProviderUUID,
		Partition: "east", Generation: generation, CallbackURL: "https://source.invalid/never-reuse",
		Items:            []backend.LeaseItem{{ServiceName: "app", SKU: "old", Quantity: 1}, {ServiceName: "db", SKU: "old", Quantity: 2}},
		ResourceProfiles: []SKUResourceSnapshot{{SKU: "old", DiskMB: 120 * 1024, MemoryMB: 2048, CPUCores: 2}},
		StackManifest: &manifest.StackManifest{Services: map[string]*manifest.Manifest{
			"app": {Image: "app:2"}, "db": {Image: "db:3"},
		}},
	}
	images := []LayoutImage{{ID: "app-image"}, {ID: "db-image", Paths: []string{"/data"}}}
	if diskless != nil {
		row.Items[0].SKU = "scratch"
		scratch := row.ResourceProfiles[0]
		scratch.SKU, scratch.DiskMB, scratch.ScratchDiskMB = "scratch", 0, 256
		row.ResourceProfiles = append(row.ResourceProfiles, scratch)
		images[0] = *diskless
	}
	profiles, err := json.Marshal(row.ResourceProfiles)
	require.NoError(t, err)
	target.SourceProfilesSHA256 = sourceDigest(profiles)
	layout, err := DescribeTransferLayout(row, images, target.Items, q.Sizing)
	require.NoError(t, err)
	data, err := json.Marshal(row.StackManifest)
	require.NoError(t, err)
	target.LayoutBytes = layout.EncodedBytes() + spare
	if spare == legacyReservation {
		target.LayoutBytes = 0
	}
	intent.IntentSHA256, err = target.Digest()
	require.NoError(t, err)
	// No caller-owned bytes can alter the detached description.
	row.StackManifest.Services["db"].Image = "lost:1"
	images[1].Paths[0] = "/later"
	row.ResourceProfiles[0].CPUCores++
	require.NotContains(t, layout.layoutBody, row.CallbackURL)
	return layout, sourceDigest(data)
}

func sealedSnapshotFixture(t *testing.T, running bool, spare int) *snapshotFixture {
	t.Helper()
	return sealSnapshotWith(t, running, spare, snapshotVariant{})
}

type snapshotVariant struct {
	// Change the source before computing its profile and layout commitments.
	diskless   *LayoutImage
	promoteApp bool
	// Corrupt only the booked layout while preserving valid source facts.
	alter func(*transferLayoutV2)
}

func sealSnapshotWith(t *testing.T, running bool, spare int, variant snapshotVariant) *snapshotFixture {
	t.Helper()
	cfg := testDestinationConfig()
	if variant.promoteApp {
		resolve := cfg.Resolve
		cfg.Resolve = func(items []backend.LeaseItem) (DestinationSizing, error) {
			sizing, err := resolve(items)
			if err != nil {
				return DestinationSizing{}, err
			}
			app := &sizing.Profiles[1]
			app.DiskMB, app.ScratchDiskMB = app.ScratchDiskMB, 0
			return sizing, nil
		}
		cfg.RecoveryDiskMB += 64
	}
	a, b := newRunningFixture(t, oneRunningSlot()), newDestinationFixture(t, cfg)
	f := &snapshotFixture{receivedFixture: &receivedFixture{a: a, b: b}}
	id := a.stores.storage.ID().String()
	var err error
	if running {
		req := b.liveRequest(t)
		req.Origin.Source.Intent.Source.StorageID = id
		f.layout, f.hash = snapshotInput(t, b, &req.Origin.Source.Intent, &req.Target, destinationStopForTest(req, 1).Generation, spare, variant.diskless)
		f.live = req
		hold, _ := b.liveCommands(t, req)
		waiting, err := b.store.ReserveRunningDestination(hold)
		require.NoError(t, err)
		stop := destinationStopForTest(req, waiting.Fence())
		f.bound, err = b.store.BindRunningDestination(waiting, b.bind(t, stop))
		require.NoError(t, err)
		protected, err := stop.Protected()
		require.NoError(t, err)
		f.scope = transferExample(protected, waiting.Fence())
	} else {
		req := b.request(t)
		req.Source.Intent.Source.StorageID = id
		f.layout, f.hash = snapshotInput(t, b, &req.Source.Intent, &req.Target, req.Source.Generation+1, spare, variant.diskless)
		f.retained = req
		hold, _ := b.commands(t, req)
		f.receipt, err = b.store.ReserveDestination(hold)
		require.NoError(t, err)
		protected, err := req.Source.Protected(5, strings.Repeat("b", 64))
		require.NoError(t, err)
		f.scope = transferExample(protected, f.receipt.Fence())
	}
	if variant.alter != nil {
		var l transferLayoutV2
		require.NoError(t, json.Unmarshal([]byte(f.layout.layoutBody), &l))
		variant.alter(&l)
		body, err := json.Marshal(l)
		require.NoError(t, err)
		f.layout = TransferLayout{layoutBody: string(body)}
	}
	f.scope.LayoutSHA256 = sourceDigest([]byte(f.layout.layoutBody))
	for i := range 2 {
		if i > 0 {
			f.scope.Epoch++
			f.scope.Volume++
		}
		if running {
			peers := transfertest.Link(t, f.scope.Source.Intent, a.stores.retentions.migrationAuthority, b.store.migrationAuthority)
			_, in := peers.Connect(t, t.Context(), a.export(t, f.scope), b.receive(t, f.scope))
			_, err = b.store.AdmitBoundImport(f.bound, in)
			require.NoError(t, err)
			require.NoError(t, f.edit(func(r *destinationRecord) {
				r.importCheckpoint.Phase = workerClaimed
				r.importCheckpoint.DomainSHA256 = strings.Repeat("1", 64)
			}))
			require.NoError(t, f.edit(func(r *destinationRecord) { r.importCheckpoint.Phase = workerDirty }))
		} else {
			f.dirty(t)
		}
		f.submit(t)
	}
	var first RecordedImport
	if running {
		first, err = b.store.RecordedBoundImport(t.Context(), f.bound, 1)
	} else {
		first, err = b.store.RecordedRetainedImport(t.Context(), f.receipt, 1)
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	f.seal, err = b.store.SealRecordedSet(ctx, first.ReaderOn(worker.Domain{}, worker.Device{}), &testSealStorage{t: t, f: f.receivedFixture})
	require.NoError(t, err)
	return f
}

// Reopen with the standard resolver even for promoted fixtures. Recovery
// must honor the booked limits if the operator has changed current sizing.
func (f *snapshotFixture) recoverSeal(t *testing.T) PrivateImportSeal {
	t.Helper()
	if f.bound == (BoundDestination{}) {
		f.reopen(t)
		v, err := f.b.store.RetainedImportSeal(t.Context(), f.receipt)
		require.NoError(t, err)
		return v
	}
	f.b.reopen(t, testDestinationConfig())
	hold, _ := f.b.liveCommands(t, f.live)
	waiting, err := f.b.store.ReserveRunningDestination(hold)
	require.NoError(t, err)
	f.bound, err = f.b.store.BindRunningDestination(waiting, f.b.bind(t, f.bound.boundCohort))
	require.NoError(t, err)
	seal, err := f.b.store.BoundImportSeal(t.Context(), f.bound)
	require.NoError(t, err)
	return seal
}

func disklessApp() snapshotVariant {
	// Both the marker name and long component must remain legal Docker
	// declarations here. No XFS member is issued for the scratch service.
	return snapshotVariant{diskless: &LayoutImage{ID: "app-image", Paths: []string{
		"/.fred-project-id", "/" + strings.Repeat("a", 256), "/tmp/log",
	}}}
}

func TestImportSnapshotLocalRecovery(t *testing.T) {
	for _, tc := range []struct {
		name    string
		live    bool
		spare   int
		variant snapshotVariant
	}{
		{name: "retained"},
		{name: "running", live: true},
		{name: "running-spare", live: true, spare: 128},
		{name: "retained-diskless", variant: disklessApp()},
		{name: "running-diskless", live: true, variant: disklessApp()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := sealSnapshotWith(t, tc.live, tc.spare, tc.variant)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			s := f.b.store
			none, err := s.ReadImportSnapshot(ctx, f.seal)
			require.ErrorIs(t, err, ErrImportSnapshotAbsent)
			require.Zero(t, none)
			require.Empty(t, none.ManifestSHA256(f.scope))
			require.False(t, none.ReplaysSeal(PrivateImportSeal{}))
			charge := f.b.pool.destinations.total
			budget := f.b.pool.destinations.budget.bytes
			// No aggregate journal room remains to fund another byte.
			f.b.pool.destinations.budget.limits.maxTotalBytes = budget
			before, seq := f.readerState(t)
			got, err := s.SaveImportSnapshot(ctx, f.seal, f.layout)
			require.NoError(t, err)
			require.Equal(t, f.hash, got.ManifestSHA256(f.scope))
			require.True(t, got.MatchesSealedBooking(f.seal))
			require.False(t, got.MatchesSealedBooking(PrivateImportSeal{}))
			checkTerminalTransfer(t, f.scope, func(v migration.Transfer) bool {
				return got.ManifestSHA256(v) != ""
			})
			require.NotEqual(t, f.scope.LayoutSHA256, got.ManifestSHA256(f.scope))
			require.False(t, got.ReplaysSeal(f.seal))
			after, now := f.readerState(t)
			require.Equal(t, seq, now)
			require.Equal(t, destinationFrozen, after.Phase)
			require.Equal(t, before.Received, after.Received)
			require.Equal(t, before.Booking, after.Booking)
			require.NotEqual(t, before.importCheckpoint.Checksum, after.importCheckpoint.Checksum)
			before.importCheckpoint.Checksum = after.importCheckpoint.Checksum
			require.Equal(t, before.importCheckpoint, after.importCheckpoint)
			data, err := json.Marshal(after.FrozenLayout)
			require.NoError(t, err)
			require.Equal(t, f.layout.layoutBody, string(data))
			require.Equal(t, budget, f.b.pool.destinations.budget.bytes)
			require.Equal(t, charge, f.b.pool.destinations.total)
			f.expectRefusal(t, func() error { _, err := s.SaveImportSnapshot(ctx, f.seal, f.layout); return err })
			_, err = s.ReadImportSnapshot(ctx, f.seal)
			require.ErrorIs(t, err, ErrTransferConflict)
			require.NoError(t, f.a.stores.retentions.Close())
			current := f.recoverSeal(t)
			s = f.b.store
			_, err = s.ReadImportSnapshot(ctx, got.snapshotSeal)
			require.ErrorIs(t, err, ErrTransferConflict)
			local, err := s.ReadImportSnapshot(ctx, current)
			require.NoError(t, err)
			require.Equal(t, f.hash, local.ManifestSHA256(f.scope))
			checkpoint := f.b.snapshot(t)
			replay, err := s.SaveImportSnapshot(ctx, current, f.layout)
			require.NoError(t, err)
			require.Equal(t, local, replay)
			require.True(t, replay.ReplaysSeal(current))
			require.False(t, replay.MatchesSealedBooking(got.snapshotSeal))
			require.False(t, got.MatchesSealedBooking(current))
			require.False(t, replay.ReplaysSeal(got.snapshotSeal))
			require.Equal(t, checkpoint, f.b.snapshot(t))
			require.Equal(t, budget, f.b.pool.destinations.budget.bytes)
			require.Equal(t, charge, f.b.pool.destinations.total)
			if tc.live {
				_, abort := f.b.liveCommands(t, f.live)
				f.expectRefusal(t, func() error { return s.AbortRunningDestination(abort) })
				_, err = s.RecordedBoundImport(ctx, f.bound, 1)
			} else {
				f.denyRefund(t)
				_, err = s.RecordedRetainedImport(ctx, f.receipt, 1)
			}
			require.ErrorIs(t, err, ErrTransferConflict)
			require.NoError(t, s.Healthy())
		})
	}
}

func TestImportSnapshotContention(t *testing.T) {
	f := sealedSnapshotFixture(t, false, 0)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var group sync.WaitGroup
	var results [2]error
	for i := range results {
		group.Go(func() { _, results[i] = f.b.store.SaveImportSnapshot(ctx, f.seal, f.layout) })
	}
	group.Wait()
	if results[0] == nil {
		require.ErrorIs(t, results[1], ErrTransferConflict)
	} else {
		require.ErrorIs(t, results[0], ErrTransferConflict)
		require.NoError(t, results[1])
	}
	current, err := f.b.store.RetainedImportSeal(ctx, f.receipt)
	require.NoError(t, err)
	got, err := f.b.store.ReadImportSnapshot(ctx, current)
	require.NoError(t, err)
	require.Equal(t, f.hash, got.ManifestSHA256(f.scope))
}

func TestImportSnapshotRefusesForeignAndStaleInputs(t *testing.T) {
	f := sealedSnapshotFixture(t, false, 0)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	s := f.b.store
	budget := f.b.pool.destinations.budget
	charge := f.b.pool.destinations.total
	reject := func(t *testing.T, ctx context.Context, v PrivateImportSeal, l TransferLayout) {
		t.Helper()
		f.expectRefusal(t, func() error {
			got, err := s.SaveImportSnapshot(ctx, v, l)
			require.ErrorIs(t, err, ErrTransferConflict)
			require.Zero(t, got)
			return err
		})
	}
	reject(t, t.Context(), f.seal, f.layout)
	reject(t, ctx, PrivateImportSeal{}, f.layout)
	reject(t, ctx, f.seal, TransferLayout{})
	for _, edit := range []func(*PrivateImportSeal){
		func(v *PrivateImportSeal) { v.sealStore = f.a.stores.retentions },
		func(v *PrivateImportSeal) { v.sealFence++ },
		func(v *PrivateImportSeal) { v.sealKey = strings.Repeat("a", 64) },
		func(v *PrivateImportSeal) { v.sealCheckpoint = strings.Repeat("1", 64) },
	} {
		seal := f.seal
		edit(&seal)
		reject(t, ctx, seal, f.layout)
		got, err := s.ReadImportSnapshot(ctx, seal)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, got)
	}
	raw := f.layout.layoutBody
	for name, changed := range map[string]string{
		"manifest":   strings.Replace(raw, "db:3", "db:4", 1),
		"image":      strings.Replace(raw, "app-image", "new-image", 1),
		"target":     strings.Replace(raw, "large", "small", 1),
		"mount":      strings.Replace(raw, "/data", "/logs", 1),
		"duplicate":  `{"Version":2,` + raw[1:],
		"unknown":    `{"ignored":0,` + raw[1:],
		"whitespace": " " + raw,
		"malformed":  raw[:len(raw)-1],
	} {
		t.Run(name, func(t *testing.T) {
			require.NotEqual(t, raw, changed)
			reject(t, ctx, f.seal, TransferLayout{layoutBody: changed})
		})
	}
	require.Equal(t, budget, f.b.pool.destinations.budget)
	require.Equal(t, charge, f.b.pool.destinations.total)
	f.denyRefund(t)
}

func TestImportSnapshotRefusesUnpaidBytes(t *testing.T) {
	for _, running := range []bool{false, true} {
		for _, limit := range []int{legacyReservation, -1} {
			f := sealedSnapshotFixture(t, running, limit)
			f.requireSnapshotRefused(t)
		}
	}
}

func TestImportSnapshotRefusesMatchingInvalidLayout(t *testing.T) {
	// Both bodies are canonical, fit the booking and match every member.
	// A root path fails image admission. The XFS marker passes that check
	// but cannot be bound under a durable volume.
	for _, origin := range []struct {
		name    string
		running bool
	}{{"retained", false}, {"bound", true}} {
		for _, tc := range []struct {
			name, path string
			imageOK    bool
		}{
			{"image-root", "/", false},
			{"project-marker", "/.fred-project-id", true},
		} {
			t.Run(origin.name+"/"+tc.name, func(t *testing.T) {
				bad := snapshotVariant{alter: func(l *transferLayoutV2) {
					l.Images[1].Paths = []string{tc.path}
					require.Equal(t, tc.imageOK, l.completeDescription())
					require.False(t, l.matchesMembers(2))
				}}
				f := sealSnapshotWith(t, origin.running, max(0, len(tc.path)-len("/data")), bad)
				before, _ := f.readerState(t)
				require.Equal(t, sourceDigest([]byte(f.layout.layoutBody)), before.Booking.ImportSet.LayoutSHA256)
				require.GreaterOrEqual(t, before.Booking.Target.LayoutBytes, f.layout.EncodedBytes())
				f.requireSnapshotRefused(t)
			})
		}
	}
}

func (f *snapshotFixture) requireSnapshotRefused(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	budget, charge := f.b.pool.destinations.budget.bytes, f.b.pool.destinations.total
	f.expectRefusal(t, func() error {
		got, err := f.b.store.SaveImportSnapshot(ctx, f.seal, f.layout)
		require.Zero(t, got)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.NotErrorIs(t, err, ErrImportSnapshotUnknown)
		return err
	})
	current := f.recoverSeal(t)
	got, err := f.b.store.ReadImportSnapshot(t.Context(), current)
	require.ErrorIs(t, err, ErrImportSnapshotAbsent)
	require.Zero(t, got)
	require.Equal(t, charge, f.b.pool.destinations.total)
	require.Equal(t, budget, f.b.pool.destinations.budget.bytes)
	if f.bound == (BoundDestination{}) {
		f.denyRefund(t)
	} else {
		_, abort := f.b.liveCommands(t, f.live)
		f.expectRefusal(t, func() error { return f.b.store.AbortRunningDestination(abort) })
	}
}

func TestImportSnapshotReplayCancellation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		running bool
	}{{"retained", false}, {"bound", true}} {
		t.Run(tc.name, func(t *testing.T) {
			running := tc.running
			f := sealedSnapshotFixture(t, running, 0)
			ctx, stop := context.WithTimeout(t.Context(), time.Minute)
			defer stop()
			s := f.b.store
			first, err := s.SaveImportSnapshot(ctx, f.seal, f.layout)
			require.NoError(t, err)
			for at := 1; at <= 5; at++ {
				base, cancel := context.WithCancel(ctx)
				trip := &receiptDeadline{Context: base, cancel: cancel, remaining: at}
				f.expectRefusal(t, func() error {
					got, err := s.SaveImportSnapshot(trip, first.snapshotSeal, f.layout)
					require.Zero(t, got)
					require.ErrorIs(t, err, context.Canceled)
					require.NotErrorIs(t, err, ErrImportSnapshotUnknown)
					return err
				})
				cancel()
			}
			observed, err := s.ReadImportSnapshot(ctx, first.snapshotSeal)
			require.NoError(t, err)
			require.Equal(t, first, observed)

			f.checkClosedReadback(t, ctx, first.snapshotSeal, true)
		})
	}
}

func TestImportSnapshotFirstWriteClosedReadback(t *testing.T) {
	for _, origin := range []struct {
		name    string
		running bool
	}{{"retained", false}, {"bound", true}} {
		t.Run(origin.name, func(t *testing.T) {
			f := sealedSnapshotFixture(t, origin.running, 0)
			ctx, stop := context.WithTimeout(t.Context(), time.Minute)
			defer stop()
			f.checkClosedReadback(t, ctx, f.seal, false)
		})
	}
}

func (f *snapshotFixture) checkClosedReadback(t *testing.T, ctx context.Context, seal PrivateImportSeal, replay bool) {
	t.Helper()
	s := f.b.store
	// The third check runs after the transaction has returned and
	// before opening readback. Never close a store under the pool lock.
	closed := false
	trip := &receiptDeadline{Context: ctx, remaining: 3, cancel: func() {
		require.True(t, f.b.pool.mu.TryLock())
		f.b.pool.mu.Unlock()
		require.NoError(t, s.Close())
		closed = true
	}}
	got, err := s.SaveImportSnapshot(trip, seal, f.layout)
	require.True(t, closed)
	require.ErrorIs(t, err, errDestinationLedgerUnavailable)
	require.NotErrorIs(t, err, ErrTransferConflict)
	require.NotErrorIs(t, err, ErrImportSnapshotAbsent)
	require.NoError(t, ctx.Err())
	require.NotErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	if replay {
		require.NotErrorIs(t, err, ErrImportSnapshotUnknown)
	} else {
		require.ErrorIs(t, err, ErrImportSnapshotUnknown)
	}
	require.Zero(t, got)
	current := f.recoverSeal(t)
	after, err := f.b.store.ReadImportSnapshot(ctx, current)
	require.NoError(t, err)
	require.Equal(t, f.hash, after.ManifestSHA256(f.scope))
}

func TestImportSnapshotCancellation(t *testing.T) {
	// Before entry, at the locked CAS, before readback, after unlocking and
	// at the final observation. The last three can hide a committed result.
	for _, at := range []int{1, 2, 3, 4, 5} {
		f := sealedSnapshotFixture(t, false, 0)
		charge := f.b.pool.destinations.total
		base, cancel := context.WithTimeout(t.Context(), time.Minute)
		ctx := &receiptDeadline{Context: base, cancel: cancel, remaining: at}
		got, err := f.b.store.SaveImportSnapshot(ctx, f.seal, f.layout)
		cancel()
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, at > 2, errors.Is(err, ErrImportSnapshotUnknown))
		require.Zero(t, got)
		seal := f.recoverSeal(t)
		read, err := f.b.store.ReadImportSnapshot(t.Context(), seal)
		if at <= 2 {
			require.ErrorIs(t, err, ErrImportSnapshotAbsent)
			require.Zero(t, read)
		} else {
			require.NoError(t, err)
			require.Equal(t, f.hash, read.ManifestSHA256(f.scope))
		}
		require.Equal(t, charge, f.b.pool.destinations.total)
		f.denyRefund(t)
	}
}

// Corrupt a private journal inside a rolled-back transaction. Even a
// consistent owner checksum cannot replace the signed layout binding.
// For semantic failures also update that binding and the epoch set,
// so those checks must stand on their own.
func TestImportSnapshotRecoveryRejectsDamage(t *testing.T) {
	t.Run("retained", func(t *testing.T) { rejectDamagedSnapshot(t, false) })
	t.Run("running", func(t *testing.T) { rejectDamagedSnapshot(t, true) })
}

func rejectDamagedSnapshot(t *testing.T, running bool) {
	t.Helper()
	f := sealedSnapshotFixture(t, running, 8192)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	s := f.b.store
	_, err := s.SaveImportSnapshot(ctx, f.seal, f.layout)
	require.NoError(t, err)
	for name, corrupt := range map[string]func(*destinationRecord){
		"missing":    func(r *destinationRecord) { r.FrozenLayout = nil },
		"lost-phase": func(r *destinationRecord) { r.Phase = destinationSealed },
		"layout":     func(r *destinationRecord) { r.FrozenLayout.Manifest.Services["db"].Image = "db:4" },
		"version":    func(r *destinationRecord) { r.FrozenLayout.Version++ },
		"provider":   func(r *destinationRecord) { r.FrozenLayout.Provider = f.scope.Source.Intent.SourceLease },
		"lease":      func(r *destinationRecord) { r.FrozenLayout.Lease = f.scope.Source.Intent.ProviderUUID },
		"tenant":     func(r *destinationRecord) { r.FrozenLayout.Tenant = "another" },
		"generation": func(r *destinationRecord) { r.FrozenLayout.Generation++ },
		"manifest":   func(r *destinationRecord) { r.FrozenLayout.Manifest = nil },
		"shape":      func(r *destinationRecord) { r.FrozenLayout.Source[1].Quantity-- },
		"items":      func(r *destinationRecord) { slices.Reverse(r.FrozenLayout.Target) },
		"profile":    func(r *destinationRecord) { r.FrozenLayout.Old[0].DiskMB++ },
		"inode":      func(r *destinationRecord) { r.FrozenLayout.New.InodesPerSKU[0]++ },
		"pricing":    func(r *destinationRecord) { r.FrozenLayout.New.Profiles[0].DiskMB++ },
		"images":     func(r *destinationRecord) { r.FrozenLayout.Images = r.FrozenLayout.Images[:1] },
		"duplicate-source": func(r *destinationRecord) {
			r.FrozenLayout.Source[1].ServiceName = r.FrozenLayout.Source[0].ServiceName
		},
		"bad-manifest": func(r *destinationRecord) { delete(r.FrozenLayout.Manifest.Services, "db") },
		"zero-count":   func(r *destinationRecord) { r.FrozenLayout.Source[0].Quantity = 0 },
		"zero-inodes": func(r *destinationRecord) {
			r.FrozenLayout.New.InodesPerSKU[0] = 0
			r.Booking.Quote.Sizing.InodesPerSKU[0] = 0
			require.False(t, r.FrozenLayout.completeDescription())
		},
		"over-budget": func(r *destinationRecord) {
			body, err := json.Marshal(r.FrozenLayout)
			require.NoError(t, err)
			r.FrozenLayout.Images[1].ID += strings.Repeat("x", r.Booking.Target.LayoutBytes-len(body)+1)
			over, err := json.Marshal(r.FrozenLayout)
			require.NoError(t, err)
			require.Len(t, over, r.Booking.Target.LayoutBytes+1)
			require.True(t, r.FrozenLayout.matchesMembers(r.Received.Durable))
		},
		"unpriced-target": func(r *destinationRecord) {
			row := &r.FrozenLayout.New.Profiles[0]
			row.DiskMB, row.ScratchDiskMB = 0, 0
			r.Booking.Quote.Sizing.Profiles[0] = *row
			require.False(t, r.FrozenLayout.completeDescription())
		},
		"ephemeral-target": func(r *destinationRecord) {
			l := r.FrozenLayout
			for i := range l.New.Profiles {
				// Preserve valid project limits. Only the stateful-to-scratch
				// transition should invalidate this member mapping.
				l.New.Profiles[i].DiskMB, l.New.Profiles[i].ScratchDiskMB = 0, 256
				r.Booking.Quote.Sizing.Profiles[i] = l.New.Profiles[i]
			}
			require.True(t, l.completeDescription())
			require.False(t, l.matchesMembers(r.Received.Durable))
		},
		"identity":     func(r *destinationRecord) { r.FrozenLayout.Images[1].ID = "" },
		"paths":        func(r *destinationRecord) { r.FrozenLayout.Images[1].Paths = []string{"/data", "/data/bin"} },
		"lost-member":  func(r *destinationRecord) { r.FrozenLayout.Images[1].Paths = nil },
		"added-member": func(r *destinationRecord) { r.FrozenLayout.Images[0].Paths = []string{"/more"} },
	} {
		t.Run(name, func(t *testing.T) {
			f.rejectSnapshotDamage(t, name != "layout", corrupt)
		})
	}
	current := f.recoverSeal(t)
	healthy, err := f.b.store.ReadImportSnapshot(ctx, current)
	require.NoError(t, err)
	require.Equal(t, f.hash, healthy.ManifestSHA256(f.scope))
}

func (f *snapshotFixture) rejectSnapshotDamage(t *testing.T, refresh bool, corrupt func(*destinationRecord)) {
	t.Helper()
	s, key := f.b.store, f.seal.sealKey
	rollback := errors.New("rollback after validating damaged snapshot")
	err := s.db.Update(func(tx *bolt.Tx) error {
		r, _, err := readDestination(tx, key)
		require.NoError(t, err)
		corrupt(r)
		e := r.importCheckpoint
		if refresh && r.Phase == destinationFrozen && r.FrozenLayout != nil {
			data, err := json.Marshal(r.FrozenLayout)
			require.NoError(t, err)
			transfer := f.scope
			transfer.LayoutSHA256 = sourceDigest(data)
			r.Booking.ImportSet.LayoutSHA256 = transfer.LayoutSHA256
			e.SetSHA256, err = transferSet(transfer)
			require.NoError(t, err)
		}
		body, err := json.Marshal(r)
		require.NoError(t, err)
		epoch, err := importEpochs.epochBody(key, body, e)
		require.NoError(t, err)
		require.NoError(t, tx.Bucket(migrationDestinationsBucket).Put([]byte(key), body))
		require.NoError(t, tx.Bucket([]byte(importEpochs)).Put([]byte(key), epoch))
		_, err = inspectDestinations(tx, f.scope.Source.Intent.Destination.Backend)
		require.ErrorIs(t, err, errInvalidCheckpoint)
		return rollback
	})
	require.ErrorIs(t, err, rollback)
}

func TestImportSnapshotDisklessDamage(t *testing.T) {
	f := sealSnapshotWith(t, false, 0, disklessApp())
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	_, err := f.b.store.SaveImportSnapshot(ctx, f.seal, f.layout)
	require.NoError(t, err)
	f.rejectSnapshotDamage(t, true, func(r *destinationRecord) {
		paths := r.FrozenLayout.Images[0].Paths
		require.Equal(t, "/tmp/log", paths[2])
		paths[1], paths[2] = "/_wp/log", paths[1]
		require.True(t, slices.IsSorted(paths))
		require.False(t, r.FrozenLayout.completeDescription())
	})
}

// Simulate startup's accounting exclusion until reconciliation closes
// the gap. A recovered booking and a seal cannot override a held pool.
func TestImportSnapshotNeedsReconciledAccounting(t *testing.T) {
	f := sealedSnapshotFixture(t, false, 0)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	blocked := func(seal PrivateImportSeal) {
		t.Helper()
		s := f.b.store
		hold := f.b.pool.HoldUnaccountedFootprint()
		defer hold.Release()
		f.expectRefusal(t, func() error {
			got, err := s.SaveImportSnapshot(ctx, seal, f.layout)
			require.ErrorIs(t, err, ErrResourceAccountingIncomplete)
			require.Zero(t, got)
			return err
		})
		read, err := s.ReadImportSnapshot(ctx, seal)
		require.ErrorIs(t, err, ErrResourceAccountingIncomplete)
		require.NotErrorIs(t, err, ErrImportSnapshotAbsent)
		require.Zero(t, read)
	}
	blocked(f.seal)
	current := f.recoverSeal(t)
	blocked(current)
	saved, err := f.b.store.SaveImportSnapshot(ctx, current, f.layout)
	require.NoError(t, err)
	blocked(saved.snapshotSeal)
	read, err := f.b.store.ReadImportSnapshot(ctx, saved.snapshotSeal)
	require.NoError(t, err)
	require.Equal(t, saved, read)
}

// Image admission also applies to services with no durable member. The
// extra XFS restrictions only apply to names stored below a managed root.
func TestImportSnapshotDisklessImagePaths(t *testing.T) {
	f := sealSnapshotWith(t, false, 0, disklessApp())
	var layout transferLayoutV2
	require.NoError(t, json.Unmarshal([]byte(f.layout.layoutBody), &layout))
	row := RetentionEntry{
		OriginalLeaseUUID: layout.Lease, Tenant: layout.Tenant, ProviderUUID: layout.Provider,
		Partition: layout.Partition, Generation: layout.Generation, StackManifest: layout.Manifest,
		Items: layout.Source, ResourceProfiles: layout.Old,
	}
	for _, tc := range []struct {
		name  string
		paths []string
		valid bool
	}{
		{"empty", nil, true},
		{"image-only", []string{"/.fred-project-id", "/cache"}, true},
		{"long-component", []string{"/" + strings.Repeat("a", 256)}, true},
		{"mask-root", []string{"/"}, false},
		{"managed-root", []string{"/_wp/log"}, false},
		{"unrelated-order", []string{"/var", "/cache"}, false},
		{"overlap", []string{"/data", "/data-other", "/data/log"}, false},
		{"duplicate", []string{"/var", "/var"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout.Images[0].Paths = tc.paths
			got, err := DescribeTransferLayout(row, layout.Images, layout.Target, layout.New)
			if !tc.valid {
				require.ErrorIs(t, err, ErrTransferConflict)
				require.Zero(t, got)
				require.False(t, layout.matchesMembers(2))
				return
			}
			require.NoError(t, err)
			body, err := json.Marshal(layout)
			require.NoError(t, err)
			require.Equal(t, string(body), got.layoutBody)
			require.True(t, layout.matchesMembers(2))
			require.False(t, layout.matchesMembers(3))
		})
	}
}

// The destination orders db first. Its app service gains a durable disk
// without adding a retained source volume or changing the sealed prefix.
func TestImportSnapshotScratchToDurable(t *testing.T) {
	for _, origin := range []struct {
		name    string
		running bool
	}{{"retained", false}, {"bound", true}} {
		for _, tc := range []struct {
			name, path string
			valid      bool
		}{
			{"bindable", "/var/app", true},
			{"marker", "/.fred-project-id", false},
			{"long", "/" + strings.Repeat("a", 256), false},
		} {
			t.Run(origin.name+"/"+tc.name, func(t *testing.T) {
				// Seal a canonical layout with the tested path. Even a peer
				// that skips the encoder must not get invalid paths frozen.
				variant := snapshotVariant{
					promoteApp: true,
					diskless:   &LayoutImage{ID: "app-image", Paths: []string{"/var/app"}},
					alter: func(l *transferLayoutV2) {
						require.Equal(t, "app", l.Source[0].ServiceName)
						require.Equal(t, "app", l.Target[1].ServiceName)
						old, ok := LookupSKUResourceSnapshotRow(l.Old, l.Source[0].SKU)
						require.True(t, ok)
						require.Zero(t, old.DiskMB)
						next, ok := LookupSKUResourceSnapshotRow(l.New.Profiles, l.Target[1].SKU)
						require.True(t, ok)
						require.Positive(t, next.DiskMB)
						l.Images[0].Paths = []string{tc.path}
						require.True(t, l.completeDescription())
					},
				}
				f := sealSnapshotWith(t, origin.running, max(0, len(tc.path)-len("/var/app")), variant)
				var l transferLayoutV2
				require.NoError(t, json.Unmarshal([]byte(f.layout.layoutBody), &l))
				row := RetentionEntry{
					OriginalLeaseUUID: l.Lease, Tenant: l.Tenant, ProviderUUID: l.Provider,
					Partition: l.Partition, Generation: l.Generation, StackManifest: l.Manifest,
					Items: l.Source, ResourceProfiles: l.Old,
				}
				before, _ := f.readerState(t)
				require.Equal(t, 2, before.Received.Durable)
				require.Equal(t, sourceDigest([]byte(f.layout.layoutBody)), before.Booking.ImportSet.LayoutSHA256)
				require.GreaterOrEqual(t, before.Booking.Target.LayoutBytes, f.layout.EncodedBytes())
				got, err := DescribeTransferLayout(row, l.Images, l.Target, l.New)
				if !tc.valid {
					f.requireSnapshotRefused(t)
					require.ErrorIs(t, err, ErrTransferConflict)
					require.Zero(t, got)
					require.False(t, l.matchesMembers(2))
					return
				}
				require.NoError(t, err)
				require.Equal(t, f.layout, got)
				require.True(t, l.matchesMembers(2))
				require.False(t, l.matchesMembers(1))
				require.False(t, l.matchesMembers(3))
				ctx, stop := context.WithTimeout(t.Context(), time.Minute)
				defer stop()
				saved, err := f.b.store.SaveImportSnapshot(ctx, f.seal, f.layout)
				require.NoError(t, err)
				seal := f.recoverSeal(t)
				read, err := f.b.store.ReadImportSnapshot(ctx, seal)
				require.NoError(t, err)
				require.Equal(t, saved.ManifestSHA256(f.scope), read.ManifestSHA256(f.scope))
			})
		}
	}
}

// All mutations except the zero value are individually well-formed scopes.
// Neither journal can substitute an adjacent epoch, member or different set.
func checkTerminalTransfer(t *testing.T, last migration.Transfer, matches func(migration.Transfer) bool) {
	t.Helper()
	require.True(t, matches(last))
	require.False(t, matches(migration.Transfer{}))
	changeDigest := func(value string) string {
		if value[0] == '1' {
			return "2" + value[1:]
		}
		return "1" + value[1:]
	}
	for _, change := range []func(*migration.Transfer){
		func(v *migration.Transfer) { v.Epoch++ },
		func(v *migration.Transfer) { v.Source.Intent.PlacementRevision++ },
		func(v *migration.Transfer) { v.Source.Intent.IntentSHA256 = changeDigest(v.Source.Intent.IntentSHA256) },
		func(v *migration.Transfer) { v.Volume-- },
		func(v *migration.Transfer) { v.Source.Generation++ },
		func(v *migration.Transfer) { v.Source.SourceFence++ },
		func(v *migration.Transfer) { v.DestinationFence++ },
		func(v *migration.Transfer) { v.Source.RowSHA256 = changeDigest(v.Source.RowSHA256) },
		func(v *migration.Transfer) { v.Source.OriginSHA256 = changeDigest(v.Source.OriginSHA256) },
		func(v *migration.Transfer) { v.LayoutSHA256 = changeDigest(v.LayoutSHA256) },
	} {
		other := last
		change(&other)
		require.NoError(t, other.Validate())
		require.NotEqual(t, other, last)
		require.False(t, matches(other))
	}
}
