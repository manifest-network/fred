package shared

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
)

func transferExample(source migration.ProtectedSource, fence uint64) migration.Transfer {
	return migration.Transfer{
		Source: source, DestinationFence: fence,
		LayoutSHA256: strings.Repeat("a", 64), Epoch: 1, Volume: 1,
	}
}

func (f *runningFixture) export(t *testing.T, scope migration.Transfer) migration.ExportGrant {
	t.Helper()
	grant, err := f.verifier.VerifyExport(f.signed(t, scope, migration.ExportPath))
	require.NoError(t, err)
	return grant
}

func (f *destinationFixture) receive(t *testing.T, scope migration.Transfer) migration.ImportGrant {
	t.Helper()
	grant, err := f.verifier.VerifyImport(f.signed(t, scope, migration.ImportPath))
	require.NoError(t, err)
	return grant
}

func checkBoundTransfer(t *testing.T, a *runningFixture, b *destinationFixture, pin RetainedSourcePin, bound BoundDestination, stop migration.StoppedSource, target migration.Target) {
	t.Helper()
	beforeA, beforeB := a.stoppedBytes(t), b.snapshot(t)
	origin, err := a.settlement.ObserveExportSource(pin, target)
	require.NoError(t, err)
	expected, err := stop.Protected()
	require.NoError(t, err)
	require.Equal(t, expected, origin)
	scope := transferExample(origin, stop.Close.DestinationFence)
	out, err := a.settlement.InspectExport(pin, target, a.export(t, scope))
	require.NoError(t, err)
	in, err := b.store.InspectBoundImport(bound, b.receive(t, scope))
	require.NoError(t, err)
	require.Equal(t, scope, out)
	require.Equal(t, out, in)
	for _, change := range []func(*migration.Transfer){
		func(v *migration.Transfer) { v.Source.SourceFence++ },
		func(v *migration.Transfer) { v.Source.OriginSHA256 = strings.Repeat("7", 64) },
		func(v *migration.Transfer) { v.Source.Generation++ },
		func(v *migration.Transfer) { v.Source.RowSHA256 = strings.Repeat("c", 64) },
		func(v *migration.Transfer) { v.Source.Intent.PlacementRevision++ },
		func(v *migration.Transfer) { v.DestinationFence++ },
		func(v *migration.Transfer) { v.Volume++ },
	} {
		bad := scope
		change(&bad)
		out, err := a.settlement.InspectExport(pin, target, a.export(t, bad))
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, out)
		in, err := b.store.InspectBoundImport(bound, b.receive(t, bad))
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, in)
	}
	// Identical credentials but a different issuer must not work.
	foreignExport, err := b.verifier.VerifyExport(a.signed(t, scope, migration.ExportPath))
	require.NoError(t, err)
	_, err = a.settlement.InspectExport(pin, target, foreignExport)
	require.Error(t, err)
	foreignImport, err := a.verifier.VerifyImport(b.signed(t, scope, migration.ImportPath))
	require.NoError(t, err)
	_, err = b.store.InspectBoundImport(bound, foreignImport)
	require.Error(t, err)
	_, err = a.settlement.InspectExport(RetainedSourcePin{}, target, a.export(t, scope))
	require.Error(t, err)
	_, err = b.store.InspectBoundImport(BoundDestination{}, b.receive(t, scope))
	require.Error(t, err)
	badTarget := target
	badTarget.PolicyRevision++
	_, err = a.settlement.InspectExport(pin, badTarget, a.export(t, scope))
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Equal(t, beforeA, a.stoppedBytes(t))
	require.Equal(t, beforeB, b.snapshot(t))
}

func TestTransferRetainedSourceJoinsBothHosts(t *testing.T) {
	a := sourceFixtureForTest(t, true)
	cfg := testDestinationConfig()
	cfg.Resolve = func([]backend.LeaseItem) (DestinationSizing, error) {
		return DestinationSizing{
			Profiles:     []SKUResourceSnapshot{{SKU: "large", CPUCores: 2, MemoryMB: 1024, DiskMB: 2048}},
			InodesPerSKU: []int64{100},
		}, nil
	}
	b := newDestinationFixture(t, cfg)
	items := []backend.LeaseItem{{ServiceName: "app", SKU: "large", Quantity: 1}}
	q, err := b.store.QuoteDestination(items)
	require.NoError(t, err)
	digest, err := q.Digest()
	require.NoError(t, err)
	row, err := a.stores.retentions.Get(a.snapshot.Intent.SourceLease)
	require.NoError(t, err)
	require.NotNil(t, row)
	old, err := json.Marshal(row.ResourceProfiles)
	require.NoError(t, err)
	target := migration.Target{
		Items: items, PolicyRevision: q.PolicyRevision, DestinationQuoteSHA256: digest, SourceProfilesSHA256: sourceDigest(old),
	}
	intent := a.snapshot.Intent
	intent.Destination.StorageID = b.stores.storage.ID().String()
	intent.IntentSHA256, err = target.Digest()
	require.NoError(t, err)
	observed, err := a.stores.retentions.ObserveRetainedSource(intent)
	require.NoError(t, err)
	pin, err := a.settlement.PinRetainedSource(a.pin(t, observed))
	require.NoError(t, err)
	booking := migration.DestinationRequest{Source: observed, Target: target}
	hold, _ := b.commands(t, booking)
	reservation, err := b.store.ReserveDestination(hold)
	require.NoError(t, err)
	baseline := b.snapshot(t)
	source, err := a.settlement.ObserveExportSource(pin, target)
	require.NoError(t, err)
	require.Equal(t, observed.Generation+1, source.Generation)
	require.NotEqual(t, observed.RowSHA256, source.RowSHA256)
	scope := transferExample(source, reservation.Fence())
	export := func(v migration.Transfer) migration.ExportGrant {
		t.Helper()
		from := runningFixture{stores: a.stores, verifier: a.verifier}
		return from.export(t, v)
	}
	request, grant := export(scope), b.receive(t, scope)
	out, err := a.settlement.InspectExport(pin, target, request)
	require.NoError(t, err)
	in, err := b.store.InspectRetainedImport(reservation, grant)
	require.NoError(t, err)
	require.Equal(t, scope, out)
	require.Equal(t, out, in)
	for _, change := range []func(*migration.Transfer){
		func(v *migration.Transfer) { v.Source.Generation-- },
		func(v *migration.Transfer) { v.Source.OriginSHA256 = strings.Repeat("e", 64) },
		func(v *migration.Transfer) { v.Source.RowSHA256 = observed.RowSHA256 },
		func(v *migration.Transfer) { v.Source.Intent.Tenant = "other" },
		func(v *migration.Transfer) { v.Volume++ },
	} {
		bad := scope
		change(&bad)
		_, err = a.settlement.InspectExport(pin, target, export(bad))
		require.Error(t, err)
		_, err = b.store.InspectRetainedImport(reservation, b.receive(t, bad))
		require.Error(t, err)
	}
	require.Equal(t, baseline, b.snapshot(t))
	cfg.Pool = testDestinationConfig().Pool
	b.reopen(t, cfg)
	retry, cancel := b.commands(t, booking)
	restored, err := b.store.ReserveDestination(retry)
	require.NoError(t, err)
	freshImport := b.receive(t, scope)
	_, err = b.store.InspectRetainedImport(reservation, freshImport)
	require.Error(t, err)
	_, err = b.store.InspectRetainedImport(restored, grant)
	require.Error(t, err)
	in, err = b.store.InspectRetainedImport(restored, freshImport)
	require.NoError(t, err)
	require.Equal(t, scope, in)
	require.Equal(t, baseline, b.snapshot(t))
	a.reopen(t, time.Hour)
	_, err = a.settlement.InspectExport(pin, target, request)
	require.Error(t, err)
	fresh, err := a.settlement.PinRetainedSource(a.pin(t, observed))
	require.NoError(t, err)
	_, err = a.settlement.InspectExport(fresh, target, request)
	require.Error(t, err)
	newGrant := export(scope)
	_, err = a.settlement.InspectExport(fresh, target, newGrant)
	require.NoError(t, err)
	require.NoError(t, a.settlement.AbortRetainedSource(a.abort(t, observed)))
	_, err = a.settlement.InspectExport(fresh, target, newGrant)
	require.Error(t, err)
	require.NoError(t, b.store.AbortDestination(cancel))
	afterAbort := b.snapshot(t)
	_, err = b.store.InspectRetainedImport(restored, freshImport)
	require.Error(t, err)
	require.Equal(t, afterAbort, b.snapshot(t))
	require.Zero(t, b.pool.destinations.total)
}

func TestTransferChecksActualProfilesAndServiceMapping(t *testing.T) {
	f := sourceFixtureForTest(t, true)
	row, err := f.stores.retentions.Get(f.snapshot.Intent.SourceLease)
	require.NoError(t, err)
	require.NotNil(t, row)
	encoded, err := json.Marshal(row.ResourceProfiles)
	require.NoError(t, err)
	for _, what := range []string{"quantity", "service", "profiles"} {
		target := migration.Target{Items: []backend.LeaseItem{{ServiceName: "app", SKU: "large", Quantity: 1}}, PolicyRevision: 1,
			SourceProfilesSHA256: sourceDigest(encoded), DestinationQuoteSHA256: strings.Repeat("b", 64)}
		switch what {
		case "quantity":
			target.Items[0].Quantity++
		case "service":
			target.Items[0].ServiceName = "wrong"
		case "profiles":
			target.SourceProfilesSHA256 = strings.Repeat("5", 64)
		}
		intent := f.snapshot.Intent
		intent.IntentSHA256, err = target.Digest()
		require.NoError(t, err)
		require.ErrorIs(t, checkTransferTarget(intent, *row, target), ErrTransferConflict)
	}
}

func TestTransferRejectsDigestConsistentInvalidDescriptions(t *testing.T) {
	a, pin, target, scope := newEpochSource(t)
	pinned, err := a.stores.retentions.PinnedSource(pin)
	require.NoError(t, err)
	quote := DestinationQuote{
		Sizing: DestinationSizing{
			Profiles:     []SKUResourceSnapshot{{SKU: "larger", CPUCores: 2, MemoryMB: 1024, DiskMB: 2048}},
			InodesPerSKU: []int64{100},
		},
		PolicyRevision: target.PolicyRevision, TransferDiskMB: 64, TransferInodes: 100,
	}
	// Make even the invalid descriptions agree at every digest boundary.
	// An old hash must never mask the semantic check under test.
	validate := func(t *testing.T, q DestinationQuote, row RetentionEntry) error {
		t.Helper()
		source, dst := scope.Source, target
		digest, err := q.Digest()
		require.NoError(t, err)
		dst.DestinationQuoteSHA256 = digest
		source.Intent.IntentSHA256, err = dst.Digest()
		require.NoError(t, err)
		encoded, err := marshalRetentionEntry(row)
		require.NoError(t, err)
		source.RowSHA256 = sourceDigest(encoded)
		require.NoError(t, source.Validate())
		require.NoError(t, checkTransferTarget(source.Intent, row, dst))
		return q.ValidateTransfer(source, row, dst)
	}
	require.NoError(t, validate(t, quote, pinned))
	for name, change := range map[string]func(*DestinationQuote, *RetentionEntry){
		"active": func(_ *DestinationQuote, r *RetentionEntry) {
			r.Status = RetentionStatusActive
			r.MigrationKey = ""
		},
		"active with key":  func(_ *DestinationQuote, r *RetentionEntry) { r.Status = RetentionStatusActive },
		"foreign key":      func(_ *DestinationQuote, r *RetentionEntry) { r.MigrationKey = sourceDigest([]byte("other migration")) },
		"missing key":      func(_ *DestinationQuote, r *RetentionEntry) { r.MigrationKey = "" },
		"other provider":   func(_ *DestinationQuote, r *RetentionEntry) { r.ProviderUUID = uuid.NewString() },
		"other lease":      func(_ *DestinationQuote, r *RetentionEntry) { r.OriginalLeaseUUID = uuid.NewString() },
		"other tenant":     func(_ *DestinationQuote, r *RetentionEntry) { r.Tenant += "-other" },
		"other generation": func(_ *DestinationQuote, r *RetentionEntry) { r.Generation++ },
		"no creation time": func(_ *DestinationQuote, r *RetentionEntry) { r.CreatedAt = time.Time{} },
		"missing volumes":  func(_ *DestinationQuote, r *RetentionEntry) { r.RetainedVolumeNames = nil },
		"too many volumes": func(_ *DestinationQuote, r *RetentionEntry) {
			r.RetainedVolumeNames = make([]string, backend.MaxOperationQuantity+1)
		},
		"policy mismatch": func(q *DestinationQuote, _ *RetentionEntry) { q.PolicyRevision++ },
		"invalid charge":  func(q *DestinationQuote, _ *RetentionEntry) { q.TransferInodes = 0 },
		"new lease":       func(_ *DestinationQuote, r *RetentionEntry) { r.NewLeaseUUID = r.OriginalLeaseUUID },
		"restoring":       func(_ *DestinationQuote, r *RetentionEntry) { r.RestoringSince = time.Now() },
		"reaping":         func(_ *DestinationQuote, r *RetentionEntry) { r.ReapingSince = time.Now() },
	} {
		t.Run(name, func(t *testing.T) {
			q, row := quote, pinned
			change(&q, &row)
			require.ErrorIs(t, validate(t, q, row), ErrTransferConflict)
		})
	}
}
