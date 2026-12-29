package placement

import (
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/provisioner/leaseitems"
)

type migrationItemFixture struct {
	plan     MigrationItems
	from, to billingtypes.Lease
	policy   *BillingPolicy
}

func itemFixture(t *testing.T) migrationItemFixture {
	t.Helper()
	id, err := migration.ParseID(uuid.NewString())
	require.NoError(t, err)
	i := migration.Intent{
		Version: migration.Version, MigrationID: id, Tenant: "tenant", ProviderUUID: uuid.NewString(), SourceLease: uuid.NewString(), PlacementRevision: 3,
		Source: migration.Peer{Backend: "src", StorageID: uuid.NewString()}, Destination: migration.Peer{Backend: "dst", StorageID: uuid.NewString()},
	}
	policy, err := NewBillingPolicy(nil)
	require.NoError(t, err)
	web, old, next := uuid.NewString(), uuid.NewString(), uuid.NewString()
	f := migrationItemFixture{
		policy: policy,
		from: billingtypes.Lease{
			Uuid: i.SourceLease, Tenant: i.Tenant, ProviderUuid: i.ProviderUUID, State: billingtypes.LEASE_STATE_CLOSED,
			Items: []billingtypes.LeaseItem{{SkuUuid: web, ServiceName: "web", Quantity: 2, CustomDomain: "a.example"}, {SkuUuid: old, ServiceName: "db", Quantity: 1}},
		},
		to: billingtypes.Lease{
			Uuid: uuid.NewString(), Tenant: i.Tenant, ProviderUuid: i.ProviderUUID, State: billingtypes.LEASE_STATE_PENDING,
			Items: []billingtypes.LeaseItem{{SkuUuid: next, ServiceName: "db", Quantity: 1}, {SkuUuid: web, ServiceName: "web", Quantity: 2, CustomDomain: "b.example"}},
		},
		plan: MigrationItems{
			Source: migration.ProtectedSource{Intent: i, OriginSHA256: strings.Repeat("1", 64), SourceFence: 2, Generation: 1, RowSHA256: strings.Repeat("2", 64)},
			Target: migration.Target{SourceProfilesSHA256: strings.Repeat("3", 64), DestinationQuoteSHA256: strings.Repeat("4", 64), PolicyRevision: 1, LayoutBytes: 1024},
		},
	}
	f.record(t)
	return f
}

func (f *migrationItemFixture) record(t *testing.T) {
	f.plan.CreatedLease = f.to.Uuid
	t.Helper()
	var err error
	f.plan.Original, err = newBackendRequestSnapshot(f.from.Tenant, f.from.ProviderUuid, leaseitems.FromLease(&f.from))
	require.NoError(t, err)
	f.plan.Target.Items = leaseitems.FromLease(&f.to)
	f.plan.Source.Intent.IntentSHA256, err = f.plan.Target.Digest()
	require.NoError(t, err)
}

func (f *migrationItemFixture) check() error {
	return f.policy.CheckMigrationItems(f.plan, &f.from, &f.to)
}

func TestMigrationItemPlans(t *testing.T) {
	f := itemFixture(t)
	require.NoError(t, f.check())
	// Neither service order nor tier direction is fixed across plans.
	f.from.Items, f.to.Items = f.to.Items, f.from.Items
	f.record(t)
	require.NoError(t, f.check())
	f.to.Items = slices.Clone(f.from.Items)
	f.record(t)
	require.NoError(t, f.check())
	require.ErrorIs(t, (&BillingPolicy{}).CheckMigrationItems(f.plan, &f.from, &f.to), ErrMigrationItems)
	var nilPolicy *BillingPolicy
	require.ErrorIs(t, nilPolicy.CheckMigrationItems(f.plan, &f.from, &f.to), ErrMigrationItems)
	require.ErrorIs(t, f.policy.CheckMigrationItems(f.plan, nil, &f.to), ErrMigrationItems)
	require.ErrorIs(t, f.policy.CheckMigrationItems(f.plan, &f.from, nil), ErrMigrationItems)
	for _, side := range []string{"source", "target"} {
		for name, change := range map[string]func(*billingtypes.Lease){
			"lease":    func(l *billingtypes.Lease) { l.Uuid = "" },
			"provider": func(l *billingtypes.Lease) { l.ProviderUuid = uuid.NewString() },
			"tenant":   func(l *billingtypes.Lease) { l.Tenant += "x" },
			"order":    func(l *billingtypes.Lease) { slices.Reverse(l.Items) },
			"sku":      func(l *billingtypes.Lease) { l.Items[0].SkuUuid = uuid.NewString() },
			"quantity": func(l *billingtypes.Lease) { l.Items[0].Quantity++ },
			"service":  func(l *billingtypes.Lease) { l.Items[0].ServiceName = "new" },
			"partial":  func(l *billingtypes.Lease) { l.Items = l.Items[:1] },
		} {
			t.Run(side+"/"+name, func(t *testing.T) {
				f := itemFixture(t)
				if side == "source" {
					change(&f.from)
				} else {
					change(&f.to)
				}
				require.ErrorIs(t, f.check(), ErrMigrationItems)
			})
		}
	}
}

func TestMigrationItemDomainProjection(t *testing.T) {
	for _, tc := range []struct{ original, current string }{
		{"", "new.example"},
		{"old.example", "new.example"},
		{"old.example", ""},
	} {
		t.Run(tc.original+"-to-"+tc.current, func(t *testing.T) {
			f := itemFixture(t)
			f.from.Items[0].CustomDomain = tc.original
			f.record(t)
			original := f.plan.Original
			f.from.Items[0].CustomDomain = tc.current
			require.NoError(t, f.check())
			require.Equal(t, original, f.plan.Original)
			require.Equal(t, tc.original, original.Items()[0].CustomDomain)
			require.Equal(t, tc.current, f.from.Items[0].CustomDomain)

			// A mutable source cannot excuse a stale target or a
			// change to a different field of that same source item.
			f.to.Items[1].CustomDomain = "wrong.example"
			require.ErrorIs(t, f.check(), ErrMigrationItems)
			f.to.Items[1].CustomDomain = f.plan.Target.Items[1].CustomDomain
			f.from.Items[0].Quantity++
			require.ErrorIs(t, f.check(), ErrMigrationItems)
		})
	}
}

func TestMigrationItemBindings(t *testing.T) {
	for name, change := range map[string]func(*testing.T, *migrationItemFixture){
		"nil-created": func(_ *testing.T, f *migrationItemFixture) {
			f.to.Uuid = uuid.Nil.String()
			f.plan.CreatedLease = f.to.Uuid
		},
		"uppercase-created": func(_ *testing.T, f *migrationItemFixture) {
			f.to.Uuid = "0196B316-FBB8-7179-B8E4-F57147CE36A1"
			f.plan.CreatedLease = f.to.Uuid
		},
		"negative-layout": func(_ *testing.T, f *migrationItemFixture) { f.plan.Target.LayoutBytes = -1 },
		"oversized-layout": func(_ *testing.T, f *migrationItemFixture) {
			f.plan.Target.LayoutBytes = backend.MaxStoredReleaseHistoryBytes + 1
		},
		"wrong-target":  func(_ *testing.T, f *migrationItemFixture) { f.to.Uuid = uuid.NewString() },
		"reused-source": func(_ *testing.T, f *migrationItemFixture) { f.to.Uuid = f.from.Uuid; f.plan.CreatedLease = f.to.Uuid },
		"zero-target":   func(_ *testing.T, f *migrationItemFixture) { f.plan.CreatedLease = "" },
		"unusable-sku": func(t *testing.T, f *migrationItemFixture) {
			f.from.Items[0].SkuUuid = "0196B316-FBB8-7179-B8E4-F57147CE36A1"
			f.record(t)
		},
		"malformed-target-sku": func(t *testing.T, f *migrationItemFixture) { f.to.Items[0].SkuUuid = "other"; f.record(t) },
		"same-lease":           func(_ *testing.T, f *migrationItemFixture) { f.to.Uuid = f.from.Uuid },
		"foreign-source":       func(_ *testing.T, f *migrationItemFixture) { f.from.Uuid = uuid.NewString() },
		"zero-source":          func(_ *testing.T, f *migrationItemFixture) { f.plan.Source = migration.ProtectedSource{} },
		"no-snapshot":          func(_ *testing.T, f *migrationItemFixture) { f.plan.Original = BackendRequestSnapshot{} },
		"retarget":             func(_ *testing.T, f *migrationItemFixture) { f.plan.Target.PolicyRevision++ },
		"different-snapshot":   func(_ *testing.T, f *migrationItemFixture) { f.plan.Original.providerUUID = uuid.NewString() },
		"changed-snapshot":     func(_ *testing.T, f *migrationItemFixture) { f.plan.Original.tenant += "x" },
		"unreadable":           func(_ *testing.T, f *migrationItemFixture) { f.plan.Original.itemsJSON = "[" },
		"no-layout":            func(t *testing.T, f *migrationItemFixture) { f.plan.Target.LayoutBytes = 0; f.record(t) },
		"renamed":              func(t *testing.T, f *migrationItemFixture) { f.to.Items[1].ServiceName = "frontend"; f.record(t) },
		"same-total": func(t *testing.T, f *migrationItemFixture) {
			f.to.Items[0].Quantity = 2
			f.to.Items[1].Quantity = 1
			f.record(t)
		},
		"duplicate-source": func(t *testing.T, f *migrationItemFixture) { f.from.Items[0].ServiceName = "db"; f.record(t) },
		"two-unnamed": func(t *testing.T, f *migrationItemFixture) {
			f.from.Items[0].ServiceName, f.from.Items[1].ServiceName = "", ""
			f.record(t)
		},
		"unnamed-target": func(_ *testing.T, f *migrationItemFixture) {
			f.to.Items[0].ServiceName = ""
			f.plan.Target.Items[0].ServiceName = ""
		},
		"mixed-legacy": func(t *testing.T, f *migrationItemFixture) { f.from.Items[0].ServiceName = ""; f.record(t) },
	} {
		t.Run(name, func(t *testing.T) {
			f := itemFixture(t)
			change(t, &f)
			require.ErrorIs(t, f.check(), ErrMigrationItems)
		})
	}
}

func TestMigrationItemBillingPolicy(t *testing.T) {
	f := itemFixture(t)
	web, old, next := f.from.Items[0].SkuUuid, f.from.Items[1].SkuUuid, f.to.Items[0].SkuUuid
	for _, all := range [][]string{{web, old}, {next, web}, {web, old, next}} {
		policy, err := NewBillingPolicy(all)
		require.NoError(t, err)
		require.ErrorIs(t, policy.CheckMigrationItems(f.plan, &f.from, &f.to), ErrMigrationBillingOnly)
	}
	mixed, err := NewBillingPolicy([]string{web})
	require.NoError(t, err)
	require.NoError(t, mixed.CheckMigrationItems(f.plan, &f.from, &f.to))
}

func TestMigrationItemLegacySource(t *testing.T) {
	f := itemFixture(t)
	f.from.Items = f.from.Items[:1]
	f.from.Items[0].ServiceName = ""
	f.to.Items = f.to.Items[1:]
	f.to.Items[0].ServiceName = "app"
	f.to.Items[0].SkuUuid = uuid.NewString()
	f.record(t)
	f.from.Items[0].CustomDomain = "new.example"
	original := f.plan.Original
	require.NoError(t, f.check())
	require.Empty(t, f.plan.Original.Items()[0].ServiceName)
	require.Equal(t, original, f.plan.Original)
	require.Empty(t, f.from.Items[0].ServiceName)
	// Only the source can use the legacy alias. A new target must
	// carry an explicit name both on chain and in its commitment.
	f.to.Items[0].ServiceName = ""
	require.ErrorIs(t, f.check(), ErrMigrationItems)
	f.plan.Target.Items[0].ServiceName = ""
	_, err := f.plan.Target.Digest()
	require.Error(t, err)
	require.ErrorIs(t, f.check(), ErrMigrationItems)
	f.to.Items[0].ServiceName = "web"
	f.record(t)
	require.ErrorIs(t, f.check(), ErrMigrationItems)
	f.to.Items[0].ServiceName = "app"
	f.record(t)
	f.from.Items[0].ServiceName = "app"
	require.ErrorIs(t, f.check(), ErrMigrationItems)
}
