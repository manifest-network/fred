package inventory

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
)

func TestLeaseObservationRetainsExactFieldsAndExpiresWithCollector(t *testing.T) {
	storage := testStorageID(t, "418f47a2-8b1c-4def-8123-456789abcdef")
	collector, err := NewCollector([]string{"backend-b", "backend-a"})
	require.NoError(t, err)
	session := collector.Begin()
	expected := []backend.RetainedLease{
		{LeaseUUID: "both", Tenant: "tenant", ProviderUUID: "provider"},
		{LeaseUUID: "no tenant", ProviderUUID: "other-provider"},
		{LeaseUUID: "no provider", Tenant: "other-tenant"},
		{LeaseUUID: "anonymous"},
	}
	rows := append([]backend.RetainedLease(nil), expected...)
	_, err = session.RecordBackend("backend-a", storage, testProvisions("backend-a", "active"), rows)
	require.NoError(t, err)
	rows[0] = backend.RetainedLease{LeaseUUID: "changed", Tenant: "changed"}
	require.NoError(t, session.RecordUntrusted("backend-b", []string{"both"}))
	snapshot, err := session.Seal()
	require.NoError(t, err)
	binding := collector.Binding()
	for _, want := range expected {
		view := snapshot.Lease(binding, want.LeaseUUID)
		observed, found := view.Retention("backend-a")
		require.True(t, found)
		require.Equal(t, "backend-a", observed.BackendName())
		require.Equal(t, want.LeaseUUID, observed.LeaseUUID())
		require.Equal(t, want.Tenant, observed.Tenant())
		require.Equal(t, want.ProviderUUID, observed.ProviderUUID())
		_, provisioned := view.Provision("backend-a")
		require.False(t, provisioned)
		_, foreign := view.Retention("backend-b")
		require.False(t, foreign)
	}
	both := snapshot.Lease(binding, "both")
	reporters := both.Reporters()
	require.Equal(t, []string{"backend-a", "backend-b"}, reporters)
	reporters[0] = "changed"
	require.Equal(t, []string{"backend-a", "backend-b"}, both.Reporters())
	active := snapshot.Lease(binding, "active")
	row, found := active.Provision("backend-a")
	require.True(t, found)
	require.Equal(t, "active", row.LeaseUUID())
	_, retained := active.Retention("backend-a")
	require.False(t, retained)

	foreign, err := NewCollector([]string{"backend-a", "backend-b"})
	require.NoError(t, err)
	requireRevoked := func(rejected LeaseObservation) {
		t.Helper()
		require.Empty(t, rejected.Reporters())
		_, retained := rejected.Retention("backend-a")
		require.False(t, retained)
		_, provisioned := rejected.Provision("backend-a")
		require.False(t, provisioned)
	}
	requireRevoked(LeaseObservation{})
	requireRevoked(snapshot.Lease(foreign.Binding(), "both"))
	collector.Begin()
	requireRevoked(both)
	requireRevoked(active)
}

func TestLeaseObservationWithholdsUnpairedAndRejectedIdentities(t *testing.T) {
	storage := testStorageID(t, "418f47a2-8b1c-4def-8123-456789abcdef")
	other := testStorageID(t, "418f47a2-8b1c-4def-8123-456789abcdee")
	for _, reason := range []string{"unpaired", "mismatched", "rejected before", "rejected after"} {
		t.Run(reason, func(t *testing.T) {
			collector, err := NewCollector([]string{"backend-a"})
			require.NoError(t, err)
			session := collector.Begin()
			keys := []string{"active", "retained"}
			if reason == "rejected before" {
				require.NoError(t, session.RecordUntrusted("backend-a", keys))
			}
			switch reason {
			case "unpaired":
				require.NoError(t, session.RecordRetention("backend-a", storage, keys))
			case "mismatched":
				require.NoError(t, session.RecordProvision("backend-a", storage, testProvisions("backend-a", "active")))
				require.NoError(t, session.RecordRetention("backend-a", other, []string{"retained"}))
			default:
				_, err := session.RecordBackend("backend-a", storage, testProvisions("backend-a", "active"),
					[]backend.RetainedLease{{LeaseUUID: "retained", Tenant: "tenant", ProviderUUID: "provider"}})
				require.NoError(t, err)
			}
			if reason == "rejected after" {
				require.NoError(t, session.RecordUntrusted("backend-a", keys))
			}
			snapshot, err := session.Seal()
			require.NoError(t, err)
			binding := collector.Binding()
			for _, id := range keys {
				view := snapshot.Lease(binding, id)
				require.Equal(t, []string{"backend-a"}, view.Reporters())
				_, trusted := view.Provision("backend-a")
				require.False(t, trusted)
				_, trusted = view.Retention("backend-a")
				require.False(t, trusted)
				_, overlap := view.PairedOverlap("backend-a", storage)
				require.False(t, overlap)
				require.False(t, snapshot.OwnerAbsent(binding, "backend-a", storage, id))
			}
		})
	}
}

func TestMalformedRetentionsCannotPartiallyRecordEndpoint(t *testing.T) {
	storage := testStorageID(t, "418f47a2-8b1c-4def-8123-456789abcdef")
	for _, bad := range []string{"", " ", "\xff", "retained"} {
		collector, err := NewCollector([]string{"backend-a"})
		require.NoError(t, err)
		session := collector.Begin()
		rows := []backend.RetainedLease{{LeaseUUID: "retained", Tenant: "tenant"}, {LeaseUUID: bad, Tenant: "other"}}
		_, err = session.RecordBackend("backend-a", storage, testProvisions("backend-a", "discard"), rows)
		require.ErrorIs(t, err, ErrInvalidSession)
		require.ErrorIs(t, session.RecordRetention("backend-a", storage, []string{"retained", bad}), ErrInvalidSession)
		require.ErrorIs(t, session.RecordUntrusted("backend-a", []string{"retained", " "}), ErrInvalidSession)

		// A rejected batch installs neither endpoint. A corrected retry must
		// work, and the first valid receipt cannot be replaced by its replay.
		_, err = session.RecordBackend("backend-a", storage, nil, rows[:1])
		require.NoError(t, err)
		_, err = session.RecordBackend("backend-a", storage, nil, nil)
		require.ErrorIs(t, err, ErrInvalidSession)
		snapshot, err := session.Seal()
		require.NoError(t, err)
		require.Equal(t, []string{"retained"}, snapshot.LeaseUUIDs(collector.Binding()))
		row, found := snapshot.Lease(collector.Binding(), "retained").Retention("backend-a")
		require.True(t, found)
		require.Equal(t, "tenant", row.Tenant())
	}
}

func TestLeaseObservationUnpairedHalvesRequireStoragePinAndStayUntrusted(t *testing.T) {
	storage := testStorageID(t, "418f47a2-8b1c-4def-8123-456789abcdef")
	other := testStorageID(t, "418f47a2-8b1c-4def-8123-456789abcdee")
	collector, err := NewCollector([]string{"backend-a"})
	require.NoError(t, err)
	session := collector.Begin()
	require.NoError(t, session.RecordRejectedProvision("backend-a", storage, []backend.ProvisionInfo{{
		LeaseUUID: "prov", BackendName: "backend-a", Tenant: "tenant-p", ProviderUUID: "provider-p",
	}}))
	require.NoError(t, session.RecordRejectedRetention("backend-a", storage, []backend.RetainedLease{{
		LeaseUUID: "ret", Tenant: "tenant-r", ProviderUUID: "provider-r",
	}}))
	snapshot, err := session.Seal()
	require.NoError(t, err)
	binding := collector.Binding()

	// Trusted getters stay closed; pinned unpaired getters expose sealed identity.
	provView := snapshot.Lease(binding, "prov")
	_, ok := provView.Provision("backend-a")
	require.False(t, ok)
	require.True(t, snapshot.UntrustedReporter(binding, "backend-a", "prov"))
	_, ok = provView.UnpairedProvision("backend-a", other)
	require.False(t, ok)
	_, ok = provView.UnpairedProvision("backend-a", backendidentity.ID{})
	require.False(t, ok)
	gotProv, ok := provView.UnpairedProvision("backend-a", storage)
	require.True(t, ok)
	require.Equal(t, "tenant-p", gotProv.Tenant())
	require.Equal(t, "provider-p", gotProv.ProviderUUID())

	retView := snapshot.Lease(binding, "ret")
	_, ok = retView.Retention("backend-a")
	require.False(t, ok)
	require.True(t, snapshot.UntrustedReporter(binding, "backend-a", "ret"))
	_, ok = retView.UnpairedRetention("backend-a", other)
	require.False(t, ok)
	gotRet, ok := retView.UnpairedRetention("backend-a", storage)
	require.True(t, ok)
	require.Equal(t, "tenant-r", gotRet.Tenant())
	require.Equal(t, "provider-r", gotRet.ProviderUUID())

	// Starting a new epoch revokes unpaired getters too.
	collector.Begin()
	_, ok = provView.UnpairedProvision("backend-a", storage)
	require.False(t, ok)
	_, ok = retView.UnpairedRetention("backend-a", storage)
	require.False(t, ok)
}
