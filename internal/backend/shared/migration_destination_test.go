package shared

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
)

type destinationFixture struct {
	stores   operationHandoffStores
	store    *RetentionStore
	pool     *ResourcePool
	verifier migration.Verifier
}

func destinationPoolForTest(cpu float64, memory, disk int64, quota *TenantQuotaConfig) *ResourcePool {
	return NewResourcePool(cpu, memory, disk, func(string) (SKUProfile, error) {
		return SKUProfile{CPUCores: 1, MemoryMB: 512, DiskMB: 1024}, nil
	}, quota)
}

// Two durable instances and a diskless service. The full charge is 2.5
// cores, 1280 MiB of memory, 2116 MiB of disk (including 4 MiB temporary
// and 64 MiB scratch), 212 inodes and a 2048 MiB recovery entitlement.
func testDestinationConfig() DestinationConfig {
	return DestinationConfig{
		Pool: destinationPoolForTest(2.5, 1280, 2116, nil), PolicyRevision: 3,
		MaxBookings: 1, RecoveryDiskMB: 2048, Inodes: 212, TransferDiskMB: 4, TransferInodes: 2,
		Resolve: func([]backend.LeaseItem) (DestinationSizing, error) {
			return DestinationSizing{
				Profiles: []SKUResourceSnapshot{
					{SKU: "large", CPUCores: 1, MemoryMB: 512, DiskMB: 1024},
					{SKU: "scratch", CPUCores: .5, MemoryMB: 256, ScratchDiskMB: 64},
				},
				InodesPerSKU: []int64{100, 10},
			}, nil
		},
	}
}

func newDestinationFixture(t *testing.T, cfg DestinationConfig) *destinationFixture {
	t.Helper()
	f := &destinationFixture{stores: openOperationHandoffStores(t, "docker-b")}
	f.store = f.stores.retentions
	f.reopen(t, cfg)
	return f
}

func (f *destinationFixture) reopen(t *testing.T, cfg DestinationConfig) {
	t.Helper()
	require.NoError(t, f.store.Close())
	keys, err := hmacauth.NewVerifyKeys(migrationSecret, "")
	require.NoError(t, err)
	v, a, err := migration.NewBoundary(keys)
	require.NoError(t, err)
	s, err := OpenIdentityBoundRetentionStore(RetentionStoreConfig{
		DBPath: f.stores.retentionPath, MigrationAuthority: a, Destination: cfg,
	}, f.stores.storage, f.stores.gate)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	f.store, f.verifier, f.pool = s, v, cfg.Pool
}

func (f *destinationFixture) request(t *testing.T) migration.DestinationRequest {
	t.Helper()
	id, err := migration.ParseID(uuid.NewString())
	require.NoError(t, err)
	items := []backend.LeaseItem{{ServiceName: "db", SKU: "large", Quantity: 2}, {ServiceName: "app", SKU: "scratch", Quantity: 1}}
	quote, err := f.store.QuoteDestination(items)
	require.NoError(t, err)
	hash, err := quote.Digest()
	require.NoError(t, err)
	target := migration.Target{Items: items, PolicyRevision: quote.PolicyRevision, DestinationQuoteSHA256: hash, SourceProfilesSHA256: strings.Repeat("a", 64)}
	digest, err := target.Digest()
	require.NoError(t, err)
	return migration.DestinationRequest{Source: migration.RetainedSource{
		Intent: migration.Intent{
			Version: migration.Version, MigrationID: id, Tenant: "tenant-a", ProviderUUID: uuid.NewString(), SourceLease: uuid.NewString(), PlacementRevision: 8,
			Source:      migration.Peer{Backend: "docker-a", StorageID: uuid.NewString()},
			Destination: migration.Peer{Backend: "docker-b", StorageID: f.stores.storage.ID().String()}, IntentSHA256: digest,
		}, Generation: 4, RowSHA256: strings.Repeat("d", 64),
	}, Target: target}
}

func (f *destinationFixture) commands(t *testing.T, req migration.DestinationRequest) (migration.ReserveDestination, migration.AbortDestination) {
	t.Helper()
	id, err := backendidentity.Parse(req.Source.Intent.Destination.StorageID)
	require.NoError(t, err)
	body, err := json.Marshal(req)
	require.NoError(t, err)
	signed := func(action string) *http.Request {
		path, err := backendidentity.BoundPath(id, action)
		require.NoError(t, err)
		r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		r.Header.Set(hmacauth.SignatureHeader, hmacauth.SignRequest(migrationSecret, r, body))
		return r
	}
	hold, err := f.verifier.VerifyReserve(signed(migration.ReservePath), body)
	require.NoError(t, err)
	cancel, err := f.verifier.VerifyAbortDestination(signed(migration.AbortDestinationPath), body)
	require.NoError(t, err)
	return hold, cancel
}

func TestDestinationReservationSurvivesRebuildAndRepricing(t *testing.T) {
	f := newDestinationFixture(t, testDestinationConfig())
	request := f.request(t)
	hold, cancel := f.commands(t, request)
	before := f.pool.Stats()
	receipt, err := f.store.ReserveDestination(hold)
	require.NoError(t, err)
	require.Equal(t, uint64(1), receipt.Fence())
	after := f.pool.Stats()
	require.Equal(t, ResourceStats{
		TotalCPU: 2.5, TotalMemoryMB: 1280, TotalDiskMB: 2116,
		AllocatedCPU: 2.5, AllocatedMemoryMB: 1280, AllocatedDiskMB: 2116, AllocationCount: 3,
	}, after)
	require.Equal(t, ResourceStats{AllocatedCPU: 2.5, AllocatedMemoryMB: 1280, AllocatedDiskMB: 2116}, f.pool.TenantStats("tenant-a"))
	require.Empty(t, f.pool.ListAllocations())
	load, err := after.RoutingLoadStats()
	require.NoError(t, err)
	require.Equal(t, 2.5, load.AllocatedCPUCores)
	require.Equal(t, int64(212), f.pool.destinations.total.inodes)
	require.Equal(t, int64(2048), f.pool.destinations.total.recoveryDiskMB)

	for range 2 {
		replay, err := f.store.ReserveDestination(hold)
		require.NoError(t, err)
		require.Equal(t, receipt, replay)
		got, q, err := f.store.ReservedDestination(receipt)
		require.NoError(t, err)
		require.Equal(t, request, got)
		require.Equal(t, int64(1024), q.Sizing.Profiles[0].DiskMB)
		clear(got.Target.Items)
		clear(q.Sizing.Profiles)
		clear(q.Sizing.InodesPerSKU)
	}
	f.pool.Release(request.Source.Intent.Key())
	f.pool.Release(request.Source.Intent.SourceLease)
	require.NoError(t, f.pool.Reset(nil))
	require.NoError(t, f.pool.ResetConservatively(nil))
	require.Error(t, f.pool.TryAllocate(uuid.NewString(), "large", "other"))
	require.Error(t, f.pool.TryAllocateAdoptAll([]AdoptInstance{{ID: "local", SKU: "large"}}, "other", 1024))
	require.Equal(t, after, f.pool.Stats())
	require.NoError(t, f.store.Healthy())

	require.NoError(t, f.store.Close())
	_, err = OpenIdentityBoundRetentionStore(RetentionStoreConfig{DBPath: f.stores.retentionPath}, f.stores.storage, f.stores.gate)
	require.ErrorContains(t, err, "require their resource pool")
	cfg := DestinationConfig{Pool: destinationPoolForTest(1, 1, 1, nil)}
	f.reopen(t, cfg)
	recovered := f.pool.Stats()
	require.Equal(t, after.AllocatedCPU, recovered.AllocatedCPU)
	require.Equal(t, after.AllocatedMemoryMB, recovered.AllocatedMemoryMB)
	require.Equal(t, after.AllocatedDiskMB, recovered.AllocatedDiskMB)
	require.Zero(t, recovered.AvailableDiskMB())
	_, _, err = f.store.ReservedDestination(receipt)
	require.Error(t, err)
	require.Error(t, f.store.AbortDestination(cancel))
	_, err = f.store.ReserveDestination(hold)
	require.Error(t, err)
	require.Equal(t, recovered, f.pool.Stats())
	again, stop := f.commands(t, request)
	fresh, err := f.store.ReserveDestination(again)
	require.NoError(t, err)
	require.Equal(t, receipt.Fence(), fresh.Fence())
	require.NoError(t, f.store.AbortDestination(stop))
	require.NoError(t, f.store.AbortDestination(stop))
	_, _, err = f.store.ReservedDestination(fresh)
	require.Error(t, err)
	require.Zero(t, f.pool.Stats().AllocatedDiskMB)
	f.reopen(t, testDestinationConfig())
	delayed, _ := f.commands(t, request)
	_, err = f.store.ReserveDestination(delayed)
	require.Error(t, err)
	require.Equal(t, before, f.pool.Stats())
}

func TestDestinationSerializedLastSlot(t *testing.T) {
	for _, mode := range []string{"duplicate", "competing", "ordinary", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			f := newDestinationFixture(t, testDestinationConfig())
			req := f.request(t)
			a, cancel := f.commands(t, req)
			b, _ := f.commands(t, f.request(t))
			var wg sync.WaitGroup
			start := make(chan struct{})
			var ra, rb DestinationReservation
			var ea, eb error
			wg.Go(func() { <-start; ra, ea = f.store.ReserveDestination(a) })
			wg.Go(func() {
				<-start
				switch mode {
				case "duplicate":
					rb, eb = f.store.ReserveDestination(a)
				case "competing":
					rb, eb = f.store.ReserveDestination(b)
				case "ordinary":
					eb = f.pool.TryAllocate(uuid.NewString(), "large", "tenant-b")
				case "cancel":
					eb = f.store.AbortDestination(cancel)
				}
			})
			close(start)
			wg.Wait()
			switch mode {
			case "duplicate":
				require.NoError(t, ea)
				require.NoError(t, eb)
				require.Equal(t, ra, rb)
			case "cancel":
				require.NoError(t, eb)
				_, _, err := f.store.ReservedDestination(ra)
				require.Error(t, err)
				_, err = f.store.ReserveDestination(a)
				require.Error(t, err)
				require.Zero(t, f.pool.Stats().AllocatedDiskMB)
				require.Empty(t, f.pool.destinations.held)
				require.Equal(t, 1, f.pool.destinations.budget.rows)
				return
			default:
				require.NotEqual(t, ea == nil, eb == nil)
			}
			after := f.pool.Stats()
			if mode == "ordinary" && eb == nil {
				require.Empty(t, f.pool.destinations.held)
				require.Equal(t, int64(1024), after.AllocatedDiskMB)
				return
			}
			require.Len(t, f.pool.destinations.held, 1)
			require.Equal(t, 1, f.pool.destinations.budget.rows)
			require.Equal(t, int64(2116), after.AllocatedDiskMB)
			require.NoError(t, f.store.Healthy())
		})
	}
}

func TestDestinationCapacityRefusalIsAtomic(t *testing.T) {
	for _, tc := range []string{"cpu", "memory", "disk", "inodes", "recovery", "tenant", "held", "retained", "local"} {
		t.Run(tc, func(t *testing.T) {
			cfg := testDestinationConfig()
			switch tc {
			case "cpu":
				cfg.Pool = destinationPoolForTest(2.25, 1280, 2116, nil)
			case "memory":
				cfg.Pool = destinationPoolForTest(2.5, 1279, 2116, nil)
			case "disk":
				cfg.Pool = destinationPoolForTest(2.5, 1280, 2115, nil)
			case "inodes":
				cfg.Inodes--
			case "recovery":
				cfg.RecoveryDiskMB--
			case "tenant":
				cfg.Pool = destinationPoolForTest(10, 5000, 8192, &TenantQuotaConfig{MaxCPUCores: 10, MaxMemoryMB: 5000, MaxDiskMB: 2115})
			}
			f := newDestinationFixture(t, cfg)
			request := f.request(t)
			hold, _ := f.commands(t, request)
			switch tc {
			case "held":
				h := f.pool.HoldUnaccountedFootprint()
				defer h.Release()
			case "retained":
				require.NoError(t, f.pool.SetRetainedDisk(1))
			case "local":
				require.NoError(t, f.pool.TryAllocate(uuid.NewString(), "large", "tenant-b"))
			}
			before := f.pool.Stats()
			got, err := f.store.ReserveDestination(hold)
			require.Error(t, err)
			require.Zero(t, got)
			require.Equal(t, before, f.pool.Stats())
			require.Empty(t, f.pool.destinations.held)
			require.NoError(t, f.store.view(func(tx *bolt.Tx) error {
				require.Nil(t, tx.Bucket(migrationDestinationsBucket))
				return nil
			}))
		})
	}
}

func TestDestinationCompetesWithTenantAdmission(t *testing.T) {
	cfg := testDestinationConfig()
	cfg.Pool = destinationPoolForTest(10, 8192, 16384, &TenantQuotaConfig{MaxCPUCores: 2.5, MaxMemoryMB: 8192, MaxDiskMB: 16384})
	f := newDestinationFixture(t, cfg)
	hold, cancel := f.commands(t, f.request(t))
	_, err := f.store.ReserveDestination(hold)
	require.NoError(t, err)
	spec := testOperationIntentSpec(t, "destination")
	claim := beginHandoffOperation(t, f.stores.settlement, spec)
	before := f.pool.Stats()
	admission, err := f.stores.settlement.ReserveProvisionResources(f.pool, claim)
	require.ErrorContains(t, err, "tenant quota")
	require.False(t, admission.Valid())
	require.Error(t, f.pool.TryAllocate(uuid.NewString(), "large", spec.Tenant))
	require.Error(t, f.pool.TryAllocateAdoptAll([]AdoptInstance{{ID: "same", SKU: "large"}}, spec.Tenant, 1024))
	require.Equal(t, before, f.pool.Stats())
	require.NoError(t, f.pool.TryAllocate(uuid.NewString(), "large", "tenant-b"))
	require.NoError(t, f.store.AbortDestination(cancel))
	admission, err = f.stores.settlement.ReserveProvisionResources(f.pool, claim)
	require.NoError(t, err)
	require.NoError(t, admission.Abort())
	require.Equal(t, int64(1024), f.pool.Stats().AllocatedDiskMB)
}

func TestDestinationRejectsForeignStaleOrReorderedCommands(t *testing.T) {
	f := newDestinationFixture(t, testDestinationConfig())
	g := newDestinationFixture(t, testDestinationConfig())
	req := f.request(t)
	hold, cancel := f.commands(t, req)
	otherHost, _ := f.commands(t, g.request(t))
	foreign, foreignCancel := g.commands(t, req)
	before := f.pool.Stats()
	for _, invalid := range []migration.ReserveDestination{{}, foreign, otherHost} {
		got, err := f.store.ReserveDestination(invalid)
		require.Error(t, err)
		require.Zero(t, got)
	}
	require.Error(t, f.store.AbortDestination(migration.AbortDestination{}))
	require.Error(t, f.store.AbortDestination(foreignCancel))
	require.Equal(t, before, f.pool.Stats())
	require.Zero(t, f.pool.destinations.budget.rows)
	receipt, err := f.store.ReserveDestination(hold)
	require.NoError(t, err)
	booked := f.pool.Stats()
	for _, mutate := range []func(*migration.DestinationRequest){
		func(r *migration.DestinationRequest) { r.Source.Generation++ },
		func(r *migration.DestinationRequest) { r.Source.Intent.PlacementRevision++ },
		func(r *migration.DestinationRequest) { r.Target.Items[1].Quantity++ },
		func(r *migration.DestinationRequest) { r.Source.Intent.Source.StorageID = uuid.NewString() },
	} {
		other := req.Clone()
		mutate(&other)
		other.Source.Intent.IntentSHA256, err = other.Target.Digest()
		require.NoError(t, err)
		changed, stop := f.commands(t, other)
		_, err = f.store.ReserveDestination(changed)
		require.Error(t, err)
		require.Error(t, f.store.AbortDestination(stop))
		require.Equal(t, booked, f.pool.Stats())
	}
	_, _, err = g.store.ReservedDestination(receipt)
	require.Error(t, err)
	_, _, err = f.store.ReservedDestination(DestinationReservation{})
	require.Error(t, err)
	require.NoError(t, f.store.AbortDestination(cancel))
	require.Equal(t, before, f.pool.Stats())

	next := f.request(t)
	_, abortFirst := f.commands(t, next)
	require.NoError(t, f.store.AbortDestination(abortFirst))
	f.reopen(t, testDestinationConfig())
	late, _ := f.commands(t, next)
	_, err = f.store.ReserveDestination(late)
	require.Error(t, err)
	require.Equal(t, before, f.pool.Stats())
	require.Equal(t, 2, f.pool.destinations.budget.rows)
}

func TestDestinationStaleQuoteOrAmbiguityClosesAdmission(t *testing.T) {
	cfg := testDestinationConfig()
	f := newDestinationFixture(t, cfg)
	req := f.request(t)
	cfg = testDestinationConfig()
	cfg.TransferInodes++
	f.reopen(t, cfg)
	old, _ := f.commands(t, req)
	before := f.pool.Stats()
	_, err := f.store.ReserveDestination(old)
	require.ErrorContains(t, err, "quote changed")
	require.Equal(t, before, f.pool.Stats())
	require.Zero(t, f.pool.destinations.budget.rows)
	current := testDestinationConfig()
	current.Pool = destinationPoolForTest(10, 16384, 16384, nil)
	f.reopen(t, current)
	reserve, abort := f.commands(t, req)
	_, err = f.store.ReserveDestination(reserve)
	require.NoError(t, err)
	after := f.pool.Stats()
	require.Error(t, f.stores.gate.Latch(backendidentity.ErrMutationOutcomeAmbiguous))
	require.Error(t, f.store.AbortDestination(abort))
	require.ErrorIs(t, f.pool.TryAllocate(uuid.NewString(), "large", "other"), ErrResourceAccountingIncomplete)
	require.True(t, f.pool.Stats().AccountingHeld)
	_, err = f.pool.Stats().RoutingLoadStats()
	require.ErrorIs(t, err, ErrResourceAccountingIncomplete)
	require.Equal(t, after.AllocatedDiskMB, f.pool.Stats().AllocatedDiskMB)
}

func TestDestinationCorruptBookingRefusesUseAndReopen(t *testing.T) {
	for _, mode := range []string{"price", "missing", "fence", "phase", "backend"} {
		t.Run(mode, func(t *testing.T) {
			f := newDestinationFixture(t, testDestinationConfig())
			req := f.request(t)
			reserve, abort := f.commands(t, req)
			held, err := f.store.ReserveDestination(reserve)
			require.NoError(t, err)
			before := f.pool.Stats()
			require.NoError(t, f.store.update(func(tx *bolt.Tx) error {
				journal := tx.Bucket(migrationDestinationsBucket)
				key := []byte(req.Source.Intent.Key())
				var row destinationRecord
				if err := json.Unmarshal(journal.Get(key), &row); err != nil {
					return err
				}
				switch mode {
				case "backend":
					row.Source.Intent.Destination.Backend = "docker-c"
				case "price":
					row.Booking.Quote.Sizing.Profiles[0].DiskMB--
				case "missing":
					return journal.Delete(key)
				case "fence":
					row.Fence = 0
				case "phase":
					row.Phase = "unknown"
				}
				body, err := json.Marshal(row)
				if err != nil {
					return err
				}
				return journal.Put(key, body)
			}))
			_, _, err = f.store.ReservedDestination(held)
			require.Error(t, err)
			require.Error(t, f.store.AbortDestination(abort))
			require.Equal(t, before, f.pool.Stats())
			require.Error(t, f.store.Healthy())
			require.NoError(t, f.store.Close())
			_, err = OpenIdentityBoundRetentionStore(RetentionStoreConfig{DBPath: f.stores.retentionPath, Destination: testDestinationConfig()}, f.stores.storage, f.stores.gate)
			require.Error(t, err)
		})
	}
}

func TestDestinationPricingRefusesOverflowAndMissingLimits(t *testing.T) {
	items := []backend.LeaseItem{{ServiceName: "db", SKU: "large", Quantity: 2}, {ServiceName: "app", SKU: "scratch", Quantity: 1}}
	for _, alter := range []func(*DestinationQuote){
		func(q *DestinationQuote) { q.Sizing.Profiles[0].CPUCores = math.MaxFloat64 },
		func(q *DestinationQuote) { q.Sizing.Profiles[0].MemoryMB = math.MaxInt64 },
		func(q *DestinationQuote) { q.Sizing.Profiles[0].DiskMB = math.MaxInt64 },
		func(q *DestinationQuote) { q.Sizing.Profiles[1].ScratchDiskMB = 0 },
		func(q *DestinationQuote) { q.TransferDiskMB = math.MaxInt64 },
		func(q *DestinationQuote) { q.Sizing.InodesPerSKU = nil },
		func(q *DestinationQuote) { q.Sizing.InodesPerSKU[0] = math.MaxInt64 },
		func(q *DestinationQuote) { q.Sizing.InodesPerSKU[1] = 0 },
	} {
		q, err := testDestinationConfig().quote(items)
		require.NoError(t, err)
		alter(&q)
		_, err = q.charge(items)
		require.Error(t, err)
	}
	scratch, err := testDestinationConfig().quote(items)
	require.NoError(t, err)
	scratch.Sizing.Profiles = scratch.Sizing.Profiles[1:]
	scratch.Sizing.InodesPerSKU = scratch.Sizing.InodesPerSKU[1:]
	charge, err := scratch.charge(items[1:])
	require.ErrorContains(t, err, "no durable storage")
	require.Zero(t, charge)
	cfg := testDestinationConfig()
	cfg.Resolve = func([]backend.LeaseItem) (DestinationSizing, error) {
		return DestinationSizing{}, errors.New("unknown SKU")
	}
	_, err = cfg.quote(items)
	require.ErrorContains(t, err, "unknown SKU")
}

func TestDestinationRecoveryRefusesOverflowingLiveReset(t *testing.T) {
	f := newDestinationFixture(t, testDestinationConfig())
	c, _ := f.commands(t, f.request(t))
	_, err := f.store.ReserveDestination(c)
	require.NoError(t, err)
	before := f.pool.Stats()
	require.Error(t, f.pool.Reset([]ResourceAllocation{{LeaseUUID: uuid.NewString(), CPUCores: 1, MemoryMB: 1, DiskMB: math.MaxInt64}}))
	require.Equal(t, before, f.pool.Stats())
}

func TestDestinationBudgetsAreSharedUntilExactRefund(t *testing.T) {
	for _, limited := range []string{"slots", "recovery", "inodes", "disk"} {
		t.Run(limited, func(t *testing.T) {
			cfg := testDestinationConfig()
			cfg.Pool = destinationPoolForTest(20, 16384, 8192, nil)
			cfg.MaxBookings, cfg.RecoveryDiskMB, cfg.Inodes = 2, 4096, 424
			switch limited {
			case "slots":
				cfg.MaxBookings--
			case "recovery":
				cfg.RecoveryDiskMB--
			case "inodes":
				cfg.Inodes--
			case "disk":
				require.NoError(t, cfg.Pool.SetRetainedDisk(8192-2*2116+1))
			}
			f := newDestinationFixture(t, cfg)
			first, cancel := f.commands(t, f.request(t))
			second, _ := f.commands(t, f.request(t))
			a, err := f.store.ReserveDestination(first)
			require.NoError(t, err)
			before := f.pool.Stats()
			_, err = f.store.ReserveDestination(second)
			require.Error(t, err)
			require.Equal(t, before, f.pool.Stats())
			require.NoError(t, f.store.AbortDestination(cancel))
			b, err := f.store.ReserveDestination(second)
			require.NoError(t, err)
			require.Greater(t, b.Fence(), a.Fence())
			require.NoError(t, f.store.AbortDestination(cancel))
			require.Equal(t, before, f.pool.Stats())
			require.Equal(t, int64(212), f.pool.destinations.total.inodes)
			require.Equal(t, int64(2048), f.pool.destinations.total.recoveryDiskMB)
			require.NoError(t, f.store.Healthy())
		})
	}
}

func TestDestinationReplayAndSourceExclusionAcrossMultipleHolds(t *testing.T) {
	cfg := testDestinationConfig()
	cfg.Pool = destinationPoolForTest(10, 8192, 8192, nil)
	cfg.MaxBookings, cfg.RecoveryDiskMB, cfg.Inodes = 2, 4096, 424
	f := newDestinationFixture(t, cfg)
	a := f.request(t)
	first, cancel := f.commands(t, a)
	rival := a.Clone()
	rival.Source.Intent = nextSourceRequest(t, rival.Source.Intent)
	competing, _ := f.commands(t, rival)
	b := f.request(t)
	b.Source.Intent.Tenant = "tenant-b"
	second, _ := f.commands(t, b)
	_, err := f.store.ReserveDestination(first)
	require.NoError(t, err)
	_, err = f.store.ReserveDestination(competing)
	require.ErrorContains(t, err, "duplicate destination claim")
	_, err = f.store.ReserveDestination(second)
	require.NoError(t, err)
	require.Equal(t, 2, f.pool.destinations.budget.rows)
	before := f.pool.Stats()
	require.Equal(t, 5.0, before.AllocatedCPU)
	require.Equal(t, int64(4232), before.AllocatedDiskMB)
	require.Equal(t, 2.5, f.pool.TenantStats("tenant-a").AllocatedCPU)
	require.Equal(t, 2.5, f.pool.TenantStats("tenant-b").AllocatedCPU)
	require.NoError(t, f.store.AbortDestination(cancel))
	require.Zero(t, f.pool.TenantStats("tenant-a").AllocatedCPU)
	require.Equal(t, 2.5, f.pool.TenantStats("tenant-b").AllocatedCPU)
	require.NoError(t, f.store.Healthy())
}

func TestDestinationUnknownReplayHistoryCannotBeRecreated(t *testing.T) {
	f := newDestinationFixture(t, testDestinationConfig())
	reserve, cancel := f.commands(t, f.request(t))
	require.NoError(t, f.store.AbortDestination(cancel))
	before := f.pool.Stats()
	require.NoError(t, f.store.update(func(tx *bolt.Tx) error {
		return tx.DeleteBucket(migrationDestinationsBucket)
	}))
	_, err := f.store.ReserveDestination(reserve)
	require.ErrorContains(t, err, "sequence")
	require.Equal(t, before, f.pool.Stats())
	require.Empty(t, f.pool.destinations.held)
}
