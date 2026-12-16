package shared

import (
	"bytes"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
)

func (f *destinationFixture) liveRequest(t *testing.T) migration.RunningDestinationRequest {
	t.Helper()
	r := f.request(t)
	return migration.RunningDestinationRequest{
		Origin: migration.RunningOrigin{
			Source: migration.RunningSource{
				Intent: r.Source.Intent, ReleaseVersion: 1,
				ReleaseSHA256: strings.Repeat("b", 64), HeadSHA256: strings.Repeat("c", 64),
			},
			SourceFence: 4,
		}, Target: r.Target,
	}
}

func (f *destinationFixture) signed(t *testing.T, msg any, action string) (*http.Request, []byte) {
	t.Helper()
	body, err := json.Marshal(msg)
	require.NoError(t, err)
	path, err := backendidentity.BoundPath(f.stores.storage.ID(), action)
	require.NoError(t, err)
	r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	r.Header.Set(hmacauth.SignatureHeader, hmacauth.SignRequest(migrationSecret, r, body))
	return r, body
}

func (f *destinationFixture) liveCommands(t *testing.T, r migration.RunningDestinationRequest) (migration.ReserveRunningDestination, migration.AbortRunningDestination) {
	t.Helper()
	hold, err := f.verifier.VerifyReserveRunningDestination(f.signed(t, r, migration.ReserveRunningDestinationPath))
	require.NoError(t, err)
	abort, err := f.verifier.VerifyAbortRunningDestination(f.signed(t, r, migration.AbortRunningDestinationPath))
	require.NoError(t, err)
	return hold, abort
}

func (f *destinationFixture) bind(t *testing.T, stop migration.StoppedSource) migration.BindDestination {
	t.Helper()
	cmd, err := f.verifier.VerifyBindDestination(f.signed(t, stop, migration.BindDestinationPath))
	require.NoError(t, err)
	return cmd
}

func destinationStopForTest(r migration.RunningDestinationRequest, fence uint64) migration.StoppedSource {
	return migration.StoppedSource{
		Close: migration.CloseBinding{
			Source: r.Origin.Source, SourceFence: r.Origin.SourceFence, DestinationFence: fence,
			TransactionSHA256: strings.Repeat("d", 64),
		},
		CloseIntentID: uuid.NewString(), RetentionFence: 17, Generation: 3, RowSHA256: strings.Repeat("a", 64),
	}
}

// Compare durable bytes and fence allocation as well as the full resource
// and journal projections. Used only while all racing commands are joined.
func (f *destinationFixture) snapshot(t *testing.T) map[string]any {
	t.Helper()
	out := map[string]any{
		"stats": f.pool.Stats(), "total": f.pool.destinations.total,
		"budget": f.pool.destinations.budget, "tenant": f.pool.TenantStats("tenant-a"),
	}
	require.NoError(t, f.store.view(func(tx *bolt.Tx) error {
		journal := tx.Bucket(migrationDestinationsBucket)
		if journal == nil {
			return nil
		}
		out["sequence"] = journal.Sequence()
		return journal.ForEach(func(k, v []byte) error {
			out[string(k)] = bytes.Clone(v)
			return nil
		})
	}))
	return out
}

func TestRunningDestinationJoinsBothStoresAcrossRestart(t *testing.T) {
	for _, tier := range []SKUResourceSnapshot{
		{SKU: "large", CPUCores: 2, MemoryMB: 1024, DiskMB: 2048},
		{SKU: "small", CPUCores: 1, MemoryMB: 512, DiskMB: 1024},
		{SKU: "micro", CPUCores: .5, MemoryMB: 256, DiskMB: 512},
	} {
		t.Run(tier.SKU, func(t *testing.T) {
			a := newRunningFixture(t, oneRunningSlot())
			cfg := testDestinationConfig()
			cfg.Resolve = func([]backend.LeaseItem) (DestinationSizing, error) {
				return DestinationSizing{Profiles: []SKUResourceSnapshot{tier}, InodesPerSKU: []int64{101}}, nil
			}
			b := newDestinationFixture(t, cfg)
			spec := seedCloseSettlementRelease(t, a.stores, "both-stores")
			items := []backend.LeaseItem{{ServiceName: "app", SKU: tier.SKU, Quantity: 1}}
			quote, err := b.store.QuoteDestination(items)
			require.NoError(t, err)
			digest, err := quote.Digest()
			require.NoError(t, err)
			profiles, err := json.Marshal(spec.ResourceProfiles)
			require.NoError(t, err)
			target := migration.Target{Items: items, PolicyRevision: quote.PolicyRevision, DestinationQuoteSHA256: digest, SourceProfilesSHA256: sourceDigest(profiles)}
			intent := a.observe(t, spec).Intent
			intent.Destination.StorageID = b.stores.storage.ID().String()
			intent.IntentSHA256, err = target.Digest()
			require.NoError(t, err)
			live, err := a.settlement.ObserveRunningSource(intent)
			require.NoError(t, err)
			pin, err := a.settlement.PinRunningSource(a.pin(t, live))
			require.NoError(t, err)
			r := migration.RunningDestinationRequest{Origin: migration.RunningOrigin{Source: live, SourceFence: pin.Fence()}, Target: target}
			reserve, _ := b.liveCommands(t, r)
			held, err := b.store.ReserveRunningDestination(reserve)
			require.NoError(t, err)
			charged := b.pool.destinations.total
			require.Equal(t, destinationCharge{
				resources: ResourceAllocation{CPUCores: tier.CPUCores, MemoryMB: tier.MemoryMB, DiskMB: tier.DiskMB + 4},
				instances: 1, inodes: 103, recoveryDiskMB: tier.DiskMB,
			}, charged)
			// B loses its reply and restarts with all new admissions disabled.
			prepaid := b.pool.destinations.budget
			b.reopen(t, DestinationConfig{Pool: destinationPoolForTest(1, 1, 1, nil)})
			require.Equal(t, prepaid, b.pool.destinations.budget)
			require.Equal(t, charged, b.pool.destinations.total)
			_, _, err = b.store.ReservedRunningDestination(held)
			require.Error(t, err)
			fresh, _ := b.liveCommands(t, r)
			again, err := b.store.ReserveRunningDestination(fresh)
			require.NoError(t, err)
			require.Equal(t, held.Fence(), again.Fence())
			for range 2 {
				got, prices, err := b.store.ReservedRunningDestination(again)
				require.NoError(t, err)
				require.Equal(t, r, got)
				require.Equal(t, quote, prices)
				clear(got.Target.Items)
				clear(prices.Sizing.Profiles)
			}

			// Only after B holds the full new footprint does A accept the
			// close commitment. Complete the real protected close journal.
			binding := runningBinding(live, pin)
			binding.DestinationFence = again.Fence()
			require.NoError(t, a.settlement.ArmRunningClose(pin, a.arm(t, binding)))
			claim, err := advanceCloseGenerationForTest(a.settlement, admitSettlementClose(t, a.settlement, spec.LeaseUUID, false))
			require.NoError(t, err)
			ok, err := a.settlement.RecordRetention(claim, "", []string{"fred-retained-" + spec.LeaseUUID + "-app-0"})
			require.NoError(t, err)
			require.True(t, ok)
			proof, err := a.settlement.ProveRetention(claim)
			require.NoError(t, err)
			require.NoError(t, a.stores.releases.deleteCloseHistory(claim))
			_, err = completeRetainedForTest(a.settlement, claim, proof)
			require.NoError(t, err)
			a.reopen(t, RunningSourceConfig{})
			stop, err := a.settlement.ObserveStoppedSource(binding)
			require.NoError(t, err)
			cohort, err := a.settlement.BindStoppedSource(a.bindStopped(t, stop))
			require.NoError(t, err)
			require.Equal(t, stop.RetentionFence, cohort.Fence())
			bound, err := b.store.BindRunningDestination(again, b.bind(t, stop))
			require.NoError(t, err)
			require.Equal(t, charged, b.pool.destinations.total)
			confirmed, err := b.store.DestinationBinding(bound)
			require.NoError(t, err)
			require.Equal(t, stop, confirmed)
			checkBoundTransfer(t, a, b, cohort, bound, stop, target)
			require.NoError(t, b.store.Healthy())

			protected, err := stop.Protected()
			require.NoError(t, err)
			scope := transferExample(protected, stop.Close.DestinationFence)
			oldGrant := b.receive(t, scope)
			// Both bindings must be recovered by exact signed redelivery.
			b.reopen(t, DestinationConfig{Pool: destinationPoolForTest(1, 1, 1, nil)})
			_, err = b.store.DestinationBinding(bound)
			require.Error(t, err)
			fresh, abort := b.liveCommands(t, r)
			restored, err := b.store.ReserveRunningDestination(fresh)
			require.NoError(t, err)
			saved := b.snapshot(t)
			recovered, err := b.store.BindRunningDestination(restored, b.bind(t, stop))
			require.NoError(t, err)
			require.Equal(t, saved, b.snapshot(t))
			confirmed, err = b.store.DestinationBinding(recovered)
			require.NoError(t, err)
			require.Equal(t, stop, confirmed)
			newGrant := b.receive(t, scope)
			_, err = b.store.InspectBoundImport(bound, newGrant)
			require.Error(t, err)
			_, err = b.store.InspectBoundImport(recovered, oldGrant)
			require.Error(t, err)
			gotTransfer, err := b.store.InspectBoundImport(recovered, newGrant)
			require.NoError(t, err)
			require.Equal(t, scope, gotTransfer)
			require.Equal(t, saved, b.snapshot(t))
			require.NoError(t, b.store.AbortRunningDestination(abort))
			afterAbort := b.snapshot(t)
			_, err = b.store.InspectBoundImport(recovered, newGrant)
			require.Error(t, err)
			require.Equal(t, afterAbort, b.snapshot(t))
			require.Zero(t, b.pool.destinations.total)
			_, err = b.store.DestinationBinding(recovered)
			require.Error(t, err)
			_, err = a.stores.retentions.PinnedSource(cohort)
			require.NoError(t, err)
		})
	}
}

func TestRunningDestinationRefusesForeignAndChangedEvidence(t *testing.T) {
	for _, a := range []any{RunningDestinationReservation{}, DestinationReservation{}, BoundDestination{}} {
		for _, b := range []any{RunningDestinationReservation{}, DestinationReservation{}, BoundDestination{}} {
			if reflect.TypeOf(a) != reflect.TypeOf(b) {
				require.False(t, reflect.TypeOf(a).ConvertibleTo(reflect.TypeOf(b)))
			}
		}
	}
	f := newDestinationFixture(t, testDestinationConfig())
	r := f.liveRequest(t)
	hold, abort := f.liveCommands(t, r)
	receipt, err := f.store.ReserveRunningDestination(hold)
	require.NoError(t, err)
	copied := receipt
	stop := destinationStopForTest(r, receipt.Fence())
	bind := f.bind(t, stop)
	other := newDestinationFixture(t, testDestinationConfig())
	before := f.snapshot(t)
	_, err = f.store.ReserveRunningDestination(migration.ReserveRunningDestination{})
	require.Error(t, err)
	require.Error(t, f.store.AbortRunningDestination(migration.AbortRunningDestination{}))
	_, err = f.store.BindRunningDestination(receipt, migration.BindDestination{})
	require.Error(t, err)
	_, err = f.store.BindRunningDestination(RunningDestinationReservation{}, bind)
	require.Error(t, err)
	_, err = other.store.BindRunningDestination(receipt, bind)
	require.Error(t, err)
	_, err = f.store.DestinationBinding(BoundDestination{})
	require.Error(t, err)
	foreign, err := other.verifier.VerifyBindDestination(f.signed(t, stop, migration.BindDestinationPath))
	require.NoError(t, err)
	_, err = f.store.BindRunningDestination(receipt, foreign)
	require.Error(t, err)
	for _, change := range []func(*migration.StoppedSource){
		func(s *migration.StoppedSource) { s.Close.SourceFence++ },
		func(s *migration.StoppedSource) { s.Close.DestinationFence++ },
		func(s *migration.StoppedSource) { s.Close.Source.ReleaseVersion++ },
		func(s *migration.StoppedSource) { s.Close.Source.HeadSHA256 = strings.Repeat("e", 64) },
		func(s *migration.StoppedSource) { s.Close.Source.Intent.Source.StorageID = uuid.NewString() },
		func(s *migration.StoppedSource) { s.Close.Source.Intent.PlacementRevision++ },
	} {
		bad := stop
		change(&bad)
		none, err := f.store.BindRunningDestination(receipt, f.bind(t, bad))
		require.Error(t, err)
		require.Zero(t, none)
	}
	changed := r
	changed.Origin.SourceFence++
	rival, revoke := f.liveCommands(t, changed)
	_, err = f.store.ReserveRunningDestination(rival)
	require.Error(t, err)
	require.Error(t, f.store.AbortRunningDestination(revoke))
	require.Equal(t, before, f.snapshot(t))

	bound, err := f.store.BindRunningDestination(receipt, bind)
	require.NoError(t, err)
	saved := f.snapshot(t)
	for _, change := range []func(*migration.StoppedSource){
		func(s *migration.StoppedSource) { s.Close.TransactionSHA256 = strings.Repeat("b", 64) },
		func(s *migration.StoppedSource) { s.RetentionFence++ },
		func(s *migration.StoppedSource) { s.CloseIntentID = uuid.NewString() },
		func(s *migration.StoppedSource) { s.Generation++ },
		func(s *migration.StoppedSource) { s.RowSHA256 = strings.Repeat("c", 64) },
	} {
		bad := stop
		change(&bad)
		none, err := f.store.BindRunningDestination(copied, f.bind(t, bad))
		require.Error(t, err)
		require.Zero(t, none)
	}
	require.Equal(t, saved, f.snapshot(t))
	require.NoError(t, f.store.AbortRunningDestination(abort))
	canceled := f.snapshot(t)
	require.NoError(t, f.store.AbortRunningDestination(abort))
	_, err = f.store.ReserveRunningDestination(hold)
	require.Error(t, err)
	_, err = f.store.BindRunningDestination(copied, bind)
	require.Error(t, err)
	_, err = f.store.DestinationBinding(bound)
	require.Error(t, err)
	require.Equal(t, canceled, f.snapshot(t))
}

// Both fixture origins price two database instances and one diskless
// instance before the image layout is known.
const fixtureImportAllowance = importSetAllowance + 3*importMemberAllowance
const fixtureWaitingAllowance = stoppedExtensionAllowance + fixtureImportAllowance

func TestRunningDestinationPrepaysBinding(t *testing.T) {
	f := newDestinationFixture(t, testDestinationConfig())
	r := f.liveRequest(t)
	hold, _ := f.liveCommands(t, r)
	receipt, err := f.store.ReserveRunningDestination(hold)
	require.NoError(t, err)
	key := r.Origin.Source.Intent.Key()
	reserved := f.pool.destinations.budget.bytes
	raw := f.snapshot(t)[key].([]byte)
	require.Equal(t, int64(len(key)+len(raw)+fixtureWaitingAllowance), reserved)
	// Bind the widest legal extension at both the last row and byte limits.
	require.Equal(t, 1, f.pool.destinations.budget.rows)
	f.pool.destinations.budget.limits.maxRows = 1
	f.pool.destinations.budget.limits.maxTotalBytes = reserved
	f.pool.destinations.budget.limits.maxRecordBytes = len(raw) + fixtureWaitingAllowance
	stop := destinationStopForTest(r, receipt.Fence())
	stop.RetentionFence, stop.Generation = math.MaxUint64, math.MaxInt
	_, err = f.store.BindRunningDestination(receipt, f.bind(t, stop))
	require.NoError(t, err)
	require.LessOrEqual(t, f.pool.destinations.budget.bytes, reserved)
	require.Equal(t, 1, f.pool.destinations.budget.rows)
	require.Equal(t, receipt.Fence(), f.snapshot(t)["sequence"])
	bound := f.snapshot(t)[key].([]byte)
	require.Equal(t, int64(len(key)+len(bound)+fixtureImportAllowance), f.pool.destinations.budget.bytes)

	for _, limit := range []string{"total", "row"} {
		t.Run(limit, func(t *testing.T) {
			b := newDestinationFixture(t, testDestinationConfig())
			r := b.liveRequest(t)
			hold, _ := b.liveCommands(t, r)
			// The pending row fits. Only the future extension is short.
			if limit == "total" {
				b.pool.destinations.budget.limits.maxTotalBytes = reserved - 1
			} else {
				b.pool.destinations.budget.limits.maxRecordBytes = len(raw) + fixtureWaitingAllowance - 1
			}
			before := b.snapshot(t)
			none, err := b.store.ReserveRunningDestination(hold)
			require.ErrorContains(t, err, "insufficient destination journal space")
			require.Zero(t, none)
			require.Equal(t, before, b.snapshot(t))
		})
	}
}

func TestRunningDestinationRefundsWaitingAllowanceAcrossRestart(t *testing.T) {
	f := newDestinationFixture(t, testDestinationConfig())
	r := f.liveRequest(t)
	key := r.Origin.Source.Intent.Key()
	hold, cancel := f.liveCommands(t, r)
	receipt, err := f.store.ReserveRunningDestination(hold)
	require.NoError(t, err)
	before := f.snapshot(t)
	raw := before[key].([]byte)
	require.Equal(t, int64(len(key)+len(raw)+fixtureWaitingAllowance), f.pool.destinations.budget.bytes)
	require.Equal(t, fixtureWaitingAllowance, f.pool.destinations.held[key].growth)

	// Refund deterministically before binding. Only the replay tombstone
	// survives, with no prepaid suffix, charge or additional fence.
	require.NoError(t, f.store.AbortRunningDestination(cancel))
	after := f.snapshot(t)
	tombstone := after[key].([]byte)
	require.Less(t, len(tombstone), len(raw))
	require.Equal(t, int64(len(key)+len(tombstone)), f.pool.destinations.budget.bytes)
	require.Equal(t, 1, f.pool.destinations.budget.rows)
	require.Equal(t, receipt.Fence(), after["sequence"])
	require.Empty(t, f.pool.destinations.held)
	require.Zero(t, f.pool.destinations.total)
	_, err = f.store.BindRunningDestination(receipt, f.bind(t, destinationStopForTest(r, receipt.Fence())))
	require.Error(t, err)
	require.Equal(t, after, f.snapshot(t))

	f.reopen(t, testDestinationConfig())
	require.Equal(t, after, f.snapshot(t))
	delayed, replay := f.liveCommands(t, r)
	require.NoError(t, f.store.AbortRunningDestination(replay))
	_, err = f.store.ReserveRunningDestination(delayed)
	require.Error(t, err)
	require.Equal(t, after, f.snapshot(t))
}

func TestRunningDestinationCannotReplaceAnotherOrigin(t *testing.T) {
	for _, first := range []string{"live", "retained", "live canceled", "retained canceled"} {
		t.Run(first, func(t *testing.T) {
			f := newDestinationFixture(t, testDestinationConfig())
			live := f.liveRequest(t)
			old := migration.DestinationRequest{
				Source: migration.RetainedSource{Intent: live.Origin.Source.Intent, Generation: 1, RowSHA256: strings.Repeat("a", 64)},
				Target: live.Target,
			}
			left, abortLeft := f.liveCommands(t, live)
			right, abortRight := f.commands(t, old)
			switch first {
			case "live":
				_, err := f.store.ReserveRunningDestination(left)
				require.NoError(t, err)
			case "live canceled":
				require.NoError(t, f.store.AbortRunningDestination(abortLeft))
			case "retained":
				_, err := f.store.ReserveDestination(right)
				require.NoError(t, err)
			case "retained canceled":
				require.NoError(t, f.store.AbortDestination(abortRight))
			}
			before := f.snapshot(t)
			f.reopen(t, testDestinationConfig())
			left, abortLeft = f.liveCommands(t, live)
			right, abortRight = f.commands(t, old)
			if strings.HasPrefix(first, "live") {
				_, err := f.store.ReserveDestination(right)
				require.Error(t, err)
				require.Error(t, f.store.AbortDestination(abortRight))
			} else {
				_, err := f.store.ReserveRunningDestination(left)
				require.Error(t, err)
				require.Error(t, f.store.AbortRunningDestination(abortLeft))
			}
			if strings.HasSuffix(first, "canceled") {
				_, err := f.store.ReserveRunningDestination(left)
				require.Error(t, err)
				_, err = f.store.ReserveDestination(right)
				require.Error(t, err)
			}
			require.Equal(t, before, f.snapshot(t))
		})
	}
}

func TestRunningDestinationConcurrentBindAndRefund(t *testing.T) {
	f := newDestinationFixture(t, testDestinationConfig())
	r := f.liveRequest(t)
	reserve, abort := f.liveCommands(t, r)
	receipt, err := f.store.ReserveRunningDestination(reserve)
	require.NoError(t, err)
	stop := destinationStopForTest(r, receipt.Fence())
	cmd := f.bind(t, stop)
	type result struct {
		hold BoundDestination
		err  error
	}
	start := make(chan struct{})
	answers := make(chan result, 2)
	cancels := make(chan error, 2)
	for range 2 {
		go func() {
			<-start
			bound, err := f.store.BindRunningDestination(receipt, cmd)
			answers <- result{bound, err}
		}()
		go func() {
			<-start
			cancels <- f.store.AbortRunningDestination(abort)
		}()
	}
	close(start)
	for range 2 {
		require.NoError(t, <-cancels)
	}
	for range 2 {
		answer := <-answers
		if answer.err != nil {
			require.Zero(t, answer.hold)
		} else {
			_, err := f.store.DestinationBinding(answer.hold)
			require.Error(t, err)
		}
	}
	require.Zero(t, f.pool.destinations.total)
	require.Empty(t, f.pool.destinations.held)
	require.Equal(t, 1, f.pool.destinations.budget.rows)
	require.Equal(t, uint64(1), f.snapshot(t)["sequence"])
	next := f.liveRequest(t)
	second, _ := f.liveCommands(t, next)
	successor, err := f.store.ReserveRunningDestination(second)
	require.NoError(t, err)
	require.Equal(t, uint64(2), successor.Fence())
	now := f.snapshot(t)
	require.NoError(t, f.store.AbortRunningDestination(abort))
	_, err = f.store.BindRunningDestination(receipt, cmd)
	require.Error(t, err)
	require.Equal(t, now, f.snapshot(t))
}

func TestRunningDestinationRejectsCorruptExtension(t *testing.T) {
	for _, kind := range []string{"both", "neither", "missing", "unbound", "invalid"} {
		t.Run(kind, func(t *testing.T) {
			f := newDestinationFixture(t, testDestinationConfig())
			request := f.liveRequest(t)
			reserve, abort := f.liveCommands(t, request)
			held, err := f.store.ReserveRunningDestination(reserve)
			require.NoError(t, err)
			stop := destinationStopForTest(request, held.Fence())
			bound, err := f.store.BindRunningDestination(held, f.bind(t, stop))
			require.NoError(t, err)
			before := f.pool.Stats()
			require.NoError(t, f.store.update(func(tx *bolt.Tx) error {
				journal := tx.Bucket(migrationDestinationsBucket)
				key := []byte(request.Origin.Source.Intent.Key())
				var record destinationRecord
				if err := json.Unmarshal(journal.Get(key), &record); err != nil {
					return err
				}
				switch kind {
				case "both":
					record.Source = &migration.RetainedSource{Intent: request.Origin.Source.Intent, Generation: 1, RowSHA256: stop.RowSHA256}
				case "neither":
					record.Running = nil
				case "missing":
					record.Booking.Stopped = nil
				case "unbound":
					record.Phase = destinationWaiting
				case "invalid":
					record.Booking.Stopped.RetentionFence = 0
				}
				raw, err := json.Marshal(record)
				if err != nil {
					return err
				}
				return journal.Put(key, raw)
			}))
			_, err = f.store.DestinationBinding(bound)
			require.Error(t, err)
			require.Error(t, f.store.AbortRunningDestination(abort))
			require.Equal(t, before, f.pool.Stats())
			require.Error(t, f.store.Healthy())
			require.NoError(t, f.store.Close())
			_, err = OpenIdentityBoundRetentionStore(RetentionStoreConfig{
				DBPath: f.stores.retentionPath, Destination: testDestinationConfig(),
			}, f.stores.storage, f.stores.gate)
			require.Error(t, err)
		})
	}
}
