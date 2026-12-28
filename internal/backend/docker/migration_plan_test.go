package docker

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
)

type plannedCase struct {
	fitCase
	sourceID    migration.ProtectedSource
	destination migration.Target
	booked      shared.DestinationQuote
}

func planCase(t *testing.T) plannedCase {
	t.Helper()
	return planWithFitCase(t, migrationFitCase(t))
}

func planWithFitCase(t *testing.T, f fitCase) plannedCase {
	t.Helper()
	const secret = "test-plan-only-migration-source-record"
	keys, err := hmacauth.NewVerifyKeys(secret, "")
	require.NoError(t, err)
	verifier, authority, err := migration.NewBoundary(keys)
	require.NoError(t, err)
	b, _ := newBackendWithRetention(t)
	store, err := newBoundRetentionStoreForTest(t, shared.RetentionStoreConfig{DBPath: filepath.Join(t.TempDir(), "retention.db"), MigrationAuthority: authority})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	bindBackendToRetentionFixtureStore(t, b, store)
	q := shared.DestinationQuote{Sizing: f.sizing(), PolicyRevision: 9, TransferDiskMB: 64, TransferInodes: 100}
	destination := migration.Peer{Backend: "other", StorageID: uuid.NewString()}
	plan, _, _ := pinTestPlan(t, b, f, destination, q, verifier, secret, 0)
	return plan
}

func pinTestPlan(t *testing.T, b *Backend, f fitCase, destination migration.Peer, q shared.DestinationQuote,
	verifier migration.Verifier, secret string, layoutBytes int) (plannedCase, shared.RetainedSourcePin, migration.DestinationRequest) {
	t.Helper()
	store := b.retentionStore
	f.source.CreatedAt = time.Now()
	entry := putActiveRetentionViaSettlement(t, store, f.source)
	old, err := json.Marshal(entry.ResourceProfiles)
	require.NoError(t, err)
	hash := sha256.Sum256(old)
	quoteHash, err := q.Digest()
	require.NoError(t, err)
	target := migration.Target{LayoutBytes: layoutBytes, Items: f.target, DestinationQuoteSHA256: quoteHash, SourceProfilesSHA256: hex.EncodeToString(hash[:]), PolicyRevision: q.PolicyRevision}
	revision, err := target.Digest()
	require.NoError(t, err)
	id, err := migration.ParseID(uuid.NewString())
	require.NoError(t, err)
	observed, err := store.ObserveRetainedSource(migration.Intent{Version: migration.Version, MigrationID: id, ProviderUUID: entry.ProviderUUID,
		Tenant: entry.Tenant, SourceLease: entry.OriginalLeaseUUID, PlacementRevision: 2, Source: migration.Peer{Backend: b.storageAuthority.BackendName(), StorageID: b.storageIdentity.String()},
		Destination: destination, IntentSHA256: revision})
	require.NoError(t, err)
	body, err := json.Marshal(observed)
	require.NoError(t, err)
	path, err := backendidentity.BoundPath(b.storageIdentity, migration.PinPath)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.SignRequest(secret, req, body))
	cmd, err := verifier.VerifyPin(req, body)
	require.NoError(t, err)
	pin, err := b.closeSettlement.PinRetainedSource(cmd)
	require.NoError(t, err)
	protected, err := b.closeSettlement.ObserveExportSource(pin, target)
	require.NoError(t, err)
	f.source, err = store.PinnedSource(pin)
	require.NoError(t, err)
	return plannedCase{fitCase: f, sourceID: protected, destination: target, booked: q}, pin,
		migration.DestinationRequest{Source: observed, Target: target}
}

func (f plannedCase) layout() (transferPlan, error) {
	plan, _, err := planTransfer(f.sourceID, f.source, f.images, f.destination, f.booked)
	return plan, err
}

func (f plannedCase) scope(t *testing.T) migration.Transfer {
	t.Helper()
	p, err := f.layout()
	require.NoError(t, err)
	return migration.Transfer{Source: f.sourceID, DestinationFence: 4, LayoutSHA256: hex.EncodeToString(p.plannedLayout.layoutDigest[:]), Volume: 1, Epoch: 1}
}

func TestMigrationPlanJoinsProtectedSetAndOrderedVolume(t *testing.T) {
	f := planCase(t)
	p, err := f.layout()
	require.NoError(t, err)
	scope := f.scope(t)
	for i := 0; i < 2; i++ {
		scope.Volume = i + 1
		picked, err := p.selectInstance(scope)
		require.NoError(t, err)
		require.Equal(t, scope, picked.instanceScope)
		require.Equal(t, 2, picked.durableCount, "exclude the service without a volume")
		require.Equal(t, "db", picked.instanceVolume.durableService)
		require.Equal(t, i, picked.instanceVolume.serviceIndex)
		require.Equal(t, retainedName(canonicalVolumeName(f.source.OriginalLeaseUUID, "db", i)), picked.instanceVolume.retainedInstanceName.value())
	}
	for _, edit := range []func(*migration.Transfer){
		func(v *migration.Transfer) { v.Volume = 3 }, // there are three instances but only two durable volumes
		func(v *migration.Transfer) { v.Volume = 0 },
		func(v *migration.Transfer) { v.LayoutSHA256 = strings.Repeat("f", 64) },
		func(v *migration.Transfer) { v.Source.SourceFence++ },
		func(v *migration.Transfer) { v.Source.Generation++ },
		func(v *migration.Transfer) { v.Source.Intent.Destination.StorageID = uuid.NewString() },
		func(v *migration.Transfer) { v.Source.Intent.PlacementRevision++ },
		func(v *migration.Transfer) { v.Source.OriginSHA256 = strings.Repeat("b", 64) },
		func(v *migration.Transfer) { v.DestinationFence = 0 },
		func(v *migration.Transfer) { v.Epoch = 0 },
	} {
		bad := scope
		edit(&bad)
		picked, err := p.selectInstance(bad)
		require.ErrorIs(t, err, shared.ErrTransferConflict)
		require.Zero(t, picked)
	}
	_, err = (transferPlan{}).selectInstance(scope)
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	// Detached results cannot change through the caller's input slices.
	selected, err := p.selectInstance(scope)
	require.NoError(t, err)
	f.source.RetainedVolumeNames[0] = "foreign"
	f.profiles[0].DiskMB = 12
	f.booked.Sizing.InodesPerSKU[0]++
	delete(f.images.services, "db")
	again, err := p.selectInstance(scope)
	require.NoError(t, err)
	require.Equal(t, selected, again)
}

func TestMigrationPlanRejectsForeignMetadata(t *testing.T) {
	for name, change := range map[string]func(*plannedCase){
		"stale generation":            func(f *plannedCase) { f.source.Generation-- },
		"same generation changed row": func(f *plannedCase) { f.source.CreatedAt = f.source.CreatedAt.Add(time.Second) },
		"unprotected":                 func(f *plannedCase) { f.source.Status = shared.RetentionStatusActive; f.source.MigrationKey = "" },
		"foreign key":                 func(f *plannedCase) { f.source.MigrationKey = "another" },
		"different quota":             func(f *plannedCase) { f.booked.Sizing.InodesPerSKU[0]++ },
		"changed overhead":            func(f *plannedCase) { f.booked.TransferDiskMB++ },
		"changed policy":              func(f *plannedCase) { f.booked.PolicyRevision++ },
		"different service order":     func(f *plannedCase) { slices.Reverse(f.destination.Items) },
		"changed profile":             func(f *plannedCase) { f.source.ResourceProfiles[0].DiskMB-- },
		"tenant":                      func(f *plannedCase) { f.source.Tenant = "other" },
		"changed manifest":            func(f *plannedCase) { f.source.StackManifest.Services["db"].User = "123" },
	} {
		t.Run(name, func(t *testing.T) {
			f := planCase(t)
			change(&f)
			p, err := f.layout()
			require.ErrorIs(t, err, shared.ErrTransferConflict)
			require.Zero(t, p)
		})
	}
}
