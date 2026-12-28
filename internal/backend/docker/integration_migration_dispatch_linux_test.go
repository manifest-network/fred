//go:build integration && amd64

package docker

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/transfertest"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

type transferHost struct {
	journalPath string
	pool        *shared.ResourcePool
	backend     *Backend
	authority   migration.Authority
	verifier    migration.Verifier
	key         string
}

func localTransferHost(t *testing.T, name string, cfg shared.DestinationConfig) transferHost {
	t.Helper()
	return openTransferHost(t, name, filepath.Join(t.TempDir(), "retention.db"), cfg)
}

func openTransferHost(t *testing.T, name, path string, cfg shared.DestinationConfig) transferHost {
	t.Helper()
	secret := "test-only-local-transfer-journal-" + name
	keys, err := hmacauth.NewVerifyKeys(secret, "")
	require.NoError(t, err)
	verifier, authority, err := migration.NewBoundary(keys)
	require.NoError(t, err)
	b, _ := newBackendWithRetention(t)
	store, err := namedRetentionFixture(t, name, shared.RetentionStoreConfig{
		DBPath:             path,
		MigrationAuthority: authority, Destination: cfg,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	bindBackendToRetentionFixtureStore(t, b, store)
	return transferHost{backend: b, authority: authority, verifier: verifier, key: secret, journalPath: path, pool: cfg.Pool}
}

func (h transferHost) signed(t *testing.T, action string, msg any) (*http.Request, []byte) {
	t.Helper()
	body, err := json.Marshal(msg)
	require.NoError(t, err)
	path, err := backendidentity.BoundPath(h.backend.StorageIdentity(), action)
	require.NoError(t, err)
	r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	r.Header.Set(hmacauth.SignatureHeader, hmacauth.SignRequest(h.key, r, body))
	return r, body
}

func transferBooking(f fitCase) shared.DestinationConfig {
	return shared.DestinationConfig{
		Pool: shared.NewResourcePool(8, 8192, 4096, func(string) (shared.SKUProfile, error) {
			return shared.SKUProfile{CPUCores: 1, MemoryMB: 1024, DiskMB: f.profiles[0].DiskMB}, nil
		}, nil),
		PolicyRevision: 9, MaxBookings: 1, RecoveryDiskMB: 1024, Inodes: 4 * inodeHardFloor,
		TransferDiskMB: 64, TransferInodes: 100,
		Resolve: func([]backend.LeaseItem) (shared.DestinationSizing, error) { return f.sizing(), nil },
	}
}

func pairTransferHosts(t *testing.T, ctx context.Context, a, b transferHost, scope migration.Transfer,
	pin shared.RetainedSourcePin, target migration.Target, booking shared.DestinationReservation) (shared.PairedExport, shared.PairedImport, func() error) {
	t.Helper()
	peers := transfertest.Link(t, scope.Source.Intent, a.authority, b.authority)
	// A peer with valid grants cannot skip or repeat an instance.
	skipped := scope
	if scope.Volume == 1 {
		skipped.Volume = 2
	} else {
		skipped.Volume = 1
	}
	wrongSend, err := a.verifier.VerifyExport(a.signed(t, migration.ExportPath, skipped))
	require.NoError(t, err)
	wrongReceive, err := b.verifier.VerifyImport(b.signed(t, migration.ImportPath, skipped))
	require.NoError(t, err)
	unused, early := peers.Connect(t, ctx, wrongSend, wrongReceive)
	_, err = b.backend.retentionStore.AdmitRetainedImport(booking, early)
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	_ = unused.Close()
	_ = early.Close()

	sending, err := a.verifier.VerifyExport(a.signed(t, migration.ExportPath, scope))
	require.NoError(t, err)
	receiving, err := b.verifier.VerifyImport(b.signed(t, migration.ImportPath, scope))
	require.NoError(t, err)
	out, in := peers.Connect(t, ctx, sending, receiving)
	x, err := a.backend.closeSettlement.AdmitExport(pin, target, out)
	require.NoError(t, err)
	y, err := b.backend.retentionStore.AdmitRetainedImport(booking, in)
	require.NoError(t, err)
	type response struct {
		pair shared.PairedExport
		err  error
	}
	done := make(chan response, 1)
	go func() { v, err := x.Pair(ctx); done <- response{v, err} }()
	right, err := y.Pair(ctx)
	left := <-done
	require.NoError(t, left.err)
	require.NoError(t, err)
	return left.pair, right, out.Close
}

type transferRig struct {
	from, to string
	release  transfertest.Runtime
}

func newTransferRig(t *testing.T) transferRig {
	t.Helper()
	return transferRig{from: testutil.SetupXFSLoopback(t), to: testutil.SetupXFSLoopback(t), release: transfertest.Release(t)}
}

type transferTrial struct {
	destLayout                 shared.TransferLayout
	sourcePin                  shared.RetainedSourcePin
	bookedTarget               migration.Target
	drainSender                func(migration.DrainExport) error
	senderProbe, receiverProbe transfertest.WorkerProbe
	checkReceiverSpent         func(*testing.T) error
	checkSenderSpent           func(*testing.T) error
	closeExport                func() error
	cancelSender               context.CancelFunc
	cancelTransfer             context.CancelFunc
	ctx                        context.Context
	scope                      migration.Transfer
	source                     transferHost
	destination                transferHost
	retained, staging          *xfsVolumeManager
	names                      []managedVolumeName
	selected                   plannedInstance
	destPlan                   transferPlan
	receiver                   shared.ImportReceiver
	booking                    shared.DestinationReservation
	preparer                   importPreparer
	sourcePlan                 transferPlan
	reader                     exportReader
	runExport                  func(shared.SendRetained) error
	runReceiver                func(shared.ReceivePrivate) (shared.PrivateImportReceipt, error)
	checkRetained              func(t *testing.T, accountingHeld bool)
}

func (p transferTrial) unchanged(t *testing.T) {
	t.Helper()
	p.checkRetained(t, false)
}

// Use independent store authorities, XFS filesystems, cgroups and journal keys.
// Docker inventory and daemon identity are fixtures. Storage allocation,
// both worker launches, mTLS and comparison use the production owners.
func (rig transferRig) prepare(t *testing.T, oldMB, newMB int64) transferTrial {
	t.Helper()
	return rig.prepareWithLayout(t, oldMB, newMB, 0)
}

func (rig transferRig) prepareWithLayout(t *testing.T, oldMB, newMB int64, layoutBytes int) transferTrial {
	t.Helper()
	f := migrationFitCase(t)
	f.source.ResourceProfiles[0].DiskMB = oldMB
	f.profiles[0].DiskMB = newMB
	cfg := transferBooking(f)
	a := localTransferHost(t, "source", shared.DestinationConfig{})
	b := localTransferHost(t, "destination", cfg)
	target := migration.Peer{Backend: b.backend.storageAuthority.BackendName(), StorageID: b.backend.StorageIdentity().String()}
	quote, err := b.backend.retentionStore.QuoteDestination(f.target)
	require.NoError(t, err)
	planned, pin, request := pinTestPlan(t, a.backend, f, target, quote, a.verifier, a.key, layoutBytes)
	cmd, err := b.verifier.VerifyReserve(b.signed(t, migration.ReservePath, request))
	require.NoError(t, err)
	booking, err := b.backend.retentionStore.ReserveDestination(cmd)
	require.NoError(t, err)
	charged := cfg.Pool.Stats()
	require.Positive(t, charged.AllocatedDiskMB)
	require.False(t, charged.AccountingHeld)
	sourcePlan, err := planned.layout()
	require.NoError(t, err)
	destPlan, description, err := planTransfer(planned.sourceID, planned.source, planned.images, request.Target, quote)
	require.NoError(t, err)
	scope := migration.Transfer{Source: planned.sourceID, DestinationFence: booking.Fence(),
		LayoutSHA256: hex.EncodeToString(sourcePlan.plannedLayout.layoutDigest[:]), Volume: 1, Epoch: 1}
	require.NoError(t, scope.Validate())
	selected, err := destPlan.selectInstance(scope)
	require.NoError(t, err)
	x, names := createRetainedDisk(t, rig.from, sourcePlan, oldMB)
	parent, err := os.MkdirTemp(rig.to, "staging-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(parent)) })
	y := importTestManager(t, rig.to, parent)
	old := x.HostPath(names[0].value())
	require.NoError(t, os.WriteFile(filepath.Join(old, "data", "state"), []byte("retained bytes"), 0640))
	require.NoError(t, os.Link(filepath.Join(old, "data", "state"), filepath.Join(old, "data", "copy")))
	require.NoError(t, os.Symlink("state", filepath.Join(old, "data", "link")))
	a.backend.volumes = projectVolumeRead(x)
	b.backend.volumes = projectVolumeRead(y)
	a.backend.docker = &mockDockerClient{ListVolumeWritersFn: func(context.Context) ([]ContainerInfo, error) { return nil, nil }}
	read, err := newExportReader(storageMutationOperations{backend: a.backend, volumes: x})
	require.NoError(t, err)
	write, err := newImportPreparer(storageMutationOperations{backend: b.backend, volumes: y})
	require.NoError(t, err)
	intent := scope.Source.Intent
	require.NotEqual(t, x.scannedVolumeRoot.Device, y.scannedVolumeRoot.Device)
	sender, devA, sourceProbe := rig.release.MonitoredWorker(t, intent.Source, x.scannedVolumeRoot.Device)
	receiver, devB, destProbe := rig.release.MonitoredWorker(t, intent.Destination, y.scannedVolumeRoot.Device)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)
	left, right, closeExport := pairTransferHosts(t, ctx, a, b, scope, pin, request.Target, booking)
	sendCtx, cancelSender := context.WithCancel(ctx)
	t.Cleanup(cancelSender)

	retained, err := a.backend.retentionStore.PinnedSource(pin)
	require.NoError(t, err)
	return transferTrial{
		sourcePin: pin, bookedTarget: request.Target,
		drainSender: func(cmd migration.DrainExport) error {
			return a.backend.closeSettlement.ReconcileExportWorker(ctx, pin, request.Target, cmd, sender, devA)
		},
		senderProbe: sourceProbe, receiverProbe: destProbe, cancelTransfer: cancel,
		closeExport: closeExport, cancelSender: cancelSender,
		checkSenderSpent: func(t *testing.T) error {
			t.Helper()
			// A canceled dispatch context would reject even an unused claim.
			err := left.RunSender(t.Context(), sender, devA, func(context.Context, migration.Transfer, shared.SendPermit) (shared.PublishedSource, error) {
				t.Fatal("second attempt reached sender storage")
				return shared.PublishedSource{}, nil
			})
			require.Error(t, err)
			return err
		},
		checkReceiverSpent: func(t *testing.T) error {
			t.Helper()
			got, err := right.RunReceiver(t.Context(), receiver, devB, func(context.Context, migration.Transfer, shared.ReceivePermit) (shared.ComparedStage, error) {
				t.Fatal("second attempt reached receiver storage")
				return shared.ComparedStage{}, nil
			})
			require.Error(t, err)
			require.Zero(t, got)
			return err
		},
		ctx: ctx, scope: scope, source: a, retained: x, staging: y, names: names,
		destination: b, selected: selected, destPlan: destPlan, destLayout: description, preparer: write,
		reader: read, sourcePlan: sourcePlan, receiver: right.ReceiverOn(receiver, devB), booking: booking,
		runExport: func(send shared.SendRetained) error { return left.RunSender(sendCtx, sender, devA, send) },
		runReceiver: func(receive shared.ReceivePrivate) (shared.PrivateImportReceipt, error) {
			return right.RunReceiver(ctx, receiver, devB, receive)
		},
		checkRetained: func(t *testing.T, accountingHeld bool) {
			t.Helper()
			access := &a.backend.volumeAccess
			access.mu.Lock()
			scopes, roots := len(access.scopes), len(access.active)
			access.mu.Unlock()
			require.Zero(t, scopes, "source namespace still reserved")
			require.Zero(t, roots, "source directories still reserved")
			stillHeld, err := a.backend.retentionStore.PinnedSource(pin)
			require.NoError(t, err)
			require.Equal(t, retained, stillHeld)
			want := charged
			want.AccountingHeld = accountingHeld
			require.Equal(t, want, cfg.Pool.Stats())
			checkRetainedTree(t, old)
			visible, err := y.ListForProof(t.Context())
			require.NoError(t, err)
			require.Empty(t, visible)
		},
	}
}

func checkRetainedTree(t *testing.T, root string) {
	t.Helper()
	state := filepath.Join(root, "data", "state")
	data, err := os.ReadFile(state)
	require.NoError(t, err)
	require.Equal(t, "retained bytes", string(data))
	first, err := os.Stat(state)
	require.NoError(t, err)
	second, err := os.Stat(filepath.Join(root, "data", "copy"))
	require.NoError(t, err)
	require.True(t, os.SameFile(first, second))
	link, err := os.Readlink(filepath.Join(root, "data", "link"))
	require.NoError(t, err)
	require.Equal(t, "state", link)
	entries, err := os.ReadDir(filepath.Join(root, "config"))
	require.NoError(t, err)
	require.Empty(t, entries)
}

func (trial transferTrial) runSender() error {
	return trial.runExport(trial.reader.senderFor(trial.sourcePlan))
}

func (trial transferTrial) exchange() (shared.PrivateImportReceipt, error, error) {
	done := make(chan error, 1)
	go func() { done <- trial.runSender() }()
	got, err := trial.runReceiver(trial.preparer.receiverFor(trial.destPlan))
	return got, <-done, err
}

func (trial transferTrial) stage(t *testing.T) (string, uint32) {
	t.Helper()
	hash, err := trial.scope.Digest()
	require.NoError(t, err)
	trial.staging.mu.Lock()
	stage := trial.staging.liveImports[hash]
	trial.staging.mu.Unlock()
	require.NotZero(t, stage.importID)
	dest := filepath.Join(trial.staging.dataPath, stage.value())
	id, err := readProjectIDFile(dest)
	require.NoError(t, err)
	require.Equal(t, stage.importID, id)
	return dest, id
}

func (trial transferTrial) checkNoReceiveReplay(t *testing.T) {
	t.Helper()
	got, err := trial.runReceiver(func(context.Context, migration.Transfer, shared.ReceivePermit) (shared.ComparedStage, error) {
		t.Fatal("replay entered destination storage")
		return shared.ComparedStage{}, nil
	})
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	require.Zero(t, got)
}

func TestIntegration_XFS_PairedTransfer(t *testing.T) {
	rig := newTransferRig(t)
	for _, tc := range []struct {
		name         string
		oldMB, newMB int64
	}{
		{"upgrade", 4, 32}, {"downgrade", 32, 4}, {"same", 16, 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := rig.prepare(t, tc.oldMB, tc.newMB)
			got, sendErr, recvErr := p.exchange()
			require.NoError(t, sendErr, "receiver error %v", recvErr)
			require.NoError(t, recvErr)
			require.NoError(t, p.ctx.Err())
			require.NotZero(t, got)
			dest, id := p.stage(t)
			dir, err := os.Open(dest)
			require.NoError(t, err)
			defer func() { _ = dir.Close() }()
			row, err := readImportQuota(p.ctx, dir, id)
			require.NoError(t, err)
			require.NoError(t, p.selected.checkImportQuota(id, row))
			checkRetainedTree(t, dest)
			require.ErrorIs(t, p.checkSenderSpent(t), shared.ErrTransferConflict)
			p.checkNoReceiveReplay(t)
			p.unchanged(t)
		})
	}
	// Reverse the devices and interrupt the destination before it
	// can start a worker. No sender needs to wait on a dead peer.
	for _, when := range []string{"before-setup", "after-setup"} {
		t.Run(when, func(t *testing.T) {
			reversed := rig
			reversed.from, reversed.to = rig.to, rig.from
			p := reversed.prepare(t, 32, 4)
			p.checkCanceledSetup(t, when == "after-setup")
		})
	}
	t.Run("too-large-other-instance", func(t *testing.T) {
		p := rig.prepare(t, 32, 4)
		// Selecting the first instance must still measure the second.
		second := p.retained.HostPath(p.names[1].value())
		writeNonSparse(t, filepath.Join(second, "data", "large"), 5)
		err := p.runSender()
		require.ErrorIs(t, err, backend.ErrDemoteDataExceedsTier)
		require.NotContains(t, err.Error(), second)
		require.ErrorIs(t, p.checkSenderSpent(t), shared.ErrTransferConflict)
		p.unchanged(t)
	})
	t.Run("active-writer", func(t *testing.T) {
		p := rig.prepare(t, 4, 32)
		p.source.backend.docker = &mockDockerClient{ListVolumeWritersFn: func(context.Context) ([]ContainerInfo, error) {
			return []ContainerInfo{{ContainerID: "active", LeaseUUID: p.scope.Source.Intent.SourceLease}}, nil
		}}
		require.ErrorIs(t, p.runSender(), errExportStorage)
		require.ErrorIs(t, p.checkSenderSpent(t), shared.ErrTransferConflict)
		p.unchanged(t)
	})
}

// Capture the actual setup descriptors while they are still owned by
// the storage callback. Both refusal paths must close the bracket,
// expose no comparison and leave the original booking in place.
func (p transferTrial) checkCanceledSetup(t *testing.T, after bool) {
	t.Helper()
	builder := p.preparer
	var files *importFiles
	var dir, marker *os.File
	builder.preparePrivate = func(ctx context.Context, selected plannedInstance, permit shared.StagePermit, held *importFiles) (freshImport, error) {
		files = held
		if !after {
			stopped, cancel := context.WithCancel(ctx)
			cancel()
			ctx = stopped
		}
		got, err := p.preparer.preparePrivate(ctx, selected, permit, held)
		dir, marker = held.heldDirectory, held.heldMarker
		return got, err
	}
	delivering := false
	builder.receivePrivate = func(ctx context.Context, delivery importDelivery, permit shared.ReceivePermit) (shared.ComparedStage, error) {
		delivering = true
		stopped, cancel := context.WithCancel(ctx)
		cancel()
		return p.preparer.receivePrivate(stopped, delivery, permit)
	}
	got, err := p.runReceiver(builder.receiverFor(p.destPlan))
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, got)
	require.NoError(t, p.ctx.Err())
	require.Equal(t, after, delivering)
	require.NotNil(t, files)
	require.True(t, files.pinsReturned)
	if after {
		for _, f := range []*os.File{dir, marker} {
			require.NotNil(t, f)
			_, err := f.Stat()
			require.ErrorIs(t, err, os.ErrClosed)
		}
		p.stage(t)
	} else {
		require.Nil(t, dir)
		require.Nil(t, marker)
		entries, err := os.ReadDir(p.staging.dataPath)
		require.NoError(t, err)
		require.Empty(t, entries)
	}
	p.checkNoReceiveReplay(t)
	p.unchanged(t)
}
