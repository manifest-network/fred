package docker

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/leasesm"
	"github.com/manifest-network/fred/internal/backendidentity"
)

// newNeverRanFailedLease provisions leaseUUID with mock, whose image pull must
// fail, and waits until the lease is Failed with no committed release, no
// allocation and no undelivered callback.
func newNeverRanFailedLease(t *testing.T, mock *mockDockerClient, leaseUUID string, payload []byte) *Backend {
	t.Helper()
	b := newBackendForProvisionTest(t, mock, nil)
	b.cfg.StartupVerifyDuration = time.Millisecond
	rebuildCallbackSender(b, &http.Client{Transport: dockerReplayRoundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody}, nil
	})})
	startCallbackReplayForTest(b)
	t.Cleanup(func() {
		b.stopCancel()
		b.wg.Wait()
	})
	req := newProvisionRequest(leaseUUID, "tenant-a", "docker-small", 1, payload)
	require.NoError(t, b.Provision(t.Context(), req))
	awaitProvisionWorkerQuiescence(t, b, leaseUUID)
	failed, err := b.GetProvision(t.Context(), leaseUUID)
	require.NoError(t, err)
	require.Equal(t, backend.ProvisionStatusFailed, failed.Status)
	active, err := b.releaseStore.LatestActive(leaseUUID)
	require.NoError(t, err)
	require.Nil(t, active, "the first pre-effect failure never committed a predecessor release")
	require.Empty(t, b.pool.ListAllocations())
	require.Eventually(t, func() bool {
		pending, err := b.callbackStore.ListPending()
		return err == nil && len(pending) == 0
	}, provisionFlowTimeout, time.Millisecond, "the first failure callback must finish before a successor is admitted")
	return b
}

func TestProvisionRetryWithoutCommittedReleaseReservesResources(t *testing.T) {
	const leaseUUID = "550e8400-e29b-41d4-a716-446655440191"
	var pullFails atomic.Bool
	pullFails.Store(true)
	mock := &mockDockerClient{
		InspectContainerFn: func(_ context.Context, id string) (*ContainerInfo, error) {
			return &ContainerInfo{ContainerID: id, Status: "running"}, nil
		},
		PullImageFn: func(context.Context, string, time.Duration) error {
			if pullFails.Load() {
				return errors.New("image is unavailable")
			}
			return nil
		},
	}
	payload := validManifestJSON("nginx:latest")
	b := newNeverRanFailedLease(t, mock, leaseUUID, payload)

	pullFails.Store(false)
	retry := newProvisionRequest(leaseUUID, "tenant-a", "docker-small", 1, payload)
	require.NoError(t, b.Provision(t.Context(), retry))
	awaitProvisionWorkerQuiescence(t, b, leaseUUID)
	ready, err := b.GetProvision(t.Context(), leaseUUID)
	require.NoError(t, err)
	require.Equal(t, backend.ProvisionStatusReady, ready.Status)
	containers, err := b.docker.ListManagedContainersStrict(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, containers)
	active, err := b.releaseStore.LatestActive(leaseUUID)
	require.NoError(t, err)
	require.NotNil(t, active)
	allocation := b.pool.GetAllocation(leaseUUID + "-app-0")
	require.NotNil(t, allocation, "every Ready replacement must own its exact immutable reservation")
	require.Len(t, active.ResourceProfiles, 1)
	assert.Equal(t, active.ResourceProfiles[0].CPUCores, allocation.CPUCores)
	assert.Equal(t, active.ResourceProfiles[0].MemoryMB, allocation.MemoryMB)
	assert.Positive(t, b.pool.Stats().AllocatedCPU)
}

// pausingRefusalSettlement runs the real provision reservation and holds a
// refused admission until the test releases it.
type pausingRefusalSettlement struct {
	operationSettlementService
	refused chan struct{}
	release chan struct{}
}

func (s *pausingRefusalSettlement) ReserveProvisionResources(
	pool *shared.ResourcePool, claim shared.OperationIntentClaim,
) (shared.ProvisionAdmission, error) {
	admission, err := s.operationSettlementService.ReserveProvisionResources(pool, claim)
	if err != nil {
		close(s.refused)
		<-s.release
	}
	return admission, err
}

// assertRefusedRetryHoldsNoCapacity runs further recovery passes, then
// requires the pool to equal before and the retried lease to stay Failed
// with its refusal settled.
func assertRefusedRetryHoldsNoCapacity(t *testing.T, b *Backend, leaseUUID string, before shared.ResourceStats) {
	t.Helper()
	for range 3 {
		require.NoError(t, b.recoverState(t.Context()))
	}
	assert.Equal(t, before, b.pool.Stats(), "a refused retry must hold no capacity")
	failed, err := b.GetProvision(t.Context(), leaseUUID)
	require.NoError(t, err)
	assert.Equal(t, backend.ProvisionStatusFailed, failed.Status)
	claims, err := b.operationSettlement.ListOperationIntents()
	require.NoError(t, err)
	assert.Empty(t, claims, "the refusal must settle the retry's intent")
}

// A retry of a lease whose first attempt never ran has no committed release,
// so after a refusal no durable authority represents the lease's capacity. A
// recovery pass between the retry's reservation attempt and its settled
// refusal rebuilt an allocation from the Pending intent, and recovery kept it
// for as long as the Failed lease existed (ENG-2259).
func TestProvisionRetryPoolRefusalCannotRaceRecoveryPublication(t *testing.T) {
	const (
		leaseUUID = "550e8400-e29b-41d4-a716-446655440194"
		otherUUID = "550e8400-e29b-41d4-a716-446655440195"
	)
	mock := &mockDockerClient{PullImageFn: func(context.Context, string, time.Duration) error {
		return errors.New("image is unavailable")
	}}
	payload := validManifestJSON("nginx:latest")
	b := newNeverRanFailedLease(t, mock, leaseUUID, payload)

	// Leave half of the retry's request free, so the real pool refuses it.
	small := b.cfg.SKUProfiles["docker-small"]
	total := b.pool.Stats()
	require.NoError(t, b.pool.TryAllocateResolved(otherUUID+"-app-0", "tenant-b", shared.SKUResourceSnapshot{
		SKU:      "docker-small",
		CPUCores: total.TotalCPU - small.CPUCores/2,
		MemoryMB: total.TotalMemoryMB - small.MemoryMB/2,
		DiskMB:   total.TotalDiskMB - small.DiskMB/2,
	}))
	before := b.pool.Stats()
	settlement := &pausingRefusalSettlement{
		operationSettlementService: b.operationSettlement,
		refused:                    make(chan struct{}),
		release:                    make(chan struct{}),
	}
	b.operationSettlement = settlement

	provisionDone := make(chan error, 1)
	go func() {
		provisionDone <- b.Provision(t.Context(), newProvisionRequest(leaseUUID, "tenant-a", "docker-small", 1, payload))
	}()
	select {
	case <-settlement.refused:
	case <-time.After(time.Second):
		t.Fatal("the retry did not reach the pool reservation")
	}

	recoveryDone := make(chan error, 1)
	go func() { recoveryDone <- b.recoverState(t.Context()) }()
	select {
	case err := <-recoveryDone:
		require.NoError(t, err)
		assert.Fail(t, "recovery crossed an unsettled pool refusal")
		recoveryDone <- nil
	case <-time.After(500 * time.Millisecond):
	}

	close(settlement.release)
	require.ErrorIs(t, <-provisionDone, backend.ErrInsufficientResources)
	require.NoError(t, <-recoveryDone)
	assertRefusedRetryHoldsNoCapacity(t, b, leaseUUID, before)
}

// pausingIntentRefusalSettlement holds the next durable refusal of an
// operation intent, once armed, until the test releases it.
type pausingIntentRefusalSettlement struct {
	operationSettlementService
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (s *pausingIntentRefusalSettlement) RefuseOperationExecution(
	candidate shared.OperationReleaseCandidate,
) (shared.OperationExecutionFailure, error) {
	if s.armed.CompareAndSwap(true, false) {
		close(s.entered)
		<-s.release
	}
	return s.operationSettlementService.RefuseOperationExecution(candidate)
}

// A retry's predecessor validation runs outside recovery exclusion, so a
// recovery pass can run while it waits on Docker. The retry's reservation pins
// the lease's capacity across that wait. Its refusal then releases the
// reservation and settles inside one recovery claim, so recovery never sees the
// intent Pending with the reservation gone and never rebuilds an allocation
// that the refusal would leave behind.
func TestProvisionRetryValidationRefusalCannotRaceRecoveryPublication(t *testing.T) {
	const leaseUUID = "550e8400-e29b-41d4-a716-446655440196"
	mock := &mockDockerClient{PullImageFn: func(context.Context, string, time.Duration) error {
		return errors.New("image is unavailable")
	}}
	payload := validManifestJSON("nginx:latest")
	b := newNeverRanFailedLease(t, mock, leaseUUID, payload)
	before := b.pool.Stats()
	settlement := &pausingIntentRefusalSettlement{
		operationSettlementService: b.operationSettlement,
		entered:                    make(chan struct{}),
		release:                    make(chan struct{}),
	}
	b.operationSettlement = settlement

	// Block the retry's predecessor inventory, which is the next listing, then
	// fail it. Recovery's own listings pass through.
	var blockNext atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	inventory := mock.ListManagedContainersFn
	mock.ListManagedContainersFn = func(ctx context.Context) ([]ContainerInfo, error) {
		if blockNext.CompareAndSwap(true, false) {
			close(entered)
			<-release
			return nil, errors.New("docker inventory is unavailable")
		}
		return inventory(ctx)
	}
	blockNext.Store(true)

	provisionDone := make(chan error, 1)
	go func() {
		provisionDone <- b.Provision(t.Context(), newProvisionRequest(leaseUUID, "tenant-a", "docker-small", 1, payload))
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("the retry did not reach its predecessor validation")
	}
	recoveryDone := make(chan error, 1)
	go func() { recoveryDone <- b.recoverState(t.Context()) }()
	select {
	case err := <-recoveryDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("recovery waited on predecessor validation")
	}

	// Fail the validation, and hold the refusal after the reservation is
	// released but before the intent is settled.
	settlement.armed.Store(true)
	close(release)
	select {
	case <-settlement.entered:
	case <-time.After(time.Second):
		t.Fatal("the refusal did not reach its durable settlement")
	}
	go func() { recoveryDone <- b.recoverState(t.Context()) }()
	select {
	case err := <-recoveryDone:
		require.NoError(t, err)
		assert.Fail(t, "recovery crossed a released reservation before its refusal settled")
		recoveryDone <- nil
	case <-time.After(500 * time.Millisecond):
	}

	close(settlement.release)
	require.ErrorContains(t, <-provisionDone, "inspect failed provision predecessor")
	require.NoError(t, <-recoveryDone)
	assertRefusedRetryHoldsNoCapacity(t, b, leaseUUID, before)
}

func TestProvisionReplacementRefusesBeforePredecessorTeardown(t *testing.T) {
	for _, reason := range []string{"accounting hold", "capacity"} {
		t.Run(reason, func(t *testing.T) {
			const leaseUUID = "550e8400-e29b-41d4-a716-446655440192"
			mutations := 0
			mock := &mockDockerClient{
				RemoveContainerFn: func(context.Context, string) error {
					mutations++
					return nil
				},
				PullImageFn: func(context.Context, string, time.Duration) error {
					mutations++
					return nil
				},
			}
			b := newBackendForProvisionTest(t, mock, map[string]*provision{
				leaseUUID: {ProvisionState: leasesm.ProvisionState{
					LeaseUUID: leaseUUID, Status: backend.ProvisionStatusFailed,
					Quantity: 1, FailCount: 2, ContainerIDs: []string{"predecessor"},
				}},
			})
			t.Cleanup(func() { b.stopCancel(); b.wg.Wait() })
			payload := validManifestJSON("nginx:latest")
			prepareFailedProvisionReplacement(t, b, mock, leaseUUID, "tenant-a", "docker-small", payload)
			b.pool = shared.NewResourcePool(2, 8192, 16384, b.cfg.GetSKUProfile, nil)
			old := b.provisions[leaseUUID].ResourceProfiles[0]
			require.NoError(t, b.pool.TryAllocateResolved(leaseUUID+"-app-0", "tenant-a", old))
			before := b.pool.ListAllocations()
			projectionBefore := recoveredFromProvision(b.provisions[leaseUUID])
			activeBefore, err := b.releaseStore.LatestActive(leaseUUID)
			require.NoError(t, err)
			compose := b.compose.(*mockComposeExecutor)
			originalDown := compose.DownFn
			compose.DownFn = func(ctx context.Context, project string, timeout time.Duration) error {
				mutations++
				return originalDown(ctx, project, timeout)
			}
			req := newProvisionRequest(leaseUUID, "tenant-a", "docker-small", 1, payload)
			if reason == "accounting hold" {
				hold := b.pool.HoldUnaccountedFootprint()
				defer hold.Release()
			} else {
				b.cfg.SKUProfiles["docker-huge"] = SKUProfile{CPUCores: 3, MemoryMB: 512, DiskMB: 1024}
				req.Items[0].SKU = "docker-huge"
			}
			err = b.Provision(t.Context(), req)
			require.ErrorIs(t, err, backend.ErrInsufficientResources)
			if reason == "accounting hold" {
				require.ErrorIs(t, err, shared.ErrResourceAccountingIncomplete)
			}
			require.Zero(t, mutations, "a refused reservation must not tear down the predecessor or start work")
			assert.Equal(t, before, b.pool.ListAllocations())
			assert.Equal(t, projectionBefore, recoveredFromProvision(b.provisions[leaseUUID]))
			activeAfter, err := b.releaseStore.LatestActive(leaseUUID)
			require.NoError(t, err)
			assert.Equal(t, activeBefore, activeAfter)
			claims, err := b.operationSettlement.ListOperationIntents()
			require.NoError(t, err)
			assert.Empty(t, claims, "definitive pre-effect refusal must settle the candidate")
		})
	}
}

func TestProvisionInterruptedDowngradeRebuildsPredecessorEnvelope(t *testing.T) {
	const leaseUUID = "550e8400-e29b-41d4-a716-446655440193"
	mock := &mockDockerClient{
		RemoveContainerFn: func(context.Context, string) error { return errors.New("predecessor is busy") },
	}
	b := newBackendForProvisionTest(t, mock, map[string]*provision{
		leaseUUID: {ProvisionState: leasesm.ProvisionState{
			LeaseUUID: leaseUUID, Status: backend.ProvisionStatusFailed,
			Quantity: 1, FailCount: 2, ContainerIDs: []string{"predecessor"},
		}},
	})
	t.Cleanup(func() { b.stopCancel(); b.wg.Wait() })
	payload := validManifestJSON("nginx:latest")
	prepareFailedProvisionReplacement(t, b, mock, leaseUUID, "tenant-a", "docker-medium", payload)
	old := b.provisions[leaseUUID].ResourceProfiles[0]
	require.NoError(t, b.pool.TryAllocateResolved(leaseUUID+"-app-0", "tenant-a", old))
	b.compose.(*mockComposeExecutor).DownFn = func(context.Context, string, time.Duration) error {
		return errors.New("predecessor teardown is temporarily unavailable")
	}
	req := newProvisionRequest(leaseUUID, "tenant-a", "docker-micro", 1, payload)
	require.NoError(t, b.Provision(t.Context(), req))
	awaitProvisionWorkerQuiescence(t, b, leaseUUID)
	claims, err := b.operationSettlement.ListOperationIntents()
	require.NoError(t, err)
	require.Len(t, claims, 1, "ambiguous teardown retains the exact candidate intent")
	assert.Equal(t, old.CPUCores, b.pool.Stats().AllocatedCPU)
	assert.Equal(t, old.MemoryMB, b.pool.Stats().AllocatedMemoryMB)
	assert.Equal(t, old.DiskMB, b.pool.Stats().AllocatedDiskMB)
	containers, err := b.docker.ListManagedContainersStrict(t.Context())
	require.NoError(t, err)
	require.Len(t, containers, 1, "the exact predecessor still consumes its larger footprint")
	b.stopCancel()
	b.wg.Wait()
	closeOperationSettlementForCallbackTest(t, b.callbackStore)
	require.NoError(t, b.callbackStore.Close())
	restartGate, err := backendidentity.NewStorageAuthorityGate(func(error) {})
	require.NoError(t, err)
	callbacks, err := shared.OpenIdentityBoundCallbackStore(
		shared.CallbackStoreConfig{DBPath: b.cfg.CallbackDBPath}, b.storageAuthority, restartGate,
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, callbacks.Close()) })
	operationIntentTestStoreIdentities.Store(callbacks, b.storageIdentity)
	operationIntentTestAuthorities.Store(callbacks, &operationIntentTestAuthority{
		storage: b.storageAuthority, gate: restartGate,
		releasePath: b.cfg.ReleasesDBPath, retentionPath: b.cfg.RetentionDBPath,
	})

	// Rebuild with a fresh process-local pool and projection, using only the same
	// durable journal pair and actual surviving predecessor inventory. No live
	// admission token crosses this boundary, and mutable SKU resizing is irrelevant.
	recovered := newOperationIntentRecoveryBackend(t, callbacks, b.storageIdentity, containers, nil)
	recovered.cfg.ProvisionTimeout = time.Hour
	recovered.cfg.SKUProfiles["docker-medium"] = SKUProfile{CPUCores: 7, MemoryMB: 7000, DiskMB: 7000}
	require.Empty(t, recovered.pool.ListAllocations())
	require.NoError(t, recovered.recoverState(t.Context()))
	assert.Equal(t, old.CPUCores, recovered.pool.Stats().AllocatedCPU)
	assert.Equal(t, old.MemoryMB, recovered.pool.Stats().AllocatedMemoryMB)
	assert.Equal(t, old.DiskMB, recovered.pool.Stats().AllocatedDiskMB)
}
