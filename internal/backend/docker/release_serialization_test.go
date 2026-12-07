package docker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	composetypes "github.com/compose-spec/compose-go/v2/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/leasesm"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
)

const (
	maintenanceSerializationLeaseUUID    = "11111111-1111-4111-8111-111111111111"
	maintenanceSerializationProviderUUID = "22222222-2222-4222-8222-222222222222"
)

// TestMaintenanceReleasePreludeSerializedThroughActorAcceptance pins the
// release/actor ordering contract. actorsMu is an intentional test barrier:
// the first command has durably appended its release but cannot yet ask the
// actor for admission. A second command must remain behind commandFence rather
// than append an unowned generation which the first worker's typed activation
// would later activate.
func TestMaintenanceReleasePreludeSerializedThroughActorAcceptance(t *testing.T) {
	tests := []struct {
		name   string
		first  func(*Backend) error
		second func(*Backend) error
	}{
		{
			name: "update then restart",
			first: func(b *Backend) error {
				return b.Update(context.Background(), backend.UpdateRequest{MaintenanceID: newTestMaintenanceID(t),
					LeaseUUID:   maintenanceSerializationLeaseUUID,
					CallbackURL: maintenanceSerializationCallbackURL(b),
					Payload:     validManifestJSON("docker.io/library/nginx:1.27"),
				})
			},
			second: func(b *Backend) error {
				return b.Restart(context.Background(), backend.RestartRequest{
					MaintenanceID: newTestMaintenanceID(t), LeaseUUID: maintenanceSerializationLeaseUUID,
					CallbackURL: maintenanceSerializationCallbackURL(b),
				})
			},
		},
		{
			name: "restart then update",
			first: func(b *Backend) error {
				return b.Restart(context.Background(), backend.RestartRequest{
					MaintenanceID: newTestMaintenanceID(t), LeaseUUID: maintenanceSerializationLeaseUUID,
					CallbackURL: maintenanceSerializationCallbackURL(b),
				})
			},
			second: func(b *Backend) error {
				return b.Update(context.Background(), backend.UpdateRequest{MaintenanceID: newTestMaintenanceID(t),
					LeaseUUID:   maintenanceSerializationLeaseUUID,
					CallbackURL: maintenanceSerializationCallbackURL(b),
					Payload:     validManifestJSON("docker.io/library/nginx:1.27"),
				})
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stack, err := manifest.ParsePayload(validManifestJSON("docker.io/library/nginx:1.26"))
			require.NoError(t, err)
			items := []backend.LeaseItem{{
				SKU: "docker-small", Quantity: 1, ServiceName: manifest.DefaultServiceName,
			}}
			workerStarted := make(chan struct{})
			var workerStartedOnce sync.Once
			mock := &mockDockerClient{
				PullImageFn: func(ctx context.Context, _ string, _ time.Duration) error {
					workerStartedOnce.Do(func() { close(workerStarted) })
					<-ctx.Done()
					return ctx.Err()
				},
			}
			b := newBackendForProvisionTest(t, mock, map[string]*provision{
				maintenanceSerializationLeaseUUID: {ProvisionState: leasesm.ProvisionState{
					LeaseUUID: maintenanceSerializationLeaseUUID, Tenant: "tenant-a", ProviderUUID: maintenanceSerializationProviderUUID,
					SKU: "docker-small", Status: backend.ProvisionStatusReady,
					StackManifest: stack, Items: items,
				}},
			})
			b.compose = &mockComposeExecutor{
				UpFn: func(ctx context.Context, _ *composetypes.Project, _ composeUpOpts) error {
					workerStartedOnce.Do(func() { close(workerStarted) })
					<-ctx.Done()
					return ctx.Err()
				},
			}
			releases := seedMaintenanceSerializationStores(t, b, stack, items)
			t.Cleanup(func() {
				b.stopCancel()
				b.wg.Wait()
			})

			// Prevent either request from routing to the actor. The accepted
			// command therefore keeps commandFence held after its release Append.
			b.actorsMu.Lock()
			actorsLocked := true
			defer func() {
				if actorsLocked {
					b.actorsMu.Unlock()
				}
			}()

			firstDone := make(chan error, 1)
			go func() { firstDone <- test.first(b) }()
			require.Eventually(t, func() bool {
				got, listErr := releases.List(maintenanceSerializationLeaseUUID)
				return listErr == nil && len(got) == 2
			}, time.Second, time.Millisecond, "first command never appended its release prelude")

			secondEntered := make(chan struct{})
			secondDone := make(chan error, 1)
			go func() {
				close(secondEntered)
				secondDone <- test.second(b)
			}()
			<-secondEntered
			require.Never(t, func() bool {
				got, listErr := releases.List(maintenanceSerializationLeaseUUID)
				return listErr != nil || len(got) != 2
			}, 100*time.Millisecond, time.Millisecond,
				"losing command appended a release before actor admission")

			b.actorsMu.Unlock()
			actorsLocked = false

			require.NoError(t, <-firstDone)
			secondErr := <-secondDone
			require.Error(t, secondErr)
			assert.True(t, shared.IsLifecyclePending(secondErr), secondErr)
			assert.NotErrorIs(t, secondErr, backend.ErrInvalidState, "competing admitted work is not a definitive refusal")
			select {
			case <-workerStarted:
			case <-time.After(time.Second):
				t.Fatal("accepted maintenance worker did not start")
			}

			got, err := releases.List(maintenanceSerializationLeaseUUID)
			require.NoError(t, err)
			require.Len(t, got, 2,
				"one actor acceptance must add exactly one generation to its source")
			assert.Equal(t, "active", got[0].Status)
			assert.Equal(t, "deploying", got[1].Status)
		})
	}
}

func TestMaintenanceReleaseRemainsAuthoritativeAfterCallerCancellation(t *testing.T) {
	stack, err := manifest.ParsePayload(validManifestJSON("docker.io/library/nginx:1.26"))
	require.NoError(t, err)
	workerStarted := make(chan struct{})
	var workerStartedOnce sync.Once
	mock := &mockDockerClient{
		PullImageFn: func(ctx context.Context, _ string, _ time.Duration) error {
			workerStartedOnce.Do(func() { close(workerStarted) })
			<-ctx.Done()
			return ctx.Err()
		},
	}
	b := newBackendForProvisionTest(t, mock, map[string]*provision{
		maintenanceSerializationLeaseUUID: {ProvisionState: leasesm.ProvisionState{
			LeaseUUID: maintenanceSerializationLeaseUUID, Tenant: "tenant-a", ProviderUUID: maintenanceSerializationProviderUUID,
			SKU: "docker-small", Status: backend.ProvisionStatusReady,
			StackManifest: stack,
			Items: []backend.LeaseItem{{
				SKU: "docker-small", Quantity: 1, ServiceName: manifest.DefaultServiceName,
			}},
		}},
	})
	releases := seedMaintenanceSerializationStores(t, b, stack, b.provisions[maintenanceSerializationLeaseUUID].Items)
	// Construct the actor before the barriers. Actor construction reads the
	// provision status; the test wants provisionsMu to block the transition,
	// not construction itself.
	actor := b.actorFor(maintenanceSerializationLeaseUUID)
	t.Cleanup(func() {
		b.stopCancel()
		b.wg.Wait()
	})

	b.actorsMu.Lock()
	actorsLocked := true
	defer func() {
		if actorsLocked {
			b.actorsMu.Unlock()
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	maintenanceID := newTestMaintenanceID(t)
	updateDone := make(chan error, 1)
	go func() {
		updateDone <- b.Update(ctx, backend.UpdateRequest{MaintenanceID: maintenanceID,
			LeaseUUID:   maintenanceSerializationLeaseUUID,
			CallbackURL: maintenanceSerializationCallbackURL(b),
			Payload:     validManifestJSON("docker.io/library/nginx:1.27"),
		})
	}()
	require.Eventually(t, func() bool {
		got, listErr := releases.List(maintenanceSerializationLeaseUUID)
		return listErr == nil && len(got) == 2
	}, time.Second, time.Millisecond)

	// Once actorsMu opens the request can enqueue, but the actor cannot publish
	// Updating (and therefore cannot ack) until provisionsMu opens. Observe the
	// actor inside handle before introducing cancellation: release history alone
	// proves only that the durable prelude completed, not that the command was
	// enqueued under its backend-owned admission lifetime.
	b.provisionsMu.Lock()
	provisionsLocked := true
	defer func() {
		if provisionsLocked {
			b.provisionsMu.Unlock()
		}
	}()
	b.actorsMu.Unlock()
	actorsLocked = false
	require.Eventually(t, func() bool {
		return actor.CurrentMessageStart() != 0
	}, time.Second, time.Millisecond,
		"update request did not reach the actor admission transition")
	cancel()
	select {
	case err := <-updateDone:
		require.ErrorContains(t, err, "maintenance acceptance is unknown")
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("caller cancellation did not end the acknowledgment wait")
	}
	intent, found, err := b.maintenanceSettlement.GetMaintenanceIntent(maintenanceSerializationLeaseUUID)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, maintenanceID, intent.MaintenanceID())
	require.Equal(t, shared.MaintenanceExecutionBeforeEffects, intent.ExecutionPhase())
	targetRelease, target, found, err := b.maintenanceSettlement.FindMaintenanceRelease(maintenanceSerializationLeaseUUID, maintenanceID)
	require.NoError(t, err)
	require.True(t, found)
	require.True(t, intent.MatchesIntent(target.Intent()))
	require.Equal(t, "deploying", targetRelease.Status)
	pending, err := b.callbackStore.ListPending()
	require.NoError(t, err)
	require.Empty(t, pending, "an unknown acknowledgment cannot publish a failed attempt")

	b.provisionsMu.Unlock()
	provisionsLocked = false
	select {
	case <-workerStarted:
	case <-time.After(time.Second):
		t.Fatal("accepted Update worker did not start")
	}
	started, found, err := b.maintenanceSettlement.GetMaintenanceIntent(maintenanceSerializationLeaseUUID)
	require.NoError(t, err)
	require.True(t, found)
	require.True(t, intent.MatchesIntent(started), "the resumed actor must execute the same durable generation")
	require.Equal(t, shared.MaintenanceExecutionStarted, started.ExecutionPhase())
	currentRelease, currentTarget, found, err := b.maintenanceSettlement.FindMaintenanceRelease(maintenanceSerializationLeaseUUID, maintenanceID)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, target.Version(), currentTarget.Version())
	require.Equal(t, target.Digest(), currentTarget.Digest())
	require.Equal(t, targetRelease, currentRelease, "caller cancellation must not retire or replace the admitted target")
}

// A lease's resource profiles are frozen onto its projection when it is
// admitted or recovered. Restart and update refuse a projection that carries
// none, even beside a valid active release, and journal nothing: they size a
// lease neither from that release nor from the current SKU configuration.
func TestMaintenanceRefusesProjectionWithoutResourceProfiles(t *testing.T) {
	tests := []struct {
		name    string
		command func(*Backend) error
		wantErr string
		invalid bool
	}{
		{
			name: "restart",
			command: func(b *Backend) error {
				return b.Restart(context.Background(), backend.RestartRequest{
					MaintenanceID: newTestMaintenanceID(t), LeaseUUID: maintenanceSerializationLeaseUUID,
					CallbackURL: maintenanceSerializationCallbackURL(b),
				})
			},
			wantErr: "validate restart resource profiles",
		},
		{
			name: "update",
			command: func(b *Backend) error {
				return b.Update(context.Background(), backend.UpdateRequest{MaintenanceID: newTestMaintenanceID(t),
					LeaseUUID:   maintenanceSerializationLeaseUUID,
					CallbackURL: maintenanceSerializationCallbackURL(b),
					Payload:     validManifestJSON("docker.io/library/nginx:1.27"),
				})
			},
			wantErr: "validate update resource profiles",
			invalid: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stack, err := manifest.ParsePayload(validManifestJSON("docker.io/library/nginx:1.26"))
			require.NoError(t, err)
			items := []backend.LeaseItem{{
				SKU: "docker-small", Quantity: 1, ServiceName: manifest.DefaultServiceName,
			}}
			b := newBackendForProvisionTest(t, &mockDockerClient{}, map[string]*provision{
				maintenanceSerializationLeaseUUID: {ProvisionState: leasesm.ProvisionState{
					LeaseUUID: maintenanceSerializationLeaseUUID, Tenant: "tenant-a", ProviderUUID: maintenanceSerializationProviderUUID,
					SKU: "docker-small", Status: backend.ProvisionStatusReady,
					StackManifest: stack, Items: items,
				}},
			})
			releases := seedMaintenanceSerializationStores(t, b, stack, items)
			t.Cleanup(func() {
				b.stopCancel()
				b.wg.Wait()
			})
			b.provisionsMu.Lock()
			b.provisions[maintenanceSerializationLeaseUUID].ResourceProfiles = nil
			b.provisionsMu.Unlock()

			err = test.command(b)
			require.ErrorContains(t, err, test.wantErr)
			if test.invalid {
				require.ErrorIs(t, err, backend.ErrInvalidState)
			}
			got, err := releases.List(maintenanceSerializationLeaseUUID)
			require.NoError(t, err)
			require.Len(t, got, 1, "a refused command must not append a release")
			assert.Equal(t, "active", got[0].Status)
		})
	}
}

func maintenanceSerializationCallbackURL(b *Backend) string {
	b.provisionsMu.RLock()
	defer b.provisionsMu.RUnlock()
	return b.provisions[maintenanceSerializationLeaseUUID].LifecycleCallbackURL
}

// seedMaintenanceSerializationStores gives the ordering tests the same typed,
// durable source authority that a live provision/restore commits before any
// maintenance command can be admitted.
func seedMaintenanceSerializationStores(
	t *testing.T,
	b *Backend,
	stack *manifest.StackManifest,
	items []backend.LeaseItem,
) *shared.ReleaseStore {
	t.Helper()
	attachBoundOperationHandoffStores(t, b)
	releases := b.releaseStore

	operationID, callbackURL, lifecycleCallbackURL := newTestRestoreCallbackAuthority(t)
	profiles := testResourceProfiles(t, items)
	manifestBytes, err := json.Marshal(stack)
	require.NoError(t, err)
	seedProvisionReleaseForBackendTest(t, b, maintenanceSerializationLeaseUUID, shared.Release{
		Manifest:         manifestBytes,
		Image:            "stack",
		OperationID:      operationID,
		Items:            append([]backend.LeaseItem(nil), items...),
		ResourceProfiles: shared.CloneSKUResourceSnapshot(profiles),
		RuntimeAuthority: mustTestReleaseRuntimeAuthority(
			t, operationID, "tenant-a", maintenanceSerializationProviderUUID,
			callbackURL, lifecycleCallbackURL,
		),
		Status:    "active",
		CreatedAt: time.Now(),
	})

	b.provisionsMu.Lock()
	provision := b.provisions[maintenanceSerializationLeaseUUID]
	provision.CallbackURL = callbackURL
	provision.LifecycleCallbackURL = lifecycleCallbackURL
	provision.ResourceProfiles = shared.CloneSKUResourceSnapshot(profiles)
	b.provisionsMu.Unlock()
	return releases
}

// TestRestoreFinalizerRejectsUpdate proves that a newer topology cannot be
// admitted while the restore's exact destination authority is still durable.
func TestRestoreFinalizerRejectsUpdate(t *testing.T) {
	const (
		originalLease = "0192f1a0-1111-7abc-8def-000000000101"
		newLease      = "0192f1a0-2222-7abc-8def-000000000102"
	)
	stack, err := manifest.ParsePayload(validManifestJSON("docker.io/library/nginx:1.26"))
	require.NoError(t, err)
	items := []backend.LeaseItem{{
		SKU: "docker-small", Quantity: 1, ServiceName: manifest.DefaultServiceName,
	}}
	profiles := testResourceProfiles(t, items)
	b := newBackendForProvisionTest(t, &mockDockerClient{}, map[string]*provision{
		newLease: {ProvisionState: leasesm.ProvisionState{
			LeaseUUID: newLease, Tenant: "tenant-a", ProviderUUID: "provider-a",
			SKU: "docker-small", Status: backend.ProvisionStatusReady,
			StackManifest: stack, Items: items, ResourceProfiles: profiles,
		}},
	})
	releases := attachReleaseStore(t, b)
	retentions := attachRetentionStore(t, b)
	record := shared.RetentionEntry{
		OriginalLeaseUUID: originalLease, NewLeaseUUID: newLease,
		Tenant: "tenant-a", ProviderUUID: "provider-a",
		Items: items, ResourceProfiles: profiles, StackManifest: stack,
		Status: shared.RetentionStatusRestoring, Generation: 2,
	}
	putRestoringRetention(t, retentions, record)

	err = b.Update(context.Background(), backend.UpdateRequest{MaintenanceID: newTestMaintenanceID(t),
		LeaseUUID:   newLease,
		CallbackURL: testMaintenanceLifecycleCallbackURL,
		Payload:     validManifestJSON("docker.io/library/nginx:1.27"),
	})
	require.True(t, shared.IsLifecyclePending(err), err)
	require.NotErrorIs(t, err, backend.ErrInvalidState, "the restore finalizer keeps the request unresolved")

	got, err := releases.List(newLease)
	require.NoError(t, err)
	assert.Empty(t, got, "rejected Update must not publish a release prelude")
	remaining, err := retentions.Get(originalLease)
	require.NoError(t, err)
	require.NotNil(t, remaining, "busy destination must keep the restore finalizer")
	assert.Equal(t, shared.RetentionStatusRestoring, remaining.Status)
}

func TestFailedRestoreDoesNotSettleResidualReleaseHistory(t *testing.T) {
	const leaseUUID = "0192f1a0-2222-7abc-8def-000000000103"
	mock := &mockDockerClient{
		InspectImageFn: func(context.Context, string) (*ImageInfo, error) {
			return nil, errors.New("injected restore image inspection failure")
		},
	}
	b := newBackendForTest(mock, nil)
	releases := attachReleaseStore(t, b)
	items := []backend.LeaseItem{{
		SKU: "docker-small", Quantity: 1, ServiceName: manifest.DefaultServiceName,
	}}
	operationID, callbackURL, lifecycleCallbackURL := newTestRestoreCallbackAuthority(t)
	authority, err := shared.NewReleaseRuntimeAuthority(
		operationID, "tenant-a", nominalDockerProviderUUID, callbackURL, lifecycleCallbackURL,
	)
	require.NoError(t, err)
	profiles := testResourceProfiles(t, items)
	seedProvisionReleaseForBackendTest(t, b, leaseUUID, shared.Release{
		Manifest:         validManifestJSON("docker.io/library/nginx:1.25"),
		Image:            "stack",
		OperationID:      operationID,
		Items:            items,
		ResourceProfiles: profiles,
		RuntimeAuthority: &authority,
		Status:           "active",
		CreatedAt:        time.Now(),
	})
	_, restoreCallbackURL, restoreLifecycleCallbackURL := newTestRestoreCallbackAuthority(t)
	operationCandidate, err := b.operationSettlement.NewOperationIntentCandidate(shared.OperationIntentSpec{
		Kind:                 shared.OperationIntentRestore,
		LeaseUUID:            leaseUUID,
		CallbackURL:          restoreCallbackURL,
		LifecycleCallbackURL: restoreLifecycleCallbackURL,
		Tenant:               "tenant-a",
		ProviderUUID:         nominalDockerProviderUUID,
		Items:                items,
		ResourceProfiles:     profiles,
		EffectiveItems:       items,
		Manifest:             validManifestJSON("docker.io/library/nginx:1.27"),
		SourceLeaseUUID:      "0192f1a0-1111-7abc-8def-000000000102",
		SourceGeneration:     1,
	})
	require.NoError(t, err)
	operationAdmission, err := b.operationSettlement.BeginOperationIntent(operationCandidate)
	require.NoError(t, err)
	operationClaim := createdDockerOperationClaim(t, operationAdmission)
	candidate, err := b.operationSettlement.PrepareOperationRelease(operationClaim)
	require.NoError(t, err)
	execution, err := b.operationSettlement.StartOperationExecution(candidate)
	require.NoError(t, err)
	outcome := b.operationSettlement.ExecuteOperation(context.Background(), execution)
	failure, ok := outcome.(shared.OperationExecutionFailure)
	require.True(t, ok, "restore result = %T, want definitive pre-effect failure", outcome)
	_, err = b.operationSettlement.CommitOperationFailure(failure)
	require.NoError(t, err)

	got, err := releases.List(leaseUUID)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "active", got[0].Status,
		"restore has no deploying generation and must not settle unrelated history")
	assert.Empty(t, got[0].Reason)
	assert.Empty(t, got[0].Message)
}
