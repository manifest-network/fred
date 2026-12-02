package leasesm

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
)

// A replace result with no release, or with a release that carries no runtime
// authority, leaves the projection's authority as it was.
func TestApplyReplaceReleaseAuthorityNeedsACompleteRelease(t *testing.T) {
	before := ProvisionState{Tenant: "tenant-a", ProviderUUID: "provider-a", ActiveReleaseVersion: 3}

	state := before
	applyReplaceReleaseAuthority(&state, ReplaceSuccessResult{})
	assert.Equal(t, before, state)

	state = before
	applyReplaceReleaseAuthority(&state, ReplaceSuccessResult{
		release: &shared.Release{Version: 4}, stackManifest: &manifest.StackManifest{},
	})
	assert.Equal(t, before, state)
}

// OwnsMaintenance answers false for a nil actor and for an ID that is not a
// maintenance ID, without reading the worker's state.
func TestOwnsMaintenanceRefusesANilActorAndAnInvalidID(t *testing.T) {
	var none *LeaseActor
	assert.False(t, none.OwnsMaintenance(shared.MaintenanceID{}))

	actor := newTestActorNoSpawn(t, testActorLeaseUUID, testActorOpts{ProvisionStore: newMockProvisionStore()})
	assert.False(t, actor.OwnsMaintenance(shared.MaintenanceID{}))
}

func TestRestartUpdateRejectMissingMaintenanceAuthorityBeforeTransition(t *testing.T) {
	for _, update := range []bool{false, true} {
		store := newMockProvisionStore()
		store.put(testActorLeaseUUID, &ProvisionState{
			LeaseUUID: testActorLeaseUUID, Status: backend.ProvisionStatusReady,
		})
		actor := newTestActorNoSpawn(t, testActorLeaseUUID, testActorOpts{ProvisionStore: store})
		ack := make(chan error, 1)
		if update {
			actor.handleUpdateRequested(updateRequestedMsg{Lifetime: testMaintenanceHandoff(t, t.Context()), Ack: ack})
		} else {
			actor.handleRestartRequested(restartRequestedMsg{Lifetime: testMaintenanceHandoff(t, t.Context()), Ack: ack})
		}
		assert.ErrorContains(t, <-ack, "valid maintenance intent claim")
		assert.Equal(t, backend.ProvisionStatusReady, actor.State())
	}
}
