package leasesm

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/manifest-network/fred/internal/backend"
)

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
