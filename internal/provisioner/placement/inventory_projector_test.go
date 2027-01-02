package placement

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/inventory"
)

func TestInventoryProjectorIsOneStoreTopologyBoundAuthority(t *testing.T) {
	store := newTestStore(t)
	require.NoError(t, configureBackendTopologyForTest(store, []string{"backend-b", "backend-a"}))

	projector, err := store.BindInventoryProjector([]string{"backend-a", "backend-b"})
	require.NoError(t, err)
	require.True(t, projector.Valid())
	same, err := store.BindInventoryProjector([]string{"backend-b", "backend-a"})
	require.NoError(t, err)
	assert.Same(t, projector, same)

	_, err = store.BindInventoryProjector([]string{"backend-a"})
	require.ErrorIs(t, err, ErrInventoryProjectorConflict)
}

func TestInventoryProjectorRejectsZeroForeignAndStaleSnapshots(t *testing.T) {
	store := newTestStore(t)
	require.NoError(t, configureBackendTopologyForTest(store, []string{"backend-a"}))
	projector, err := store.BindInventoryProjector([]string{"backend-a"})
	require.NoError(t, err)

	var zero InventoryProjector
	assert.False(t, zero.Valid())
	assert.Nil(t, zero.BeginCollection())
	_, err = zero.Project(InventoryFence{}, InventoryProjection{})
	require.ErrorIs(t, err, ErrInventoryProjectorConflict)

	foreignStore := newTestStore(t)
	require.NoError(t, configureBackendTopologyForTest(foreignStore, []string{"backend-a"}))
	foreign, err := foreignStore.BindInventoryProjector([]string{"backend-a"})
	require.NoError(t, err)
	foreignSession := foreign.BeginCollection()
	id := testBackendStorageID("backend-a")
	require.NoError(t, foreignSession.RecordProvision("backend-a", id, nil))
	require.NoError(t, foreignSession.RecordRetention("backend-a", id, nil))
	foreignSnapshot, err := foreignSession.Seal()
	require.NoError(t, err)
	fence := store.BeginInventorySession()
	_, err = projector.Project(fence, InventoryProjection{AbsenceEvidence: foreignSnapshot})
	store.EndInventorySession(fence)
	require.ErrorIs(t, err, ErrInvalidInventoryEvidence)

	session := projector.BeginCollection()
	require.NoError(t, session.RecordProvision("backend-a", id, nil))
	require.NoError(t, session.RecordRetention("backend-a", id, nil))
	stale, err := session.Seal()
	require.NoError(t, err)
	projector.BeginCollection()
	fence = store.BeginInventorySession()
	_, err = projector.Project(fence, InventoryProjection{AbsenceEvidence: stale})
	store.EndInventorySession(fence)
	require.ErrorIs(t, err, ErrInvalidInventoryEvidence)
}

func TestInventoryProjectionRejectsMalformedCandidateSets(t *testing.T) {
	store := newTestStore(t)
	require.NoError(t, configureBackendTopologyForTest(store, []string{"backend-a", "backend-b"}))
	projector, err := store.BindInventoryProjector([]string{"backend-a", "backend-b"})
	require.NoError(t, err)

	// Invalid rows fail in the collector. Repeated rejected membership
	// from one backend is one hold and never a second physical owner.
	session := projector.BeginCollection()
	row := backend.ProvisionInfo{LeaseUUID: "lease", BackendName: "backend-a"}
	require.ErrorIs(t, session.RecordProvision("backend-a", testBackendStorageID("backend-a"),
		[]backend.ProvisionInfo{row, row}), inventory.ErrInvalidSession)
	require.ErrorIs(t, session.RecordUntrusted("", []string{"lease"}), inventory.ErrInvalidSession)
	require.ErrorIs(t, session.RecordUntrusted("other", []string{"lease"}), inventory.ErrInvalidSession)
	require.NoError(t, session.RecordUntrusted("backend-a", []string{"lease", "lease"}))
	sealed, err := session.Seal()
	require.NoError(t, err)
	fence := store.BeginInventorySession()
	defer store.EndInventorySession(fence)
	_, err = projector.Project(fence, InventoryProjection{AbsenceEvidence: sealed})
	require.NoError(t, err)
	require.True(t, store.Lookup("lease").CanResolveUntrustedPositive("backend-a"))
}

// Keep the public projection boundary incapable of taking policy arguments.
var _ func(*ReconciliationSweep) (*ProjectedReconciliationSweep, error) = (*ReconciliationSweep).Project
