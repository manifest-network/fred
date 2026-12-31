package docker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
)

func TestDoDeprovision_CloseReplayObservesRetiredInventory(t *testing.T) {
	b, stores := openCloseRecoveryBackend(t, t.TempDir(), &mockDockerClient{}, nil)
	defer closeCloseRecoveryBackend(t, b, stores)
	seedCloseDeprovisionLeaseWithCallback(t, b, stores, "https://fred.example/callbacks/provision?operation_id=9a72fbc1-38c8-4f31-87f7-f689979b9324")
	before, err := b.ListProvisions(context.Background())
	require.NoError(t, err)
	require.Len(t, before, 1)
	require.Equal(t, closeDeprovisionLeaseUUID, before[0].LeaseUUID)
	type observation struct {
		count   int
		payload backend.CallbackPayload
		err     error
	}
	first := make(chan observation, 1)
	b.callbackSender = mustNewCallbackSender(shared.CallbackSenderConfig{
		Store:           stores.callbacks,
		StorageAttestor: callbackStorageAttestorForTest(t, stores.callbacks, b.stopCtx, allowTestCallbackDelivery),
		Secret:          "test-secret-that-is-at-least-32-bytes", Logger: b.logger,
		HTTPClient: &http.Client{Transport: dockerReplayRoundTripFunc(func(r *http.Request) (*http.Response, error) {
			rows, err := b.ListProvisions(r.Context())
			var payload backend.CallbackPayload
			err = errors.Join(err, json.NewDecoder(r.Body).Decode(&payload), r.Body.Close())
			select {
			case first <- observation{len(rows), payload, err}:
			default:
			}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: make(http.Header)}, nil
		})},
	})
	startCallbackReplayForTest(b)
	defer func() { b.stopCancel(); b.wg.Wait() }()
	require.NoError(t, b.doDeprovisionForTest(t, context.Background(), closeDeprovisionLeaseUUID))
	select {
	case got := <-first:
		require.NoError(t, got.err)
		require.Equal(t, closeDeprovisionLeaseUUID, got.payload.LeaseUUID)
		require.Equal(t, backend.CallbackStatusDeprovisioned, got.payload.Status)
		require.Zero(t, got.count, "the close callback arrived before the provision was removed from inventory")
	case <-time.After(10 * time.Second):
		t.Fatal("callback not sent")
	}
}
