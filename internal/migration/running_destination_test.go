package migration

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
)

func TestRunningDestinationCommandBoundaries(t *testing.T) {
	keys, err := hmacauth.NewVerifyKeys(testCommandSecret, "")
	require.NoError(t, err)
	v, a, err := NewBoundary(keys)
	require.NoError(t, err)
	_, foreign, err := NewBoundary(keys)
	require.NoError(t, err)
	request := exampleDestination(t)
	binding := exampleCloseBinding(t)
	binding.Source.Intent = request.Source.Intent
	src, dest := binding.Source.Intent.Source, binding.Source.Intent.Destination
	want := RunningDestinationRequest{Origin: binding.Origin(), Target: request.Target}
	stop := StoppedSource{Close: binding, CloseIntentID: "e0c19c58-535c-4ee8-a802-ba3467c2bccb", RetentionFence: 7, Generation: 2, RowSHA256: strings.Repeat("d", 64)}
	signed := func(body any, peer Peer, path string) (*http.Request, []byte) {
		t.Helper()
		data, err := json.Marshal(body)
		require.NoError(t, err)
		id, err := peer.identity()
		require.NoError(t, err)
		uri, err := backendidentity.BoundPath(id, path)
		require.NoError(t, err)
		return commandRequest(data, uri, time.Now()), data
	}
	reserve, err := v.VerifyReserveRunningDestination(signed(want, dest, ReserveRunningDestinationPath))
	require.NoError(t, err)
	cancel, err := v.VerifyAbortRunningDestination(signed(want, dest, AbortRunningDestinationPath))
	require.NoError(t, err)
	bind, err := v.VerifyBindDestination(signed(stop, dest, BindDestinationPath))
	require.NoError(t, err)
	for range 2 {
		got, err := a.ReserveRunningDestination(reserve)
		require.NoError(t, err)
		require.Equal(t, want, got)
		got.Target.Items[0].SKU = "modified"
		revoked, err := a.AbortRunningDestination(cancel)
		require.NoError(t, err)
		require.Equal(t, want, revoked)
		revoked.Target.Items[0].Quantity++
		bound, err := a.BindDestination(bind)
		require.NoError(t, err)
		require.Equal(t, stop, bound)
	}
	for _, wrong := range []Authority{{}, foreign} {
		_, err = wrong.ReserveRunningDestination(reserve)
		require.Error(t, err)
		_, err = wrong.AbortRunningDestination(cancel)
		require.Error(t, err)
		_, err = wrong.BindDestination(bind)
		require.Error(t, err)
	}
	_, err = a.ReserveRunningDestination(ReserveRunningDestination{})
	require.Error(t, err)
	_, err = a.AbortRunningDestination(AbortRunningDestination{})
	require.Error(t, err)
	_, err = a.BindDestination(BindDestination{})
	require.Error(t, err)
	past := time.Now().Add(-time.Second)
	reserve.reserveLive.expires, cancel.cancelLive.expires, bind.bindDestinationExpiry = past, past, past
	_, err = a.ReserveRunningDestination(reserve)
	require.Error(t, err)
	_, err = a.AbortRunningDestination(cancel)
	require.Error(t, err)
	_, err = a.BindDestination(bind)
	require.Error(t, err)

	_, err = v.VerifyReserveRunningDestination(signed(request, dest, ReserveRunningDestinationPath))
	require.Error(t, err)
	_, err = v.VerifyReserveRunningDestination(signed(want, src, ReserveRunningDestinationPath))
	require.Error(t, err)
	_, err = v.VerifyReserveRunningDestination(signed(want, dest, AbortRunningDestinationPath))
	require.Error(t, err)
	_, err = v.VerifyAbortRunningDestination(signed(want, dest, ReserveRunningDestinationPath))
	require.Error(t, err)
	_, err = v.VerifyBindDestination(signed(stop, src, BindStoppedPath))
	require.Error(t, err)
	_, err = v.VerifyBindDestination(signed(stop, src, BindDestinationPath))
	require.Error(t, err)
	_, err = v.VerifyBindStopped(signed(stop, dest, BindDestinationPath))
	require.Error(t, err)
	for _, change := range []func(*RunningDestinationRequest){
		func(r *RunningDestinationRequest) { r.Origin.SourceFence = 0 },
		func(r *RunningDestinationRequest) { r.Origin.Source.ReleaseVersion = 0 },
		func(r *RunningDestinationRequest) {
			r.Origin.Source.Intent.Tenant = strings.Repeat("a", maxSourceCommandBytes)
		},
		func(r *RunningDestinationRequest) { r.Target.PolicyRevision++ },
	} {
		bad := want
		change(&bad)
		_, err = v.VerifyReserveRunningDestination(signed(bad, dest, ReserveRunningDestinationPath))
		require.Error(t, err)
	}
	stop.Close.DestinationFence = 0
	_, err = v.VerifyBindDestination(signed(stop, dest, BindDestinationPath))
	require.Error(t, err)
}
