package migration

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
)

func exampleCloseBinding(t *testing.T) CloseBinding {
	t.Helper()
	return CloseBinding{
		Source: RunningSource{Intent: exampleSource(t).Intent, ReleaseVersion: 1,
			ReleaseSHA256: strings.Repeat("a", 64), HeadSHA256: strings.Repeat("b", 64)},
		SourceFence: 3, DestinationFence: 7, TransactionSHA256: strings.Repeat("c", 64),
	}
}

func TestRunningCommandTypesCannotSubstitute(t *testing.T) {
	commands := []any{ExportGrant{}, ImportGrant{}, RetireExport{}, RetireImport{}, DrainExport{}, DrainImport{}, BindDestination{}, ReserveRunningDestination{}, AbortRunningDestination{}, BindStopped{}, PinRunning{}, AbortRunning{}, ArmClose{}, ExcludeClose{}, PinRetained{}, AbortSource{}, ReserveDestination{}, AbortDestination{}}
	for _, a := range commands {
		for _, b := range commands {
			if reflect.TypeOf(a) != reflect.TypeOf(b) {
				require.False(t, reflect.TypeOf(a).ConvertibleTo(reflect.TypeOf(b)), "%T converts to %T", a, b)
			}
		}
	}
}

func TestRunningCommandBoundaries(t *testing.T) {
	keys, err := hmacauth.NewVerifyKeys(testCommandSecret, "")
	require.NoError(t, err)
	v, authority, err := NewBoundary(keys)
	require.NoError(t, err)
	_, other, err := NewBoundary(keys)
	require.NoError(t, err)
	binding := exampleCloseBinding(t)
	source := binding.Source
	path := func(peer Peer, verb string) string {
		t.Helper()
		id, err := peer.identity()
		require.NoError(t, err)
		action, err := backendidentity.BoundPath(id, verb)
		require.NoError(t, err)
		return action
	}
	prepare := func(msg any, verb string) (*http.Request, []byte) {
		t.Helper()
		body, err := json.Marshal(msg)
		require.NoError(t, err)
		return commandRequest(body, path(source.Intent.Source, verb), time.Now()), body
	}
	r, body := prepare(source, PinRunningPath)
	pin, err := v.VerifyPinRunning(r, body)
	require.NoError(t, err)
	_, err = (Verifier{}).VerifyPinRunning(r, body)
	require.Error(t, err)
	for _, candidate := range []PinRunning{pin, {protectRunning: authenticatedRunning{source: source, expires: time.Now().Add(time.Hour)}}} {
		got, err := (Authority{}).PinRunning(candidate)
		require.Error(t, err)
		require.Zero(t, got)
	}
	_, err = v.VerifyAbortRunning(r, body)
	require.Error(t, err)
	_, err = v.VerifyPin(r, body)
	require.Error(t, err)
	_, err = v.VerifyPinRunning(commandRequest(body, path(source.Intent.Destination, PinRunningPath), time.Now()), body)
	require.Error(t, err)
	clear(body)
	observed, err := authority.PinRunning(pin)
	require.NoError(t, err)
	require.Equal(t, source, observed)
	_, err = other.PinRunning(pin)
	require.Error(t, err)
	pin.protectRunning.expires = time.Now().Add(-time.Minute)
	_, err = authority.PinRunning(pin)
	require.Error(t, err)

	r, body = prepare(source, AbortRunningPath)
	cancel, err := v.VerifyAbortRunning(r, body)
	require.NoError(t, err)
	_, err = v.VerifyPinRunning(r, body)
	require.Error(t, err)
	observed, err = authority.AbortRunning(cancel)
	require.NoError(t, err)
	require.Equal(t, source, observed)
	_, err = other.AbortRunning(cancel)
	require.Error(t, err)

	r, body = prepare(binding, ArmClosePath)
	arm, err := v.VerifyArmClose(r, body)
	require.NoError(t, err)
	_, err = (Verifier{}).VerifyArmClose(r, body)
	require.Error(t, err)
	for _, candidate := range []ArmClose{arm, {armClose: authenticatedClose{binding: binding, expires: time.Now().Add(time.Hour)}}} {
		got, err := (Authority{}).ArmClose(candidate)
		require.Error(t, err)
		require.Zero(t, got)
	}
	_, err = v.VerifyExcludeClose(r, body)
	require.Error(t, err)
	_, err = v.VerifyArmClose(commandRequest(body, path(source.Intent.Destination, ArmClosePath), time.Now()), body)
	require.Error(t, err)
	clear(body)
	accepted, err := authority.ArmClose(arm)
	require.NoError(t, err)
	require.Equal(t, binding, accepted)
	_, err = other.ArmClose(arm)
	require.Error(t, err)
	arm.armClose.expires = time.Now().Add(-time.Minute)
	_, err = authority.ArmClose(arm)
	require.Error(t, err)

	r, body = prepare(binding, ExcludeClosePath)
	exclude, err := v.VerifyExcludeClose(r, body)
	require.NoError(t, err)
	_, err = v.VerifyArmClose(r, body)
	require.Error(t, err)
	accepted, err = authority.ExcludeClose(exclude)
	require.NoError(t, err)
	require.Equal(t, binding, accepted)
	_, err = other.ExcludeClose(exclude)
	require.Error(t, err)

	_, err = authority.PinRunning(PinRunning{})
	require.Error(t, err)
	_, err = authority.AbortRunning(AbortRunning{})
	require.Error(t, err)
	_, err = authority.ArmClose(ArmClose{})
	require.Error(t, err)
	_, err = authority.ExcludeClose(ExcludeClose{})
	require.Error(t, err)
	_, err = v.VerifyPinRunning(prepare(exampleSource(t), PinRunningPath))
	require.Error(t, err)
	_, err = v.VerifyExcludeClose(prepare(source, ExcludeClosePath))
	require.Error(t, err)
	_, err = v.VerifyAbortRunning(prepare(binding, AbortRunningPath))
	require.Error(t, err)
}

func TestRunningSourceRequiresCompleteCloseBinding(t *testing.T) {
	keys, err := hmacauth.NewVerifyKeys(testCommandSecret, "")
	require.NoError(t, err)
	verifier, _, err := NewBoundary(keys)
	require.NoError(t, err)
	for _, alter := range []func(*CloseBinding){
		func(b *CloseBinding) { b.Source.ReleaseVersion = 0 },
		func(b *CloseBinding) { b.Source.ReleaseSHA256 = strings.Repeat("A", 64) },
		func(b *CloseBinding) { b.Source.HeadSHA256 = strings.Repeat("0", 64) },
		func(b *CloseBinding) { b.Source.Intent.PlacementRevision = 0 },
		func(b *CloseBinding) { b.SourceFence = 0 },
		func(b *CloseBinding) { b.DestinationFence = 0 },
		func(b *CloseBinding) { b.TransactionSHA256 = "" },
	} {
		b := exampleCloseBinding(t)
		alter(&b)
		body, err := json.Marshal(b)
		require.NoError(t, err)
		id, err := b.Source.Intent.Source.identity()
		require.NoError(t, err)
		path, err := backendidentity.BoundPath(id, ExcludeClosePath)
		require.NoError(t, err)
		c, err := verifier.VerifyExcludeClose(commandRequest(body, path, time.Now()), body)
		require.Error(t, err)
		require.Zero(t, c)
	}
}

func TestBindStoppedRequiresExactAuthority(t *testing.T) {
	keys, err := hmacauth.NewVerifyKeys(testCommandSecret, "")
	require.NoError(t, err)
	v, a, err := NewBoundary(keys)
	require.NoError(t, err)
	_, other, err := NewBoundary(keys)
	require.NoError(t, err)
	close := exampleCloseBinding(t)
	stopped := StoppedSource{Close: close, CloseIntentID: "e0c19c58-535c-4ee8-a802-ba3467c2bccb", RetentionFence: 8, Generation: 2, RowSHA256: strings.Repeat("d", 64)}
	signed := func(input StoppedSource, peer Peer, action string) (*http.Request, []byte) {
		t.Helper()
		body, err := json.Marshal(input)
		require.NoError(t, err)
		id, err := peer.identity()
		require.NoError(t, err)
		path, err := backendidentity.BoundPath(id, action)
		require.NoError(t, err)
		return commandRequest(body, path, time.Now()), body
	}
	src := stopped.Close.Source.Intent.Source
	cmd, err := v.VerifyBindStopped(signed(stopped, src, BindStoppedPath))
	require.NoError(t, err)
	result, err := a.BindStopped(cmd)
	require.NoError(t, err)
	require.Equal(t, stopped, result)
	_, err = other.BindStopped(cmd)
	require.Error(t, err)
	_, err = a.BindStopped(BindStopped{})
	require.Error(t, err)
	cmd.bindStoppedExpiry = time.Now().Add(-time.Minute)
	_, err = a.BindStopped(cmd)
	require.Error(t, err)
	_, err = v.VerifyBindStopped(signed(stopped, stopped.Close.Source.Intent.Destination, BindStoppedPath))
	require.Error(t, err)
	_, err = v.VerifyBindStopped(signed(stopped, src, ArmClosePath))
	require.Error(t, err)
	for _, change := range []func(*StoppedSource){
		func(s *StoppedSource) { s.Close.DestinationFence = 0 },
		func(s *StoppedSource) { s.CloseIntentID = "" },
		func(s *StoppedSource) { s.Generation = -1 },
		func(s *StoppedSource) { s.RetentionFence = 0 },
		func(s *StoppedSource) { s.RowSHA256 = strings.Repeat("0", 64) },
	} {
		bad := stopped
		change(&bad)
		zero, err := v.VerifyBindStopped(signed(bad, src, BindStoppedPath))
		require.Error(t, err)
		require.Zero(t, zero)
	}
}
