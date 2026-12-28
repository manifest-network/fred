package migration

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
)

func exampleDestination(t *testing.T) DestinationRequest {
	t.Helper()
	request := DestinationRequest{
		Source: exampleSource(t),
		Target: Target{
			Items:                []backend.LeaseItem{{ServiceName: "db", SKU: "large", Quantity: 1}, {ServiceName: "app", SKU: "small", Quantity: 2}},
			SourceProfilesSHA256: strings.Repeat("b", 64), DestinationQuoteSHA256: strings.Repeat("c", 64), PolicyRevision: 4,
		},
	}
	var err error
	request.Source.Intent.IntentSHA256, err = request.Target.Digest()
	require.NoError(t, err)
	return request
}

func TestDestinationCommandSeparation(t *testing.T) {
	keys, err := hmacauth.NewVerifyKeys(testCommandSecret, "")
	require.NoError(t, err)
	verifier, authority, err := NewBoundary(keys)
	require.NoError(t, err)
	_, other, err := NewBoundary(keys)
	require.NoError(t, err)
	want := exampleDestination(t)
	b, err := json.Marshal(want)
	require.NoError(t, err)
	id, err := want.Source.Intent.Destination.identity()
	require.NoError(t, err)
	path, err := backendidentity.BoundPath(id, ReservePath)
	require.NoError(t, err)
	now := time.Now()
	r := commandRequest(b, path, now)
	cmd, err := verifier.VerifyReserve(r, b)
	require.NoError(t, err)
	_, err = verifier.VerifyAbortDestination(r, b)
	require.Error(t, err)
	_, err = verifier.VerifyPin(r, b)
	require.Error(t, err)
	_, err = other.Reserve(cmd)
	require.Error(t, err)
	_, err = authority.Reserve(ReserveDestination{})
	require.Error(t, err)
	_, err = authority.AbortDestination(AbortDestination{})
	require.Error(t, err)
	for _, wrong := range []string{
		strings.Replace(path, want.Source.Intent.Destination.StorageID, want.Source.Intent.Source.StorageID, 1),
		path + "?debug=0", AbortDestinationPath,
	} {
		_, err = verifier.VerifyReserve(commandRequest(b, wrong, now), b)
		require.Error(t, err)
	}
	corrupt := append([]byte(`{"source":{},`), b[1:]...)
	_, err = verifier.VerifyReserve(commandRequest(corrupt, path, now), corrupt)
	require.Error(t, err)
	abortPath, err := backendidentity.BoundPath(id, AbortDestinationPath)
	require.NoError(t, err)
	cancel, err := verifier.VerifyAbortDestination(commandRequest(b, abortPath, now), b)
	require.NoError(t, err)
	_, err = other.AbortDestination(cancel)
	require.Error(t, err)
	expired := cmd
	expired.reserve.expires = now.Add(-time.Second)
	_, err = authority.Reserve(expired)
	require.Error(t, err)
	clear(b)
	for range 2 {
		booked, err := authority.Reserve(cmd)
		require.NoError(t, err)
		require.Equal(t, want, booked)
		booked.Target.Items[0].SKU = "changed"
		canceled, err := authority.AbortDestination(cancel)
		require.NoError(t, err)
		require.Equal(t, want, canceled)
		clear(canceled.Target.Items)
	}
}

func TestDestinationIntentBindsWholeStack(t *testing.T) {
	request := exampleDestination(t)
	require.NoError(t, request.Validate())
	for name, alter := range map[string]func(*Target){
		"order":             func(t *Target) { slices.Reverse(t.Items) },
		"quantity":          func(t *Target) { t.Items[1].Quantity++ },
		"sku":               func(t *Target) { t.Items[1].SKU = "other" },
		"domain":            func(t *Target) { t.Items[1].CustomDomain = "other.example" },
		"layout bytes":      func(t *Target) { t.LayoutBytes++ },
		"policy":            func(t *Target) { t.PolicyRevision++ },
		"source":            func(t *Target) { t.SourceProfilesSHA256 = strings.Repeat("8", 64) },
		"quote":             func(t *Target) { t.DestinationQuoteSHA256 = strings.Repeat("8", 64) },
		"invalid quantity":  func(t *Target) { t.Items[1].Quantity = backend.MaxOperationQuantity },
		"blank sku":         func(t *Target) { t.Items[1].SKU = " " },
		"duplicate service": func(t *Target) { t.Items[1].ServiceName = t.Items[0].ServiceName },
		"missing service":   func(t *Target) { t.Items[1].ServiceName = "" },
	} {
		t.Run(name, func(t *testing.T) {
			clone := request.Clone()
			alter(&clone.Target)
			require.Error(t, clone.Validate())
			require.NoError(t, request.Validate())
		})
	}
}
