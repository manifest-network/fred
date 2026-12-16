package migration

import (
	"encoding/json"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
)

func exampleTransfer(t *testing.T) Transfer {
	t.Helper()
	old := exampleSource(t)
	pin, err := old.Protected(7, strings.Repeat("7", 64))
	require.NoError(t, err)
	return Transfer{Source: pin, DestinationFence: 4, LayoutSHA256: strings.Repeat("5", 64), Volume: 1, Epoch: 1}
}

func TestTransferBindsOriginAndBothFences(t *testing.T) {
	old := exampleSource(t)
	row := strings.Repeat("7", 64)
	pin, err := old.Protected(7, row)
	require.NoError(t, err)
	require.Equal(t, old.Generation+1, pin.Generation)
	require.Equal(t, row, pin.RowSHA256)
	require.Equal(t, old.Intent, pin.Intent)
	_, err = old.Protected(7, old.RowSHA256)
	require.Error(t, err)
	_, err = old.Protected(0, row)
	require.Error(t, err)
	overflow := old
	overflow.Generation = math.MaxInt
	_, err = overflow.Protected(7, row)
	require.Error(t, err)
	stop := StoppedSource{Close: exampleCloseBinding(t), CloseIntentID: "e0c19c58-535c-4ee8-a802-ba3467c2bccb", RetentionFence: 7, Generation: pin.Generation, RowSHA256: row}
	stop.Close.Source.Intent = old.Intent
	live, err := stop.Protected()
	require.NoError(t, err)
	require.NotEqual(t, pin.OriginSHA256, live.OriginSHA256)
	live.OriginSHA256 = pin.OriginSHA256
	require.Equal(t, pin, live)
	first, err := stop.Protected()
	require.NoError(t, err)
	for _, change := range []func(*StoppedSource){
		func(s *StoppedSource) { s.Close.TransactionSHA256 = strings.Repeat("9", 64) },
		func(s *StoppedSource) { s.Close.SourceFence++ },
		func(s *StoppedSource) { s.Close.DestinationFence++ },
		func(s *StoppedSource) { s.Close.Source.ReleaseVersion++ },
		func(s *StoppedSource) { s.CloseIntentID = s.Close.Source.Intent.SourceLease },
	} {
		bad := stop
		change(&bad)
		other, err := bad.Protected()
		require.NoError(t, err)
		require.NotEqual(t, first.OriginSHA256, other.OriginSHA256)
	}
	sample := exampleTransfer(t)
	digest, err := sample.Digest()
	require.NoError(t, err)
	for _, change := range []func(*Transfer){
		func(s *Transfer) { s.Source.Intent.PlacementRevision++ },
		func(s *Transfer) { s.Source.OriginSHA256 = strings.Repeat("b", 64) },
		func(s *Transfer) { s.Source.SourceFence++ },
		func(s *Transfer) { s.Source.Generation++ },
		func(s *Transfer) { s.Source.RowSHA256 = strings.Repeat("e", 64) },
		func(s *Transfer) { s.DestinationFence++ },
		func(s *Transfer) { s.LayoutSHA256 = strings.Repeat("4", 64) },
		func(s *Transfer) { s.Volume++ },
		func(s *Transfer) { s.Epoch++ },
	} {
		different := sample
		change(&different)
		next, err := different.Digest()
		require.NoError(t, err)
		require.NotEqual(t, digest, next)
	}
}

func TestTransferGrantRolePeerIssuerAndExpiry(t *testing.T) {
	keys, err := hmacauth.NewVerifyKeys(testCommandSecret, "")
	require.NoError(t, err)
	v, a, err := NewBoundary(keys)
	require.NoError(t, err)
	_, other, err := NewBoundary(keys)
	require.NoError(t, err)
	input := exampleTransfer(t)
	signed := func(value Transfer, peer Peer, action string) (*http.Request, []byte) {
		t.Helper()
		id, err := peer.identity()
		require.NoError(t, err)
		path, err := backendidentity.BoundPath(id, action)
		require.NoError(t, err)
		body, err := json.Marshal(value)
		require.NoError(t, err)
		return commandRequest(body, path, time.Now()), body
	}
	src, dst := input.Source.Intent.Source, input.Source.Intent.Destination
	exp, err := v.VerifyExport(signed(input, src, ExportPath))
	require.NoError(t, err)
	imp, err := v.VerifyImport(signed(input, dst, ImportPath))
	require.NoError(t, err)
	for range 2 {
		got, err := a.Export(exp)
		require.NoError(t, err)
		require.Equal(t, input, got)
		got, err = a.Import(imp)
		require.NoError(t, err)
		require.Equal(t, input, got)
	}
	_, err = v.VerifyImport(signed(input, src, ExportPath))
	require.Error(t, err)
	_, err = v.VerifyImport(signed(input, src, ImportPath))
	require.Error(t, err)
	_, err = v.VerifyExport(signed(input, dst, ImportPath))
	require.Error(t, err)
	_, err = v.VerifyExport(signed(input, dst, ExportPath))
	require.Error(t, err)
	_, err = a.Export(ExportGrant{})
	require.Error(t, err)
	_, err = a.Import(ImportGrant{})
	require.Error(t, err)
	for _, wrong := range []Authority{{}, other} {
		_, err = wrong.Export(exp)
		require.Error(t, err)
		_, err = wrong.Import(imp)
		require.Error(t, err)
	}
	exp.authorizeExport.expires = time.Now().Add(-time.Second)
	imp.authorizeImport.expires = exp.authorizeExport.expires
	_, err = a.Export(exp)
	require.Error(t, err)
	_, err = a.Import(imp)
	require.Error(t, err)
	for _, change := range []func(*Transfer){
		func(s *Transfer) { s.Source.Intent.Source = s.Source.Intent.Destination },
		func(s *Transfer) { s.Source.OriginSHA256 = "" },
		func(s *Transfer) { s.Source.SourceFence = 0 },
		func(s *Transfer) { s.Source.RowSHA256 = strings.Repeat("0", 64) },
		func(s *Transfer) { s.Source.Generation = -1 },
		func(s *Transfer) { s.DestinationFence = 0 },
		func(s *Transfer) { s.LayoutSHA256 = strings.Repeat("F", 64) },
		func(s *Transfer) { s.Volume = 0 },
		func(s *Transfer) { s.Volume = backend.MaxOperationQuantity + 1 },
		func(s *Transfer) { s.Epoch = 0 },
	} {
		bad := input
		change(&bad)
		_, err = v.VerifyExport(signed(bad, src, ExportPath))
		require.Error(t, err)
		_, err = v.VerifyImport(signed(bad, dst, ImportPath))
		require.Error(t, err)
		_, err = bad.Digest()
		require.Error(t, err)
	}
}
