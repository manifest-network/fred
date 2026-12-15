package migration

import (
	"encoding/json"
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
)

func TestRetirementRequiresTheRightPeerRoleAndVerb(t *testing.T) {
	keys, err := hmacauth.NewVerifyKeys(testCommandSecret, "")
	require.NoError(t, err)
	v, a, err := NewBoundary(keys)
	require.NoError(t, err)
	_, foreign, err := NewBoundary(keys)
	require.NoError(t, err)
	scope := exampleTransfer(t)
	scope.Epoch = math.MaxUint64
	body, err := json.Marshal(scope)
	require.NoError(t, err)
	request := func(peer Peer, path string) *http.Request {
		t.Helper()
		id, err := peer.identity()
		require.NoError(t, err)
		bound, err := backendidentity.BoundPath(id, path)
		require.NoError(t, err)
		return commandRequest(body, bound, time.Now())
	}
	src, dst := scope.Source.Intent.Source, scope.Source.Intent.Destination
	for _, peer := range []Peer{src, dst} {
		for _, action := range []string{ExportPath, ImportPath, RetireExportPath, RetireImportPath} {
			r := request(peer, action)
			if action == RetireExportPath || action == RetireImportPath {
				_, err := v.VerifyExport(r, body)
				require.Error(t, err)
				_, err = v.VerifyImport(r, body)
				require.Error(t, err)
			}
			if action != RetireExportPath || peer != src {
				none, err := v.VerifyRetireExport(r, body)
				require.Error(t, err)
				require.Zero(t, none)
			}
			if action != RetireImportPath || peer != dst {
				none, err := v.VerifyRetireImport(r, body)
				require.Error(t, err)
				require.Zero(t, none)
			}
		}
	}
	out, err := v.VerifyRetireExport(request(src, RetireExportPath), body)
	require.NoError(t, err)
	in, err := v.VerifyRetireImport(request(dst, RetireImportPath), body)
	require.NoError(t, err)
	clear(body)
	for range 2 {
		export, err := a.RetireExport(out)
		require.NoError(t, err)
		require.Equal(t, scope, export)
		imp, err := a.RetireImport(in)
		require.NoError(t, err)
		require.Equal(t, scope, imp)
	}
	for _, wrong := range []Authority{{}, foreign} {
		_, err = wrong.RetireExport(out)
		require.Error(t, err)
		_, err = wrong.RetireImport(in)
		require.Error(t, err)
	}
	_, err = a.RetireExport(RetireExport{})
	require.Error(t, err)
	_, err = a.RetireImport(RetireImport{})
	require.Error(t, err)
	out.retireExport.expires = time.Now().Add(-time.Second)
	in.retireImport.expires = out.retireExport.expires
	_, err = a.RetireExport(out)
	require.Error(t, err)
	_, err = a.RetireImport(in)
	require.Error(t, err)
	scope.Epoch = 0
	body, err = json.Marshal(scope)
	require.NoError(t, err)
	_, err = v.VerifyRetireExport(request(src, RetireExportPath), body)
	require.Error(t, err)
	_, err = v.VerifyRetireImport(request(dst, RetireImportPath), body)
	require.Error(t, err)
}
