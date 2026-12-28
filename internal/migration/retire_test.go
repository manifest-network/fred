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
		for _, action := range []string{ExportPath, ImportPath, RetireExportPath, RetireImportPath, DrainExportPath, DrainImportPath, CloseExportsPath} {
			r := request(peer, action)
			if action != ExportPath && action != ImportPath {
				_, err := v.VerifyExport(r, body)
				require.Error(t, err)
				_, err = v.VerifyImport(r, body)
				require.Error(t, err)
			}
			if action != CloseExportsPath || peer != src {
				none, err := v.VerifyCloseExports(r, body)
				require.Error(t, err)
				require.Zero(t, none)
			}
			if action != DrainExportPath || peer != src {
				none, err := v.VerifyDrainExport(r, body)
				require.Error(t, err)
				require.Zero(t, none)
			}
			if action != DrainImportPath || peer != dst {
				none, err := v.VerifyDrainImport(r, body)
				require.Error(t, err)
				require.Zero(t, none)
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
	stop, err := v.VerifyCloseExports(request(src, CloseExportsPath), body)
	require.NoError(t, err)
	_, err = (Verifier{}).VerifyCloseExports(request(src, CloseExportsPath), body)
	require.Error(t, err)
	out, err := v.VerifyRetireExport(request(src, RetireExportPath), body)
	require.NoError(t, err)
	in, err := v.VerifyRetireImport(request(dst, RetireImportPath), body)
	require.NoError(t, err)
	send, err := v.VerifyDrainExport(request(src, DrainExportPath), body)
	require.NoError(t, err)
	recv, err := v.VerifyDrainImport(request(dst, DrainImportPath), body)
	require.NoError(t, err)
	_, err = (Verifier{}).VerifyDrainExport(request(src, DrainExportPath), body)
	require.Error(t, err)
	_, err = (Verifier{}).VerifyDrainImport(request(dst, DrainImportPath), body)
	require.Error(t, err)
	clear(body)
	for range 2 {
		closed, err := a.CloseExports(stop)
		require.NoError(t, err)
		require.Equal(t, scope, closed)
		export, err := a.RetireExport(out)
		require.NoError(t, err)
		require.Equal(t, scope, export)
		imp, err := a.RetireImport(in)
		require.NoError(t, err)
		require.Equal(t, scope, imp)
		de, err := a.DrainExport(send)
		require.NoError(t, err)
		require.Equal(t, scope, de)
		di, err := a.DrainImport(recv)
		require.NoError(t, err)
		require.Equal(t, scope, di)
	}
	for _, wrong := range []Authority{{}, foreign} {
		_, err = wrong.CloseExports(stop)
		require.Error(t, err)
		_, err = wrong.DrainExport(send)
		require.Error(t, err)
		_, err = wrong.DrainImport(recv)
		require.Error(t, err)
		_, err = wrong.RetireExport(out)
		require.Error(t, err)
		_, err = wrong.RetireImport(in)
		require.Error(t, err)
	}
	_, err = a.CloseExports(CloseExports{})
	require.Error(t, err)
	_, err = a.RetireExport(RetireExport{})
	require.Error(t, err)
	_, err = a.RetireImport(RetireImport{})
	require.Error(t, err)
	_, err = a.DrainExport(DrainExport{})
	require.Error(t, err)
	_, err = a.DrainImport(DrainImport{})
	require.Error(t, err)
	// Even an unexpired payload cannot match a zero authority by
	// comparing two absent issuer pointers. Exercise the shared check
	// through every transfer command so other refusals cannot mask it.
	unissued := authenticatedTransfer{scope: scope, expires: time.Now().Add(time.Minute)}
	for _, check := range []func() (Transfer, error){
		func() (Transfer, error) { return (Authority{}).CloseExports(CloseExports{closeExports: unissued}) },
		func() (Transfer, error) { return (Authority{}).DrainExport(DrainExport{drainExport: unissued}) },
		func() (Transfer, error) { return (Authority{}).DrainImport(DrainImport{drainImport: unissued}) },
		func() (Transfer, error) { return (Authority{}).RetireExport(RetireExport{retireExport: unissued}) },
		func() (Transfer, error) { return (Authority{}).RetireImport(RetireImport{retireImport: unissued}) },
		func() (Transfer, error) { return (Authority{}).Export(ExportGrant{authorizeExport: unissued}) },
		func() (Transfer, error) { return (Authority{}).Import(ImportGrant{authorizeImport: unissued}) },
	} {
		got, err := check()
		require.Error(t, err)
		require.Zero(t, got)
	}
	out.retireExport.expires = time.Now().Add(-time.Second)
	stop.closeExports.expires = out.retireExport.expires
	_, err = a.CloseExports(stop)
	require.Error(t, err)
	send.drainExport.expires = out.retireExport.expires
	recv.drainImport.expires = send.drainExport.expires
	_, err = a.DrainExport(send)
	require.Error(t, err)
	_, err = a.DrainImport(recv)
	require.Error(t, err)
	in.retireImport.expires = out.retireExport.expires
	_, err = a.RetireExport(out)
	require.Error(t, err)
	_, err = a.RetireImport(in)
	require.Error(t, err)
	scope.Epoch = 0
	body, err = json.Marshal(scope)
	require.NoError(t, err)
	_, err = v.VerifyCloseExports(request(src, CloseExportsPath), body)
	require.Error(t, err)
	_, err = v.VerifyDrainExport(request(src, DrainExportPath), body)
	require.Error(t, err)
	_, err = v.VerifyDrainImport(request(dst, DrainImportPath), body)
	require.Error(t, err)
	_, err = v.VerifyRetireExport(request(src, RetireExportPath), body)
	require.Error(t, err)
	_, err = v.VerifyRetireImport(request(dst, RetireImportPath), body)
	require.Error(t, err)
}
