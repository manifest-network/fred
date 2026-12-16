package worker

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
)

func TestImportReturnRefusesIncompleteAuthority(t *testing.T) {
	for _, other := range []any{LaunchAttempt{}, LaunchClaim{}, Exclusive{}, StageRoot{}, stream.Delivery{}, ExportReturn{}, CheckedExport{}, Comparison{}, TreeFacts{}} {
		require.False(t, reflect.TypeOf(other).ConvertibleTo(reflect.TypeOf(ImportReturn{})))
		require.False(t, reflect.TypeOf(other).ConvertibleTo(reflect.TypeOf(CheckedImport{})))
	}
	scope := sampleTransfer(t)
	p, other := pairWorkers(t, scope), pairWorkers(t, scope)
	a, marker := emptyPins(t)
	stage, err := CaptureStage(scope, a.root.Dev, a.volume, marker, a.bindings)
	require.NoError(t, err)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	var claim LaunchClaim
	var x Exclusive
	for _, tc := range []struct {
		ctx    context.Context
		link   stream.ReceiverLink
		owner  importCustody
		target StageRoot
	}{
		{nil, p.receiver, noCustody{}, stage},
		{canceled, p.receiver, noCustody{}, stage},
		{t.Context(), other.receiver, noCustody{}, stage},
		{t.Context(), p.receiver, nil, stage},
		{t.Context(), p.receiver, noCustody{}, StageRoot{}},
		{t.Context(), p.receiver, noCustody{}, stage},
	} {
		got, err := claim.ReceiveImport(tc.ctx, x, Device{}, tc.link, p.target, p.b, tc.owner, tc.target)
		require.Error(t, err)
		require.Zero(t, got)
	}
	for _, proof := range []ImportReturn{{}, {returnedImport: &comparedImport{}}, {returnedStage: stage.stagedPins, returnedImport: &comparedImport{importCommand: &loaderCommand{}, importReader: &readerCommand{}}}} {
		checked, err := claim.CheckImportReturn(x, proof, stage, p.receiver, scope, Device{})
		require.ErrorIs(t, err, ErrDomain)
		require.Zero(t, checked)
		stamp, result, err := checked.CheckReturnedImportDomain()
		require.ErrorIs(t, err, ErrDomain)
		require.Empty(t, stamp)
		require.Zero(t, result)
	}
}

// Exercise the file inspection independently of the domain. Use two
// real descriptor submissions and the in-process comparison oracle.
func TestImportReturnChecksBothStageLoans(t *testing.T) {
	scope := sampleTransfer(t)
	a, marker := emptyPins(t)
	stage, err := CaptureStage(scope, a.root.Dev, a.volume, marker, a.bindings)
	require.NoError(t, err)
	deliver := func(tree treeAnchor) rootDelivery {
		t.Helper()
		loan, peer, err := tree.prepareLoan(scope, stagedTree)
		require.NoError(t, err)
		defer peer.Close()
		defer loan.abandonLoan()
		_, err = loan.submitLoan(loan.pendingLoan.loanExpected)
		require.NoError(t, err)
		return loan
	}
	writer := deliver(a)
	for _, name := range []string{"data", "var/db", "var/shared/cache"} {
		require.NoError(t, os.MkdirAll(filepath.Join(a.volume.Name(), name), 0700))
	}
	a.root = fileStat(t, a.volume)
	reader := deliver(a)
	stopped, err := a.observeStopped(t.Context(), scope)
	require.NoError(t, err)
	compared, err := a.compareReceived(t.Context(), scope, stopped)
	require.NoError(t, err)
	r := comparedImport{
		importCommand:    &loaderCommand{commandLoan: writer},
		importReader:     &readerCommand{readerLoan: reader},
		importComparison: compared,
	}
	check := func() error { return r.checkComparedStage(stage, scope) }
	require.ErrorIs(t, check(), errRootLoan, "a spent writer has no authenticated delivery")
	writer.pendingLoan.verificationReserved.Store(true)
	require.NoError(t, check())
	r.importReader.readerLoan = writer
	require.ErrorIs(t, check(), errRootLoan, "the empty snapshot is stale after rsync")
	r.importReader.readerLoan = deliver(observeAnchor(t, a.volume.Name()))
	require.ErrorIs(t, check(), errRootLoan, "a reopened handle cannot substitute for the loan")
	r.importReader.readerLoan = reader
	reader.pendingLoan.loanSpent.Store(false)
	require.ErrorIs(t, check(), errRootLoan)
	reader.pendingLoan.loanSpent.Store(true)

	for _, scenario := range []string{"scope", "device", "root", "marker", "digest"} {
		t.Run(scenario, func(t *testing.T) {
			other := *compared.compared
			switch scenario {
			case "scope":
				other.scope[0] ^= 1
			case "device":
				other.facts.Device++
			case "root":
				other.facts.RootInode++
			case "marker":
				other.facts.MarkerInode++
			case "digest":
				clear(other.facts.TreeSHA256[:])
			}
			changed := r
			changed.importComparison = Comparison{compared: &other}
			require.ErrorIs(t, changed.checkComparedStage(stage, scope), errRootLoan)
		})
	}
	require.NoError(t, check())
	require.NoError(t, os.Mkdir(filepath.Join(a.volume.Name(), "late"), 0700))
	require.ErrorIs(t, check(), errRootLoan, "the compared directory changed")
}
