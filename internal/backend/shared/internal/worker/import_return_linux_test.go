package worker

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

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
	type nilContext struct{ context.Context }
	var nilOwner *noCustody
	var claim LaunchClaim
	var x Exclusive
	for _, tc := range []struct {
		ctx    context.Context
		link   stream.ReceiverLink
		owner  importCustody
		target StageRoot
		want   error
	}{
		{nil, p.receiver, noCustody{}, stage, errRootLoan},
		{(*nilContext)(nil), p.receiver, noCustody{}, stage, errRootLoan},
		{t.Context(), p.receiver, nilOwner, stage, errRootLoan},
		{canceled, p.receiver, noCustody{}, stage, errRootLoan},
		{t.Context(), other.receiver, noCustody{}, stage, errRootLoan},
		{t.Context(), p.receiver, nil, stage, errRootLoan},
		{t.Context(), p.receiver, noCustody{}, StageRoot{}, errRootLoan},
		{t.Context(), p.receiver, noCustody{}, stage, ErrDomain},
	} {
		got, err := claim.ReceiveImport(tc.ctx, x, Device{}, tc.link, p.target, p.b, tc.owner, tc.target)
		require.ErrorIs(t, err, tc.want)
		require.Zero(t, got)
	}
	var missing claimedImportCustody
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	require.ErrorIs(t, missing.CheckImportClaim(ctx, p.receiver, scope, LaunchAttempt{}), ErrDomain)
	// Keep a live command and deadline so only the typed nil blocks
	// admission. Invoking its value-receiver method would panic.
	l, cmd := issuedTestCommand(t)
	missing.expectedClaim = LaunchClaim{claimBinding: &launchBinding{claimLease: l}}
	missing.innerOwner = nilOwner
	require.ErrorIs(t, missing.CheckImportClaim(ctx, p.receiver, scope, LaunchAttempt{checkingCommand: cmd}), ErrDomain)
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
	reader.pendingLoan.verificationReserved.Store(true)
	require.ErrorIs(t, check(), errRootLoan, "a consumed writer cannot be the reader")
	reader.pendingLoan.verificationReserved.Store(false)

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

// Keep every stat field unchanged. A stale empty snapshot must not be
// the reason that aliasing the writer loan fails.
func TestImportReturnNeedsSeparateReaderLoan(t *testing.T) {
	scope := sampleTransfer(t)
	a, marker := emptyPins(t)
	stage, err := CaptureStage(scope, a.root.Dev, a.volume, marker, a.bindings)
	require.NoError(t, err)
	loan, peer, err := a.prepareLoan(scope, stagedTree)
	require.NoError(t, err)
	defer peer.Close()
	defer loan.abandonLoan()
	_, err = loan.submitLoan(loan.pendingLoan.loanExpected)
	require.NoError(t, err)
	loan.pendingLoan.verificationReserved.Store(true)
	digest, err := scope.Digest()
	require.NoError(t, err)
	facts := TreeFacts{Device: a.root.Dev, RootInode: a.root.Ino, MarkerInode: a.marker.Ino}
	facts.TreeSHA256[0] = 1
	r := comparedImport{
		importCommand:    &loaderCommand{commandLoan: loan},
		importReader:     &readerCommand{readerLoan: loan},
		importComparison: Comparison{compared: &comparisonResult{scope: digest, facts: facts}},
	}
	phase, err := stage.PhaseAt(LaunchAttempt{checkingCommand: r.importCommand}, scope)
	require.NoError(t, err)
	require.Equal(t, StageDelivered, phase)
	reader, port, err := a.prepareLoan(scope, stagedTree)
	require.NoError(t, err)
	defer port.Close()
	defer reader.abandonLoan()
	_, err = reader.submitLoan(reader.pendingLoan.loanExpected)
	require.NoError(t, err)
	r.importReader.readerLoan = reader
	require.NoError(t, r.checkComparedStage(stage, scope))
	r.importReader.readerLoan = loan
	require.ErrorIs(t, r.checkComparedStage(stage, scope), errRootLoan)
}

func TestStageIdentityAfterDelivery(t *testing.T) {
	initial := unix.Stat_t{Dev: 1, Ino: 8, Mode: unix.S_IFDIR | 0700, Uid: 5, Gid: 6, Nlink: 2}
	current := initial
	current.Nlink++
	current.Mtim.Sec++
	current.Ctim.Sec++
	current.Size++
	require.True(t, sameStageIdentity(initial, current))
	unidentified := initial
	unidentified.Ino = 0
	require.False(t, sameStageIdentity(unidentified, unidentified))
	for _, change := range []func(*unix.Stat_t){
		func(s *unix.Stat_t) { s.Dev++ },
		func(s *unix.Stat_t) { s.Ino++ },
		func(s *unix.Stat_t) { s.Mode ^= 0100 },
		func(s *unix.Stat_t) { s.Uid++ },
		func(s *unix.Stat_t) { s.Gid++ },
		func(s *unix.Stat_t) { s.Nlink = 1 },
	} {
		other := current
		change(&other)
		require.False(t, sameStageIdentity(initial, other))
	}
}
