package worker

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
)

type funcExportCustody func(context.Context, stream.SenderLink, migration.Transfer, LaunchAttempt) error

func (f funcExportCustody) CheckExportClaim(ctx context.Context, link stream.SenderLink, scope migration.Transfer, a LaunchAttempt) error {
	return f(ctx, link, scope, a)
}

func TestExportReturnRefusesIncompleteAuthority(t *testing.T) {
	for _, other := range []any{LaunchAttempt{}, LaunchClaim{}, Exclusive{}, stream.Publication{}, Comparison{}} {
		require.False(t, reflect.TypeOf(other).ConvertibleTo(reflect.TypeOf(ExportReturn{})))
	}
	scope := sampleTransfer(t)
	p := pairWorkers(t, scope)
	other := pairWorkers(t, scope)
	a, marker := stoppedPins(t)
	source, err := CaptureSource(scope, a.root.Dev, a.volume, marker, a.bindings)
	require.NoError(t, err)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	type nilContext struct{ context.Context }
	var c LaunchClaim
	var x Exclusive
	for _, tc := range []struct {
		ctx   context.Context
		link  stream.SenderLink
		owner exportCustody
	}{
		{nil, p.sender, noCustody{}},
		{(*nilContext)(nil), p.sender, noCustody{}},
		{canceled, p.sender, noCustody{}},
		{t.Context(), other.sender, noCustody{}},
		{t.Context(), p.sender, nil},
		{t.Context(), p.sender, funcExportCustody(nil)},
		{t.Context(), p.sender, noCustody{}},
	} {
		got, err := c.SendExport(tc.ctx, x, Device{}, tc.link, p.source, p.a, tc.owner, source)
		require.Error(t, err)
		require.Zero(t, got)
	}
	for _, r := range []ExportReturn{{}, {returnedExport: &publishedExport{}}, {returnedExport: &publishedExport{exportCommand: &loaderCommand{}}}} {
		checked, err := c.CheckExportReturn(x, r, source, p.sender, scope, Device{})
		require.ErrorIs(t, err, ErrDomain)
		require.Zero(t, checked)
		stamp, err := checked.CheckReturnedDomain()
		require.ErrorIs(t, err, ErrDomain)
		require.Empty(t, stamp)
	}
}

func TestExportReturnRefusesMismatchedCustodyWrapper(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	scope := sampleTransfer(t)
	p := pairWorkers(t, scope)
	l, cmd1 := issuedTestCommand(t)
	claim := LaunchClaim{claimBinding: &launchBinding{claimLease: l}}
	competing := LaunchClaim{claimBinding: &launchBinding{claimLease: l}}
	cmd2 := &loaderCommand{}
	attempt := LaunchAttempt{checkingCommand: cmd1}

	probe := claimedExportCustody{
		expectedClaim: claim,
		innerOwner: funcExportCustody(func(seen context.Context, _ stream.SenderLink, _ migration.Transfer, _ LaunchAttempt) error {
			require.Same(t, ctx, seen)
			return ErrOccupied
		}),
	}
	stopped, stop := context.WithCancel(ctx)
	stop()
	for _, lost := range []context.Context{nil, stopped, context.Background()} {
		require.ErrorIs(t, probe.CheckExportClaim(lost, p.sender, scope, attempt), ErrDomain)
	}
	require.ErrorIs(t, probe.CheckExportClaim(ctx, p.sender, scope, attempt), ErrOccupied)
	err := claimedExportCustody{expectedClaim: claim}.CheckExportClaim(ctx, p.sender, scope, attempt)
	require.ErrorIs(t, err, ErrDomain)
	err = claimedExportCustody{expectedClaim: claim, innerOwner: funcExportCustody(nil)}.CheckExportClaim(ctx, p.sender, scope, attempt)
	require.ErrorIs(t, err, ErrDomain)

	err = claimedExportCustody{
		expectedClaim: claim,
		innerOwner: funcExportCustody(func(context.Context, stream.SenderLink, migration.Transfer, LaunchAttempt) error {
			return ErrOccupied
		}),
	}.CheckExportClaim(ctx, p.sender, scope, attempt)
	require.ErrorIs(t, err, ErrOccupied)
	require.Nil(t, claim.claimBinding.boundCommand)

	// Returning nil without binding the expected claim must fail without
	// mutating boundCommand.
	err = claimedExportCustody{
		expectedClaim: claim,
		innerOwner: funcExportCustody(func(context.Context, stream.SenderLink, migration.Transfer, LaunchAttempt) error {
			return nil
		}),
	}.CheckExportClaim(ctx, p.sender, scope, attempt)
	require.ErrorIs(t, err, ErrDomain)
	require.Nil(t, claim.claimBinding.boundCommand)

	// Binding a competing claim on the same lease must fail without binding
	// the caller's claim.
	err = claimedExportCustody{
		expectedClaim: claim,
		innerOwner: funcExportCustody(func(_ context.Context, _ stream.SenderLink, _ migration.Transfer, a LaunchAttempt) error {
			l.mu.Lock()
			competing.claimBinding.boundCommand = a.checkingCommand
			a.checkingCommand.boundClaim = competing.claimBinding
			l.mu.Unlock()
			return nil
		}),
	}.CheckExportClaim(ctx, p.sender, scope, attempt)
	require.ErrorIs(t, err, ErrDomain)
	require.Nil(t, claim.claimBinding.boundCommand)
	require.Same(t, cmd1, competing.claimBinding.boundCommand)

	// Binding the caller's claim to a different command must fail.
	l.mu.Lock()
	claim.claimBinding.boundCommand = cmd2
	l.mu.Unlock()
	err = claimedExportCustody{
		expectedClaim: claim,
		innerOwner: funcExportCustody(func(context.Context, stream.SenderLink, migration.Transfer, LaunchAttempt) error {
			return nil
		}),
	}.CheckExportClaim(ctx, p.sender, scope, attempt)
	require.ErrorIs(t, err, ErrDomain)

	// A forward link alone cannot authorize another claim's command.
	noop := funcExportCustody(func(context.Context, stream.SenderLink, migration.Transfer, LaunchAttempt) error { return nil })
	custody := claimedExportCustody{expectedClaim: claim, innerOwner: noop}
	l.mu.Lock()
	claim.claimBinding.boundCommand = cmd1
	l.mu.Unlock()
	require.ErrorIs(t, custody.CheckExportClaim(ctx, p.sender, scope, attempt), ErrDomain)
	require.Same(t, competing.claimBinding, cmd1.boundClaim)

	// The original bidirectional binding also requires both source pins.
	original := claimedExportCustody{expectedClaim: competing, innerOwner: noop}
	require.ErrorIs(t, original.CheckExportClaim(ctx, p.sender, scope, attempt), errRootLoan)
	tree, marker := stoppedPins(t)
	source, err := CaptureSource(scope, tree.root.Dev, tree.volume, marker, tree.bindings)
	require.NoError(t, err)
	require.ErrorIs(t, source.sourcePins.checkSourceLoan(nil, scope), errRootLoan)
	loan, peer, err := tree.prepareLoan(scope, stoppedTree)
	require.NoError(t, err)
	defer peer.Close()
	defer loan.abandonLoan()
	cmd1.commandLoan = loan
	original.expectedSource = source
	require.NoError(t, original.CheckExportClaim(ctx, p.sender, scope, attempt))
	require.NoError(t, marker.Close())
	require.ErrorIs(t, original.CheckExportClaim(ctx, p.sender, scope, attempt), errRootLoan)

	// A reverse link alone cannot confer ownership. Neither can a
	// complete pair presented under another lease.
	competing.claimBinding.boundCommand = nil
	require.ErrorIs(t, original.CheckExportClaim(ctx, p.sender, scope, attempt), ErrDomain)
	require.Nil(t, competing.claimBinding.boundCommand)
	competing.claimBinding.boundCommand = cmd1
	cmd1.commandBirth.birthOwner.slot = &lease{}
	original.innerOwner = funcExportCustody(func(context.Context, stream.SenderLink, migration.Transfer, LaunchAttempt) error {
		t.Fatal("foreign attempt reached the storage owner")
		return nil
	})
	require.ErrorIs(t, original.CheckExportClaim(ctx, p.sender, scope, attempt), ErrDomain)
	require.ErrorIs(t, original.CheckExportClaim(ctx, p.sender, scope, LaunchAttempt{}), ErrDomain)
	cmd1.commandBirth.birthOwner.slot = l

	// Zero claim or nil command still fails even if the inner owner returns nil.
	require.ErrorIs(t, claimedExportCustody{expectedClaim: LaunchClaim{}, innerOwner: noop}.CheckExportClaim(ctx, p.sender, scope, attempt), ErrDomain)
	require.ErrorIs(t, claimedExportCustody{expectedClaim: claim, innerOwner: noop}.CheckExportClaim(ctx, p.sender, scope, LaunchAttempt{}), ErrDomain)
}
