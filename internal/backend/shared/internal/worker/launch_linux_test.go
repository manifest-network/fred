package worker

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
)

// The pipe fixtures bind synthetic children manually and never admit a
// real loader or volume. They have no recorded local worker claim.
type noCustody struct{}

func (noCustody) CheckExportClaim(context.Context, stream.SenderLink, migration.Transfer, LaunchAttempt) error {
	return ErrDomain
}
func (noCustody) CheckImportClaim(context.Context, stream.ReceiverLink, migration.Transfer, LaunchAttempt) error {
	return ErrDomain
}

func TestLaunchRefusesAbsentSlotAndLostPeers(t *testing.T) {
	var s birthSlot
	d := deliveredStage{}
	require.False(t, d.inReaderWindow(t.Context(), nil))
	require.False(t, d.inReaderWindow(t.Context(), &loaderCommand{}))
	require.ErrorIs(t, s.afterChild(t.Context(), nil), ErrDomain)
	got, err := s.inspectDelivery(t.Context(), nil, loaderInstall{}, d)
	require.ErrorIs(t, err, errRootLoan)
	require.Zero(t, got)
	_, _, err = s.reserveReader(nil)
	require.ErrorIs(t, err, ErrDomain)
	_, err = s.startLoader(t.Context(), nil, senderWiring{})
	require.ErrorIs(t, err, errRootLoan)
	_, err = (startedLoader{}).lendRoot(t.Context(), s, receivingWorker{})
	require.ErrorIs(t, err, errRootLoan)
	require.False(t, liveDeadline(context.Background()))
	a := observeAnchor(t, treeFixture(t))
	scope := sampleTransfer(t)
	p := pairWorkers(t, scope)
	other := pairWorkers(t, scope)
	pub, err := s.runExport(t.Context(), other.sender, p.source, p.a, noCustody{}, loaderInstall{}, a)
	require.ErrorIs(t, err, errRootLoan)
	require.Nil(t, pub)
	stage, err := s.runImport(t.Context(), p.receiver, p.target, other.b, noCustody{}, loaderInstall{}, a)
	require.ErrorIs(t, err, errRootLoan)
	require.Zero(t, stage)
	pub, err = s.runExport(t.Context(), p.sender, p.source, p.a, nil, loaderInstall{}, a)
	require.ErrorIs(t, err, errRootLoan)
	require.Nil(t, pub)
	_, err = s.runImport(t.Context(), p.receiver, p.target, p.b, nil, loaderInstall{}, a)
	require.ErrorIs(t, err, errRootLoan)
}
