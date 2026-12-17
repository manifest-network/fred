package worker

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/migration"
)

func stoppedPins(t *testing.T) (treeAnchor, *os.File) {
	t.Helper()
	a := observeAnchor(t, treeFixture(t))
	m, err := os.Open(filepath.Join(a.volume.Name(), volumetree.ProjectMarker))
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	return a, m
}

func TestCaptureSource(t *testing.T) {
	a, m := stoppedPins(t)
	b, other := stoppedPins(t)
	scope := sampleTransfer(t)
	dev := a.root.Dev
	reject := func(dir, key *os.File, d uint64, paths volumetree.Bindings) {
		t.Helper()
		got, err := CaptureSource(scope, d, dir, key, paths)
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, got)
	}
	writable, err := os.OpenFile(m.Name(), os.O_RDWR, 0)
	require.NoError(t, err)
	defer writable.Close()
	reject(a.volume, writable, dev, a.bindings)
	reject(a.volume, m, 0, a.bindings)
	reject(a.volume, m, dev+1, a.bindings)
	reject(a.volume, m, dev, volumetree.Bindings{})
	reject(nil, m, dev, a.bindings)
	reject(a.volume, nil, dev, a.bindings)
	reject(a.volume, a.volume, dev, a.bindings)
	reject(b.volume, m, dev, b.bindings)
	reject(a.volume, other, dev, a.bindings)
	_, err = CaptureSource(migration.Transfer{}, dev, a.volume, m, a.bindings)
	require.ErrorIs(t, err, errRootLoan)
	_, err = CaptureSource(scope, dev, a.volume, m, a.bindings)
	require.NoError(t, err)
	require.NoError(t, os.Link(m.Name(), filepath.Join(a.volume.Name(), "second")))
	reject(a.volume, m, dev, a.bindings)
	require.NoError(t, os.Chmod(other.Name(), 0644))
	reject(b.volume, other, dev, b.bindings)
}

func TestSourceRootCommand(t *testing.T) {
	for _, scenario := range []string{"reopen", "foreign", "closed root", "closed marker", "root mode", "marker mode", "marker", "changed", "version", "role", "scope", "targets", "anchor", "spent", "verification", "packet"} {
		t.Run(scenario, func(t *testing.T) {
			a, m := stoppedPins(t)
			scope := sampleTransfer(t)
			proof, err := CaptureSource(scope, a.root.Dev, a.volume, m, a.bindings)
			require.NoError(t, err)
			loan, peer, err := a.prepareLoan(scope, stoppedTree)
			require.NoError(t, err)
			defer peer.Close()
			defer loan.abandonLoan()
			l := loan.pendingLoan
			attempt := LaunchAttempt{checkingCommand: &loaderCommand{commandLoan: loan}}
			require.ErrorIs(t, (SourceRoot{}).CheckSource(attempt, scope), errRootLoan)
			require.ErrorIs(t, proof.CheckSource(LaunchAttempt{}, scope), errRootLoan)
			require.ErrorIs(t, proof.CheckSource(LaunchAttempt{checkingCommand: &loaderCommand{}}, scope), errRootLoan)
			next := scope
			next.Epoch++
			require.ErrorIs(t, proof.CheckSource(attempt, next), errRootLoan)
			require.NoError(t, proof.CheckSource(attempt, scope))
			switch scenario {
			case "reopen":
				l.loanAnchor = observeAnchor(t, a.volume.Name())
			case "foreign":
				l.loanAnchor, _ = stoppedPins(t)
			case "closed root":
				require.NoError(t, a.volume.Close())
			case "closed marker":
				require.NoError(t, m.Close())
			case "root mode":
				require.NoError(t, a.volume.Chmod(0711))
			case "marker mode":
				require.NoError(t, m.Chmod(0400))
			case "marker":
				require.NoError(t, os.WriteFile(m.Name(), []byte("different"), 0600))
			case "changed":
				require.NoError(t, os.Mkdir(filepath.Join(a.volume.Name(), "new"), 0700))
			case "version":
				l.loanPacket.Version = ""
			case "role":
				l.loanPacket.Role = stagedTree
			case "scope":
				l.loanPacket.Scope = next
			case "targets":
				l.loanPacket.Targets[0] = "/changed"
			case "anchor":
				l.loanAnchor.bindings = volumetree.Bindings{}
			case "spent":
				loan.abandonLoan()
			case "verification":
				l.verificationReserved.Store(true)
			case "packet":
				l.loanPacket.Marker.Inode++
			}
			require.ErrorIs(t, proof.CheckSource(attempt, scope), errRootLoan)
			require.Equal(t, scenario == "spent", l.loanSpent.Load())
		})
	}
}
