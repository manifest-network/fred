package worker

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
)

func emptyPins(t *testing.T) (treeAnchor, *os.File) {
	t.Helper()
	path := t.TempDir()
	require.NoError(t, os.Chmod(path, 0o700))
	key := filepath.Join(path, volumetree.ProjectMarker)
	require.NoError(t, os.WriteFile(key, []byte("456"), 0o600))
	m, err := os.Open(key)
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	return observeAnchor(t, path), m
}

func TestCaptureStage(t *testing.T) {
	a, m := emptyPins(t)
	b, other := emptyPins(t)
	scope := sampleTransfer(t)
	reject := func(dir, key *os.File, dev uint64, paths volumetree.Bindings) {
		t.Helper()
		got, err := CaptureStage(scope, dev, dir, key, paths)
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, got)
	}
	w, err := os.OpenFile(m.Name(), os.O_WRONLY, 0)
	require.NoError(t, err)
	defer w.Close()
	reject(a.volume, w, a.root.Dev, a.bindings)
	reject(nil, m, a.root.Dev, a.bindings)
	reject(a.volume, nil, a.root.Dev, a.bindings)
	reject(a.volume, m, 0, a.bindings)
	reject(a.volume, m, a.root.Dev+1, a.bindings)
	reject(a.volume, m, a.root.Dev, volumetree.Bindings{})
	reject(b.volume, m, b.root.Dev, b.bindings)
	reject(a.volume, other, a.root.Dev, a.bindings)
	reject(a.volume, a.volume, a.root.Dev, a.bindings)
	reject(m, a.volume, a.root.Dev, a.bindings)
	pathOnly, err := unix.Open(m.Name(), unix.O_PATH|unix.O_CLOEXEC, 0)
	require.NoError(t, err)
	pathFile := os.NewFile(uintptr(pathOnly), m.Name())
	defer pathFile.Close()
	reject(a.volume, pathFile, a.root.Dev, a.bindings)
	_, err = unix.FcntlInt(m.Fd(), unix.F_SETFD, 0)
	require.NoError(t, err)
	reject(a.volume, m, a.root.Dev, a.bindings)
	_, err = unix.FcntlInt(m.Fd(), unix.F_SETFD, unix.FD_CLOEXEC)
	require.NoError(t, err)
	_, err = CaptureStage(scope, a.root.Dev, a.volume, m, a.bindings)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(a.volume.Name(), "stray"), nil, 0o600))
	reject(a.volume, m, a.root.Dev, a.bindings)
	require.NoError(t, other.Close())
	reject(b.volume, other, b.root.Dev, b.bindings)
}

func TestStageRootCommand(t *testing.T) {
	for _, scenario := range []string{"valid", "foreign root", "reopen", "role", "marker", "closed root", "closed marker", "packet targets", "tree targets", "scope", "dirty", "abandoned", "early verification", "tampered marker", "chmod root"} {
		t.Run(scenario, func(t *testing.T) {
			a, m := emptyPins(t)
			scope := sampleTransfer(t)
			proof, err := CaptureStage(scope, a.root.Dev, a.volume, m, a.bindings)
			require.NoError(t, err)
			d, peer, err := a.prepareLoan(scope, stagedTree)
			require.NoError(t, err)
			defer peer.Close()
			defer d.abandonLoan()
			l := d.pendingLoan
			ask := LaunchAttempt{checkingCommand: &loaderCommand{commandLoan: d}}
			for _, empty := range []LaunchAttempt{{}, {checkingCommand: &loaderCommand{}}} {
				phase, err := proof.PhaseAt(empty, scope)
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, phase)
			}
			_, err = (StageRoot{}).PhaseAt(ask, scope)
			require.ErrorIs(t, err, errRootLoan)
			before, err := proof.PhaseAt(ask, scope)
			require.NoError(t, err)
			require.Equal(t, StageEmpty, before)
			switch scenario {
			case "valid":
				l.loanSpent.Store(true)
				phase, err := proof.PhaseAt(ask, scope)
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, phase)
				require.NoError(t, os.Mkdir(filepath.Join(a.volume.Name(), "data"), 0o700))
				l.verificationReserved.Store(true)
				for range 3 {
					after, err := proof.PhaseAt(ask, scope)
					require.NoError(t, err)
					require.Equal(t, StageDelivered, after)
				}
				return
			case "foreign root":
				l.loanAnchor, _ = emptyPins(t)
			case "reopen":
				l.loanAnchor.volume, err = os.Open(a.volume.Name())
				require.NoError(t, err)
				defer l.loanAnchor.volume.Close()
			case "role":
				l.loanPacket.Role = stoppedTree
			case "marker":
				l.loanPacket.Marker.Inode++
			case "closed root":
				require.NoError(t, a.volume.Close())
			case "closed marker":
				require.NoError(t, m.Close())
			case "packet targets":
				l.loanPacket.Targets[0] = "/elsewhere"
			case "tree targets":
				l.loanAnchor.bindings = volumetree.Bindings{}
			case "scope":
				scope.Epoch++
			case "dirty":
				require.NoError(t, os.Mkdir(filepath.Join(a.volume.Name(), "data"), 0o700))
			case "abandoned":
				d.abandonLoan()
			case "early verification":
				l.verificationReserved.Store(true)
			case "tampered marker":
				l.loanSpent.Store(true)
				l.verificationReserved.Store(true)
				require.NoError(t, os.WriteFile(m.Name(), []byte("1234"), 0o600))
			case "chmod root":
				l.loanSpent.Store(true)
				l.verificationReserved.Store(true)
				require.NoError(t, os.Chmod(a.volume.Name(), 0o755))
			}
			phase, err := proof.PhaseAt(ask, scope)
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, phase)
		})
	}
}
