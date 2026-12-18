package worker

import (
	"crypto/sha256"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
)

func TestPopulatedAnchorPinsRootAndUnchangedMarker(t *testing.T) {
	scope := sampleTransfer(t)
	for _, mode := range []string{"same", "populated", "changed root mode", "other root", "removed", "marker", "link", "changed", "packet", "closed", "export"} {
		t.Run(mode, func(t *testing.T) {
			dir := treeFixture(t)
			a := observeAnchor(t, dir)
			side := stagedTree
			if mode == "export" {
				side = stoppedTree
			}
			loan, endpoint, err := a.prepareLoan(scope, side)
			require.NoError(t, err)
			defer loan.abandonLoan()
			defer endpoint.Close()
			l := loan.pendingLoan
			_, err = l.populatedAnchor()
			require.ErrorIs(t, err, errRootLoan)
			_, err = loan.submitLoan(l.loanExpected)
			require.NoError(t, err)
			marker := filepath.Join(dir, volumetree.ProjectMarker)
			switch mode {
			case "populated":
				require.NoError(t, os.Mkdir(filepath.Join(dir, "new"), 0700))
			case "changed root mode":
				require.NoError(t, os.Chmod(dir, 0750))
			case "other root":
				l.loanAnchor.volume = observeAnchor(t, treeFixture(t)).volume
			case "removed":
				require.NoError(t, os.RemoveAll(dir))
			case "marker":
				require.NoError(t, os.Rename(marker, marker+".original"))
				require.NoError(t, os.WriteFile(marker, []byte("382"), 0600))
			case "link":
				require.NoError(t, os.Link(marker, marker+".alias"))
			case "changed":
				require.NoError(t, os.Chmod(marker, 0400))
			case "packet":
				l.loanPacket.Targets[0] = "/other"
			case "closed":
				require.NoError(t, a.volume.Close())
			}
			after, err := l.populatedAnchor()
			if mode != "same" && mode != "populated" {
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, after)
				return
			}
			require.NoError(t, err)
			require.Same(t, a.volume, after.volume)
			require.Equal(t, a.root.Ino, after.root.Ino)
			require.Equal(t, mode == "same", sameObservation(a.root, after.root))
			require.True(t, sameObservation(a.marker, after.marker))
			require.Equal(t, a.bindings.Targets(), after.bindings.Targets())
			require.Equal(t, snapshotInode(a.root), l.loanPacket.Directory)
		})
	}
}

// Use a real, authenticated delivery from the duplex fixture. A losing
// copy cannot freeze a second input or consume somebody else's transfer.
func checkVerificationInput(t *testing.T, d, foreign deliveredStage, other relayChild, receiver relayChild, expected []byte) {
	t.Helper()
	c := &loaderCommand{commandLoan: receiver.root, privateCommand: receiver.cmd}
	for _, wrong := range []*loaderCommand{nil, {}, {commandLoan: other.root, privateCommand: receiver.cmd},
		{commandLoan: receiver.root, privateCommand: new(exec.Cmd)}} {
		got, err := d.sealVerification(wrong)
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, got)
	}
	for _, change := range []func(*deliveredStage){
		func(v *deliveredStage) { v.authenticatedReport = stream.Delivery{} },
		func(v *deliveredStage) { v.authenticatedReport = foreign.authenticatedReport },
		func(v *deliveredStage) { v.destinationRun.receivingLink = foreign.destinationRun.receivingLink },
		func(v *deliveredStage) {
			v.authenticatedReport = foreign.authenticatedReport
			v.destinationRun.receivingLink = foreign.destinationRun.receivingLink
		},
		func(v *deliveredStage) { v.destinationRun.receivingLink = stream.ReceiverLink{} },
		func(v *deliveredStage) { v.destinationRun.receivingLoan = nil },
	} {
		wrong := d
		change(&wrong)
		got, err := wrong.sealVerification(c)
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, got)
	}
	l := receiver.root.pendingLoan
	require.False(t, l.verificationReserved.Load())
	var calls sync.WaitGroup
	success := make(chan verificationInput, 8)
	for range cap(success) {
		calls.Go(func() {
			input, err := d.sealVerification(c)
			if err == nil {
				success <- input
			} else if err != errRootLoan || input.inputFile != nil {
				t.Error("invalid refused input")
			}
		})
	}
	calls.Wait()
	require.Len(t, success, 1)
	input := <-success
	defer input.inputFile.Close()
	require.True(t, l.verificationReserved.Load())
	require.Same(t, l.loanAnchor.volume, input.inputAnchor.volume)
	require.Equal(t, l.loanPacket.Scope, input.inputScope)
	require.Equal(t, sha256.Sum256(expected), input.inputDigest)
	_, err := input.inputFile.WriteAt([]byte{1}, 0)
	require.Error(t, err)
	want, err := parseDescription(input.inputScope, expected)
	require.NoError(t, err)
	got, err := readExpectation(input.inputFile, input.inputDigest, input.inputScope)
	require.NoError(t, err)
	require.Equal(t, want, got.requiredTree)
}

func TestVerificationExpectationNeedsExactFrozenInput(t *testing.T) {
	scope := sampleTransfer(t)
	o, err := observeAnchor(t, treeFixture(t)).observeStopped(t.Context(), scope)
	require.NoError(t, err)
	raw, err := o.encodeDescription(scope)
	require.NoError(t, err)
	digest := sha256.Sum256(raw)
	file, err := freezeDescription(raw)
	require.NoError(t, err)
	defer file.Close()
	unsealed, err := os.CreateTemp(t.TempDir(), "plain")
	require.NoError(t, err)
	defer unsealed.Close()
	_, err = unsealed.Write(raw)
	require.NoError(t, err)
	for _, bad := range []*os.File{nil, unsealed} {
		got, err := readExpectation(bad, digest, scope)
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, got)
	}
	for _, other := range [][sha256.Size]byte{{}, sha256.Sum256([]byte("foreign"))} {
		got, err := readExpectation(file, other, scope)
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, got)
	}
	other := scope
	other.Epoch++
	got, err := readExpectation(file, digest, other)
	require.ErrorIs(t, err, errRootLoan)
	require.Zero(t, got)
	raw[0] ^= 1
	invalid, err := freezeDescription(raw)
	require.NoError(t, err)
	defer invalid.Close()
	got, err = readExpectation(invalid, sha256.Sum256(raw), scope)
	require.ErrorIs(t, err, errRootLoan)
	require.Zero(t, got)
	for _, bad := range [][]byte{nil, raw[:descriptionHeader-1], make([]byte, maxDescription+1)} {
		refused, err := freezeDescription(bad)
		require.ErrorIs(t, err, errRootLoan)
		require.Nil(t, refused)
	}
}
