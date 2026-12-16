package worker

import (
	"crypto/sha256"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker/internal/bootstrap"
)

func TestReaderOutputRequiresOneCompleteMessageAndEOF(t *testing.T) {
	loan := rootExpectation{loanRole: stagedTree, loanDigest: sha256.Sum256([]byte("stage"))}
	input := sha256.Sum256([]byte("source"))
	tree := sha256.Sum256([]byte("flushed"))
	wire := append([]byte(resultVersion), loan.loanDigest[:]...)
	wire = append(wire, input[:]...)
	wire = append(wire, tree[:]...)
	require.Len(t, wire, resultLength)
	require.LessOrEqual(t, resultLength, 512)
	check := func(payload []byte, keepWriter, valid bool) {
		t.Helper()
		p, out, err := newResultPipe()
		require.NoError(t, err)
		defer p.closeResult()
		defer out.Close()
		if len(payload) != 0 {
			n, err := out.Write(payload)
			require.NoError(t, err)
			require.Equal(t, len(payload), n)
		}
		if !keepWriter {
			require.NoError(t, out.Close())
		}
		got, err := p.collectResult(loan, input)
		if valid {
			require.NoError(t, err)
			require.Equal(t, tree, got.reportedDigest)
		} else {
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, got)
		}
		_, err = p.resultRead.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
		again, err := p.collectResult(loan, input)
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, again)
	}
	check(wire, false, true)
	check(wire, true, false)
	check(nil, true, false)
	for i := range len(wire) {
		check(wire[:i], false, false)
	}
	check(append(wire, 0), false, false)
	check(append(wire, wire...), false, false)
	for _, offset := range []int{0, len(resultVersion), len(resultVersion) + sha256.Size} {
		wire[offset] ^= 1
		check(wire, false, false)
		wire[offset] ^= 1
	}
	clear(wire[len(wire)-sha256.Size:])
	check(wire, false, false)
}

func TestReaderRejectsEmptyOrWrongRole(t *testing.T) {
	require.ErrorIs(t, RunStageReader(bootstrap.Verification{}), errIsolation)
	p, out, err := newResultPipe()
	require.NoError(t, err)
	defer out.Close()
	defer p.closeResult()
	input := sha256.Sum256([]byte("description"))
	for _, bad := range []rootExpectation{{}, {loanRole: stagedTree}, {loanRole: stoppedTree, loanDigest: input}} {
		got, err := p.collectResult(bad, input)
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, got)
	}
	_, err = p.resultRead.Stat()
	require.NoError(t, err)
	stage := rootExpectation{loanRole: stagedTree, loanDigest: input}
	_, err = p.collectResult(stage, [sha256.Size]byte{})
	require.ErrorIs(t, err, errRootLoan)
	_, err = resultPipe{}.collectResult(stage, input)
	require.ErrorIs(t, err, errRootLoan)
}
