package worker

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker/internal/bootstrap"
	"github.com/manifest-network/fred/internal/migration"
)

func TestRecheckRequiresFrozenMemberAndScope(t *testing.T) {
	scope := sampleTransfer(t)
	want := recheckInput{recheckClaim: sha256.Sum256([]byte("active journal")), recheckRoot: 19, recheckMarker: 21, recheckTree: sha256.Sum256([]byte("recorded"))}
	raw, err := want.encodeRecheck(scope)
	require.NoError(t, err)
	require.Len(t, raw, recheckSize)
	digest := sha256.Sum256(raw)
	_, err = parseDescription(scope, raw)
	require.ErrorIs(t, err, errTree)
	for _, change := range []func(*recheckInput){
		func(v *recheckInput) { clear(v.recheckClaim[:]) },
		func(v *recheckInput) { clear(v.recheckTree[:]) },
		func(v *recheckInput) { v.recheckRoot = 0 },
		func(v *recheckInput) { v.recheckMarker = 0 },
		func(v *recheckInput) { v.recheckRoot = v.recheckMarker },
	} {
		v := want
		change(&v)
		got, err := v.encodeRecheck(scope)
		require.ErrorIs(t, err, errRootLoan)
		require.Empty(t, got)
	}
	read := func(b []byte, expected [sha256.Size]byte, transfer migration.Transfer, valid bool) {
		t.Helper()
		f, err := freezeDescription(b)
		require.NoError(t, err)
		defer f.Close()
		got, err := readRecheck(f, expected, transfer)
		if valid {
			require.NoError(t, err)
			require.Equal(t, want, got)
		} else {
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, got)
		}
	}
	read(raw, digest, scope, true)
	read(raw, digest, migration.Transfer{}, false)
	next := scope
	next.Epoch++
	read(raw, digest, next, false)
	next = scope
	next.Volume++
	read(raw, digest, next, false)
	read(raw, [sha256.Size]byte{}, scope, false)
	for i := range raw {
		bad := slices.Clone(raw)
		bad[i] ^= 1
		read(bad, digest, scope, false)
	}
	// A fresh checksum cannot correct a mismatched transfer or wrong tag.
	for _, pos := range []int{0, len(recheckVersion)} {
		bad := slices.Clone(raw)
		bad[pos] ^= 1
		read(bad, sha256.Sum256(bad), scope, false)
	}
	for _, bad := range [][]byte{raw[:len(raw)-1], append(slices.Clone(raw), 0), bytes.Repeat([]byte{1}, recheckSize)} {
		read(bad, sha256.Sum256(bad), scope, false)
	}
	require.ErrorIs(t, RunRecoveryReader(bootstrap.Recheck{}), errIsolation)
}

func TestRecheckResultsAreLocal(t *testing.T) {
	require.NotEqual(t, resultVersion, recheckResultVersion)
	require.Len(t, recheckResultVersion, len(resultVersion))
	loan := rootExpectation{loanRole: stagedTree, loanDigest: sha256.Sum256([]byte("stage"))}
	input := sha256.Sum256([]byte("sealed input"))
	value := sha256.Sum256([]byte("member"))
	for _, wire := range []string{resultVersion, recheckResultVersion} {
		for _, want := range []string{resultVersion, recheckResultVersion} {
			p, out, err := newResultPipe()
			require.NoError(t, err)
			data := append([]byte(wire), loan.loanDigest[:]...)
			data = append(data, input[:]...)
			data = append(data, value[:]...)
			n, err := out.Write(data)
			require.NoError(t, err)
			require.Equal(t, resultLength, n)
			require.NoError(t, out.Close())
			var result readerResult
			if want == resultVersion {
				result, err = p.collectResult(loan, input)
			} else {
				result, err = p.readReaderPacket(want, loan, input)
			}
			if wire == want {
				require.NoError(t, err)
				require.Equal(t, value, result.reportedDigest)
			} else {
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, result)
			}
		}
	}
}
