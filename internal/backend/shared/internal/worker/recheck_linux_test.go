package worker

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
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
			var result [sha256.Size]byte
			if want == resultVersion {
				var peer readerResult
				peer, err = p.collectResult(loan, input)
				result = peer.reportedDigest
			} else {
				var local recheckResult
				local, err = p.collectRecheck(loan, input)
				result = local.recordedDigest
			}
			if wire == want {
				require.NoError(t, err)
				require.Equal(t, value, result)
			} else {
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, result)
			}
		}
	}

	for _, mode := range []string{"open", "trailing", "unknown", "truncated"} {
		t.Run(mode, func(t *testing.T) {
			p, out, err := newResultPipe()
			require.NoError(t, err)
			defer out.Close()
			defer p.closeResult()
			frame := append([]byte(recheckResultVersion), loan.loanDigest[:]...)
			frame = append(frame, input[:]...)
			frame = append(frame, value[:]...)
			tag := recheckResultVersion
			switch mode {
			case "trailing":
				frame = append(frame, 0)
			case "unknown":
				frame[0] ^= 1
				tag = string(frame[:len(recheckResultVersion)])
			case "truncated":
				frame = frame[:len(frame)-1]
			}
			n, err := out.Write(frame)
			require.NoError(t, err)
			require.Equal(t, len(frame), n)
			if mode != "open" {
				require.NoError(t, out.Close())
			}
			result, err := p.readReaderPacket(tag, loan, input)
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, result)
		})
	}
}

func TestReaderRecordDoesNotAuthorizeLaunch(t *testing.T) {
	v := ReaderRecord{Scope: sampleTransfer(t), CheckpointSHA256: sha256.Sum256([]byte("row")),
		TreeSHA256: sha256.Sum256([]byte("stage")), RootInode: 19, MarkerInode: 21}
	dev := Device{Major: 8, Minor: 1}
	raw, err := v.encodeReaderRecord()
	require.NoError(t, err)
	require.Len(t, raw, recheckSize)
	for _, change := range []func(*ReaderRecord){
		func(a *ReaderRecord) { a.CheckpointSHA256[1] ^= 1 },
		func(a *ReaderRecord) { a.Scope.Epoch++ },
		func(a *ReaderRecord) { a.TreeSHA256[0] ^= 1 },
		func(a *ReaderRecord) { a.RootInode++ },
		func(a *ReaderRecord) { a.MarkerInode++ },
	} {
		other := v
		change(&other)
		b, err := other.encodeReaderRecord()
		require.NoError(t, err)
		require.NotEqual(t, raw, b)
	}
	claim, stamp, err := Idle{}.ReserveRecheck(v, dev)
	require.ErrorIs(t, err, ErrDomain)
	require.Empty(t, stamp)
	require.Zero(t, claim)
	_, err = claim.CheckReaderAttempt(ReaderAttempt{}, v, dev, "")
	require.ErrorIs(t, err, ErrDomain)
	_, err = claim.CheckLocalMatch(Idle{}, LocalMatch{}, v, dev)
	require.ErrorIs(t, err, ErrDomain)
	match, err := claim.Recheck(t.Context(), Exclusive{}, nil, nil, nil, volumetree.Bindings{})
	require.ErrorIs(t, err, ErrDomain)
	require.Zero(t, match)
	wrong := v
	wrong.RootInode = v.MarkerInode
	claim, stamp, err = Idle{}.ReserveRecheck(wrong, dev)
	require.ErrorIs(t, err, errRootLoan)
	require.Empty(t, stamp)
	require.Zero(t, claim)
}
