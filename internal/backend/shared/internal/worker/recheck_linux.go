package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"os"

	"github.com/manifest-network/fred/internal/migration"
)

// The active checkpoint covers the booking, revision, group, device,
// selected member and the entire recorded prefix. The supervisor owes
// the live journal, group and XFS checks. The disposable reader only
// knows the commitment and the exact local comparison to perform.
type recheckInput struct {
	recheckClaim  [sha256.Size]byte
	recheckRoot   uint64
	recheckMarker uint64
	recheckTree   [sha256.Size]byte
}

const (
	recheckVersion = "fred/local-recheck/v1\x00"
	recheckSize    = len(recheckVersion) + 3*sha256.Size + 16
)

func (v recheckInput) encodeRecheck(scope migration.Transfer) ([]byte, error) {
	transfer, err := scope.Digest()
	if err != nil || transfer == [sha256.Size]byte{} || v.recheckClaim == [sha256.Size]byte{} ||
		v.recheckRoot == 0 || v.recheckMarker == 0 || v.recheckRoot == v.recheckMarker || v.recheckTree == [sha256.Size]byte{} {
		return nil, errRootLoan
	}
	b := make([]byte, 0, recheckSize)
	b = append(b, recheckVersion...)
	b = append(b, transfer[:]...)
	b = append(b, v.recheckClaim[:]...)
	b = binary.BigEndian.AppendUint64(b, v.recheckRoot)
	b = binary.BigEndian.AppendUint64(b, v.recheckMarker)
	return append(b, v.recheckTree[:]...), nil
}

func readRecheck(file *os.File, digest [sha256.Size]byte, scope migration.Transfer) (recheckInput, error) {
	var none recheckInput
	if digest == [sha256.Size]byte{} {
		return none, errRootLoan
	}
	raw, err := readFrozenBytes(file, int64(recheckSize), int64(recheckSize))
	if err != nil {
		return none, errRootLoan
	}
	defer clear(raw)
	if len(raw) != recheckSize || sha256.Sum256(raw) != digest {
		return none, errRootLoan
	}
	body := raw[len(recheckVersion)+sha256.Size:]
	v := recheckInput{
		recheckClaim:  [sha256.Size]byte(body),
		recheckRoot:   binary.BigEndian.Uint64(body[sha256.Size:]),
		recheckMarker: binary.BigEndian.Uint64(body[sha256.Size+8:]),
		recheckTree:   [sha256.Size]byte(body[sha256.Size+16:]),
	}
	canonical, err := v.encodeRecheck(scope)
	if err != nil || !bytes.Equal(raw, canonical) {
		return none, errRootLoan
	}
	return v, nil
}
