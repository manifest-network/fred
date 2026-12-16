package worker

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/manifest-network/fred/internal/migration"
)

// The peer can describe a comparison. Its bytes cannot become a local
// stopped observation or a comparison receipt. The relay must authenticate
// the sender separately before relying on any of these expectations.
type comparisonDescription struct {
	describedTransfer [sha256.Size]byte
	describedTree     [sha256.Size]byte
	requiredHoles     []sparseFile
}

const (
	descriptionVersion = "fred/tree-description/v1\x00"
	descriptionHeader  = len(descriptionVersion) + 2*sha256.Size + 4
	descriptionRange   = 4 + 8 + 8 // one-based ordinal, start, exclusive end
	maxDescription     = descriptionHeader + maxHoles*descriptionRange
)

func (a stoppedObservation) describeTree() comparisonDescription {
	s := a.sourceSummary
	if s == nil {
		return comparisonDescription{}
	}
	return comparisonDescription{describedTransfer: s.scope, describedTree: s.digest, requiredHoles: s.sparse}
}

// Apply the same canonical bounds to both the producer and the consumer.
// One real data byte separates two holes of a file. The sum of the
// highest hole ends is a lower bound on the walk's logical size.
func (d comparisonDescription) descriptionCount(t migration.Transfer) (int, error) {
	scope, err := t.Digest()
	if err != nil || d.describedTransfer != scope || d.describedTree == [sha256.Size]byte{} || len(d.requiredHoles) > maxHoles {
		return 0, errTree
	}
	count, last := 0, 0
	left := maxLogicalBytes
	for _, f := range d.requiredHoles {
		if f.ordinal <= last || f.ordinal > maxTreeEntries || len(f.gaps) == 0 || len(f.gaps) > maxHoles-count {
			return 0, errTree
		}
		last = f.ordinal
		prior := int64(-1)
		for _, h := range f.gaps {
			if h.start <= prior || h.end <= h.start || h.end > left {
				return 0, errTree
			}
			prior = h.end
		}
		left -= prior
		count += len(f.gaps)
	}
	return count, nil
}

func (a stoppedObservation) encodeDescription(t migration.Transfer) ([]byte, error) {
	d := a.describeTree()
	count, err := d.descriptionCount(t)
	if err != nil {
		return nil, err
	}
	raw := make([]byte, 0, descriptionHeader+count*descriptionRange)
	raw = append(raw, descriptionVersion...)
	raw = append(raw, d.describedTransfer[:]...)
	raw = append(raw, d.describedTree[:]...)
	raw = binary.BigEndian.AppendUint32(raw, uint32(count))
	for _, f := range d.requiredHoles {
		for _, gap := range f.gaps {
			raw = binary.BigEndian.AppendUint32(raw, uint32(f.ordinal))
			raw = binary.BigEndian.AppendUint64(raw, uint64(gap.start))
			raw = binary.BigEndian.AppendUint64(raw, uint64(gap.end))
		}
	}
	return raw, nil
}

func parseDescription(t migration.Transfer, raw []byte) (comparisonDescription, error) {
	var none comparisonDescription
	if len(raw) < descriptionHeader || len(raw) > maxDescription || string(raw[:len(descriptionVersion)]) != descriptionVersion {
		return none, errTree
	}
	payload := raw[descriptionHeader:]
	count := len(payload) / descriptionRange
	if len(payload)%descriptionRange != 0 || binary.BigEndian.Uint32(raw[descriptionHeader-4:]) != uint32(count) {
		return none, errTree
	}
	header := raw[len(descriptionVersion) : descriptionHeader-4]
	d := comparisonDescription{describedTransfer: [sha256.Size]byte(header), describedTree: [sha256.Size]byte(header[sha256.Size:])}
	// Reject a different attempt and invalid digest before allocating.
	if _, err := d.descriptionCount(t); err != nil {
		return none, err
	}
	if count == 0 {
		return d, nil
	}
	// Allocate from the bounded, exact message length. Neither a file's
	// ordinal nor its maximum offset is a count. No slice aliases raw.
	files := make([]sparseFile, 0, count)
	gaps := make([]hole, count)
	first := 0
	for i := range count {
		entry := payload[i*descriptionRange:]
		ordinal := binary.BigEndian.Uint32(entry[:4])
		lo := binary.BigEndian.Uint64(entry[4:12])
		hi := binary.BigEndian.Uint64(entry[12:20])
		if ordinal == 0 || ordinal > maxTreeEntries || lo >= hi || hi > uint64(maxLogicalBytes) {
			return none, errTree
		}
		if len(files) == 0 || files[len(files)-1].ordinal != int(ordinal) {
			first = i
			files = append(files, sparseFile{ordinal: int(ordinal)})
		}
		gaps[i] = hole{start: int64(lo), end: int64(hi)}
		files[len(files)-1].gaps = gaps[first : i+1 : i+1]
	}
	d.requiredHoles = files
	if _, err := d.descriptionCount(t); err != nil {
		return none, err
	}
	return d, nil
}
