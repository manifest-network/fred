package worker

import (
	"context"
	"crypto/sha256"
	"maps"
	"slices"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
)

// Comparison describes only one locally flushed and compared tree.
// The storage owner must separately prove quota, project inheritance,
// the metadata barrier, parent durability and exclusion of writers.
// Neither the observation nor the detached facts authorize adoption.
type Comparison struct{ compared *comparisonResult }

type comparisonResult struct {
	scope [sha256.Size]byte
	facts TreeFacts
}

type TreeFacts struct {
	Device, RootInode, MarkerInode uint64
	TreeSHA256                     [sha256.Size]byte
}

func (c Comparison) Facts(t migration.Transfer) (TreeFacts, error) {
	scope, err := t.Digest()
	if err != nil || c.compared == nil || scope != c.compared.scope {
		return TreeFacts{}, errTree
	}
	return c.compared.facts, nil
}

// Hash the receiver's actual holes as well as the logical summary.
// A later pass must detect the loss of an accepted hole even when
// all bytes read back as zero. The original source is not needed for
// this local check. Only a fresh comparison can issue a receipt.
func (s *treeSummary) stageDigest() [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write([]byte("fred/received/v1\x00"))
	_, _ = h.Write(s.scope[:])
	_, _ = h.Write(s.digest[:])
	writeNumber(h, uint64(len(s.sparse)))
	for _, file := range s.sparse {
		writeNumber(h, uint64(file.ordinal))
		writeNumber(h, uint64(len(file.gaps)))
		for _, gap := range file.gaps {
			writeNumber(h, uint64(gap.start))
			writeNumber(h, uint64(gap.end))
		}
	}
	return [sha256.Size]byte(h.Sum(nil))
}

// Only a reader with the sealed expectation may make this observation.
// It is private to the child. A successful comparison here cannot speak
// for process exit or the supervisor's still-current claim.
type measuredTree struct{ localDigest [sha256.Size]byte }

func (a treeAnchor) measureReceived(ctx context.Context, t migration.Transfer, source verificationExpectation) (measuredTree, error) {
	var none measuredTree
	if _, err := source.requiredTree.descriptionCount(t); err != nil {
		return none, errTree
	}
	if err := a.flushReceived(ctx); err != nil {
		return none, err
	}
	stage, err := a.observeReceived(ctx, t)
	if err != nil {
		return none, err
	}
	if !source.requiredTree.matches(stage, t) {
		return none, errTree
	}
	sum := stage.stageSummary.stageDigest()
	if err := ctx.Err(); err != nil {
		return none, err
	}
	if sum == [sha256.Size]byte{} {
		return none, errTree
	}
	return measuredTree{localDigest: sum}, nil
}

// Only the read-only walk can produce a local measurement. The
// paired reader has a different witness after its mandatory flush.
type recheckedTree struct{ observedRecheck [sha256.Size]byte }

// The local device number may change across reboot. The storage
// owner must re-establish the filesystem identity independently.
// The comparison binds the two inodes to this exact transfer.
func (a treeAnchor) recheckReceived(ctx context.Context, t migration.Transfer, root, marker uint64, digest [sha256.Size]byte) (recheckedTree, error) {
	var none recheckedTree
	if root == 0 || marker == 0 || a.root.Ino != root || a.marker.Ino != marker || digest == [sha256.Size]byte{} {
		return none, errTree
	}
	stage, err := a.observeReceived(ctx, t)
	if err != nil {
		return none, err
	}
	sum := stage.stageSummary.stageDigest()
	if sum != digest {
		return none, errTree
	}
	if err := ctx.Err(); err != nil {
		return none, err
	}
	return recheckedTree{observedRecheck: sum}, nil
}

// Stay inside the verified stage. Avoid a filesystem-wide sync on
// shared storage. Flush each regular inode once before directories,
// including hard links whose first name belongs to another directory.
// In reverse byte order descendants precede their parent. Never follow
// or reopen a symlink. The XFS owner owes a separate metadata barrier.
func (a treeAnchor) flushReceived(ctx context.Context) error {
	tree, err := a.inventory(ctx, stagedTree)
	if err != nil {
		return err
	}
	root, err := a.checkRoot(stagedTree)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	proc, err := openProcDescriptors()
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(proc) }()
	r := treeReader{rootFD: int(root.Fd()), procFD: proc}
	names := slices.Sorted(maps.Keys(tree.entries))
	for _, kind := range []uint32{unix.S_IFREG, unix.S_IFDIR} {
		for i := len(names) - 1; i >= 0; i-- {
			if err := ctx.Err(); err != nil {
				return err
			}
			name := names[i]
			st := tree.entries[name]
			if st.Mode&unix.S_IFMT != kind || tree.groups[st.Ino].first != name {
				continue
			}
			if err := r.syncMember(name, st); err != nil {
				return err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := root.Sync(); err != nil {
		return errTree
	}
	return ctx.Err()
}

func (r treeReader) syncMember(name string, want unix.Stat_t) error {
	pin, err := r.pinMember(name, want)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(pin) }()
	fd, err := r.openPinned(pin, want)
	if err != nil {
		return err
	}
	var st unix.Stat_t
	ok := unix.Fsync(fd) == nil && unix.Fstat(fd, &st) == nil && sameObservation(st, want)
	if unix.Close(fd) != nil || !ok {
		return errTree
	}
	return nil
}
