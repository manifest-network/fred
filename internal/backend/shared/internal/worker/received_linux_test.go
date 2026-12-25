package worker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
)

// In-process oracle for the filesystem fixtures. A production reader
// receives only a sealed description, never a local stopped observation.
// Its supervisor must check the child and the claim independently.
func (a treeAnchor) compareReceived(ctx context.Context, t migration.Transfer, source stoppedObservation) (Comparison, error) {
	result, err := a.measureReceived(ctx, t, verificationExpectation{requiredTree: source.describeTree()})
	if err != nil {
		return Comparison{}, err
	}
	scope, err := t.Digest()
	if err != nil {
		return Comparison{}, errTree
	}
	facts := TreeFacts{Device: a.root.Dev, RootInode: a.root.Ino, MarkerInode: a.marker.Ino, TreeSHA256: result.localDigest}
	return Comparison{compared: &comparisonResult{scope: scope, facts: facts}}, nil
}

func TestComparisonRequiresExactTransferAndFlushedStage(t *testing.T) {
	scope := sampleTransfer(t)
	source, err := observeAnchor(t, comparableFixture(t, "99")).observeStopped(t.Context(), scope)
	require.NoError(t, err)
	dir := comparableFixture(t, "34")
	stage := observeAnchor(t, dir)
	match, err := stage.compareReceived(t.Context(), scope, source)
	require.NoError(t, err)
	facts, err := match.Facts(scope)
	require.NoError(t, err)
	require.Equal(t, stage.root.Dev, facts.Device)
	require.Equal(t, stage.root.Ino, facts.RootInode)
	require.Equal(t, stage.marker.Ino, facts.MarkerInode)
	require.NotZero(t, facts.TreeSHA256)
	facts.TreeSHA256[0] ^= 1
	fresh, err := match.Facts(scope)
	require.NoError(t, err)
	require.NotEqual(t, facts, fresh)
	witness, err := stage.recheckReceived(t.Context(), scope, fresh.RootInode, fresh.MarkerInode, fresh.TreeSHA256)
	require.NoError(t, err)
	require.Equal(t, fresh.TreeSHA256, witness.observedRecheck)
	refused := func(w recheckedTree, err error) {
		t.Helper()
		require.ErrorIs(t, err, errTree)
		require.Zero(t, w)
	}
	refused(stage.recheckReceived(t.Context(), scope, fresh.RootInode, fresh.MarkerInode, facts.TreeSHA256))
	refused(stage.recheckReceived(t.Context(), scope, fresh.MarkerInode, fresh.RootInode, fresh.TreeSHA256))
	duplicate := observeAnchor(t, comparableFixture(t, "34"))
	refused(duplicate.recheckReceived(t.Context(), scope, fresh.RootInode, fresh.MarkerInode, fresh.TreeSHA256))

	body, err := json.Marshal([]Comparison{match})
	require.NoError(t, err)
	require.JSONEq(t, "[{}]", string(body))
	var decoded []Comparison
	require.NoError(t, json.Unmarshal(body, &decoded))
	require.Len(t, decoded, 1)
	empty, err := decoded[0].Facts(scope)
	require.ErrorIs(t, err, errTree)
	require.Zero(t, empty)
	for _, change := range []func(*migration.Transfer){
		func(v *migration.Transfer) { v.Epoch++ },
		func(v *migration.Transfer) { v.Volume++ },
		func(v *migration.Transfer) { v.DestinationFence++ },
		func(v *migration.Transfer) { v.Source.Generation++ },
		func(v *migration.Transfer) { v.Source.SourceFence++ },
	} {
		bad := scope
		change(&bad)
		empty, err := match.Facts(bad)
		require.ErrorIs(t, err, errTree)
		require.Zero(t, empty)
		none, err := stage.compareReceived(t.Context(), bad, source)
		require.ErrorIs(t, err, errTree)
		require.Zero(t, none)
		refused(stage.recheckReceived(t.Context(), bad, fresh.RootInode, fresh.MarkerInode, fresh.TreeSHA256))
	}

	// Allocation can change with no difference in logical bytes. The
	// destination's original sparse commitment must catch it on recovery.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "data/sparse"), make([]byte, 1<<20), 0600))
	normalizeTimes(t, dir)
	reopened := observeAnchor(t, dir)
	observed, err := reopened.observeReceived(t.Context(), scope)
	require.NoError(t, err)
	require.Equal(t, source.sourceSummary.digest, observed.stageSummary.digest)
	refused(reopened.recheckReceived(t.Context(), scope, fresh.RootInode, fresh.MarkerInode, fresh.TreeSHA256))
	none, err := reopened.compareReceived(t.Context(), scope, source)
	require.ErrorIs(t, err, errTree)
	require.Zero(t, none)
}

func TestComparisonChecksBeforeFlushAndRejectsInaccessibleMembers(t *testing.T) {
	scope := sampleTransfer(t)
	a := observeAnchor(t, comparableFixture(t, "31"))
	source, err := a.observeStopped(t.Context(), scope)
	require.NoError(t, err)
	dir := comparableFixture(t, "42")
	b := observeAnchor(t, dir)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	none, err := b.compareReceived(ctx, scope, source)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, none)
	none, err = b.compareReceived(t.Context(), scope, stoppedObservation{})
	require.ErrorIs(t, err, errTree)
	require.Zero(t, none)
	tree, err := b.inventory(t.Context(), stagedTree)
	require.NoError(t, err)
	proc, err := openProcDescriptors()
	require.NoError(t, err)
	defer func() { _ = unix.Close(proc) }()
	reader := treeReader{rootFD: int(b.volume.Fd()), procFD: proc}
	require.NoError(t, reader.syncMember("var/db", tree.entries["var/db"]))
	require.NoError(t, reader.syncMember("data/alias", tree.entries["var/db/x"]))
	require.ErrorIs(t, reader.syncMember("data/link", tree.entries["data/link"]), errTree)
	require.ErrorIs(t, reader.syncMember("var/db", tree.entries["var/db/x"]), errTree)
	reader.procFD = -1
	require.ErrorIs(t, reader.syncMember("var/db", tree.entries["var/db"]), errTree)
	// An external link fails the full inventory before any per-file
	// sync. A caller cannot use this API to target a foreign file.
	require.NoError(t, os.Link(filepath.Join(dir, "var/db/x"), filepath.Join(t.TempDir(), "external")))
	none, err = b.compareReceived(t.Context(), scope, source)
	require.ErrorIs(t, err, errTree)
	require.Zero(t, none)
}

func TestStageDigestFramesEveryHole(t *testing.T) {
	first := treeSummary{scope: sha256.Sum256([]byte("scope")), digest: sha256.Sum256([]byte("content")),
		sparse: []sparseFile{{ordinal: 1, gaps: []hole{{0, 4}, {8, 16}}}}}
	for _, sparse := range [][]sparseFile{
		nil,
		{{ordinal: 1, gaps: []hole{{0, 4}}}, {ordinal: 2, gaps: []hole{{8, 16}}}},
		{{ordinal: 2, gaps: []hole{{0, 4}, {8, 16}}}},
		{{ordinal: 1, gaps: []hole{{0, 4}, {9, 16}}}},
		{{ordinal: 1, gaps: []hole{{0, 4}, {8, 15}}}},
	} {
		other := first
		other.sparse = sparse
		require.NotEqual(t, first.stageDigest(), other.stageDigest())
	}
}
